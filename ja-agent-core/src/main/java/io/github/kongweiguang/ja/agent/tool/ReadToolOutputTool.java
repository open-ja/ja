/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Built-in read-only tool allowing models to page or search offloaded tool outputs safely.
 *
 * <p>Marked {@code prunable=false} so {@link OffloadingToolOutputProjector} never re-offloads its
 * own bounded slices. All lookups pass {@link ToolCallContext#sessionKey()} straight to the store
 * to guarantee tenant, user, and session isolation.
 *
 * @author kongweiguang
 */
public final class ReadToolOutputTool implements AgentTool {
    /** Canonical model-facing tool name. */
    public static final String TOOL_NAME = "read_tool_output";
    /** Default 1-indexed starting line for paged reads. */
    public static final int DEFAULT_START_LINE = 1;
    /** Default maximum lines returned per paged read. */
    public static final int DEFAULT_MAX_LINES = 200;
    /** Hard cap on lines returned per call to prevent context flooding. */
    public static final int MAX_LINES_LIMIT = 500;
    /** Default maximum matching lines returned per search call. */
    public static final int DEFAULT_MAX_MATCHES = 50;
    /** Hard cap on matching lines returned per search call. */
    public static final int MAX_MATCHES_LIMIT = 200;

    private static final ToolDefinition DEFINITION = new ToolDefinition(
            TOOL_NAME,
            "Read a page of lines or search literal text inside an offloaded tool output belonging to the current session.",
            JsonObject.builder()
                    .put("type", "object")
                    .put(
                            "properties",
                            JsonObject.builder()
                                    .put(
                                            "outputId",
                                            JsonObject.builder()
                                                    .put("type", "string")
                                                    .put("description", "Identifier of the offloaded tool output.")
                                                    .build())
                                    .put(
                                            "startLine",
                                            JsonObject.builder()
                                                    .put("type", "integer")
                                                    .put("minimum", 1)
                                                    .put("default", DEFAULT_START_LINE)
                                                    .put("description", "1-indexed line number to start reading from.")
                                                    .build())
                                    .put(
                                            "maxLines",
                                            JsonObject.builder()
                                                    .put("type", "integer")
                                                    .put("minimum", 1)
                                                    .put("maximum", MAX_LINES_LIMIT)
                                                    .put("default", DEFAULT_MAX_LINES)
                                                    .put("description", "Maximum number of lines to return (capped at 500).")
                                                    .build())
                                    .put(
                                            "query",
                                            JsonObject.builder()
                                                    .put("type", "string")
                                                    .put(
                                                            "description",
                                                            "Optional case-insensitive literal substring to search across lines.")
                                                    .build())
                                    .put(
                                            "maxMatches",
                                            JsonObject.builder()
                                                    .put("type", "integer")
                                                    .put("minimum", 1)
                                                    .put("maximum", MAX_MATCHES_LIMIT)
                                                    .put("default", DEFAULT_MAX_MATCHES)
                                                    .put("description", "Maximum matching lines to return (capped at 200).")
                                                    .build())
                                    .build())
                    .put("required", JsonArray.of(JsonString.of("outputId")))
                    .put("additionalProperties", false)
                    .build());

    private static final ToolFlags FLAGS = ToolFlags.builder()
            .readOnly(true)
            .concurrencySafe(true)
            .evictable(true)
            .prunable(false)
            .requiresApproval(false)
            .returnDirect(false)
            .replayPolicy(ReplayPolicy.SAFE)
            .build();

    private final ToolOutputStore store;

    /** Creates the inspection tool backed by {@code store}. */
    public ReadToolOutputTool(ToolOutputStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    /** Returns the model-facing JSON Schema definition for {@value #TOOL_NAME}. */
    @Override
    public ToolDefinition definition() {
        return DEFINITION;
    }

    /** Declares read-only, concurrency-safe, non-prunable, replay-safe execution capabilities. */
    @Override
    public ToolFlags flags() {
        return FLAGS;
    }

    /** Validates arguments and executes a tenant-scoped paged read or literal search. */
    @Override
    public CompletionStage<ToolResult> execute(
            ToolCallContext context,
            JsonObject arguments,
            CancellationToken cancellation,
            ToolUpdateSink updates) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(arguments, "arguments");
        if (cancellation != null && cancellation.isCancelled()) {
            String reason = cancellation.reason();
            return CompletableFuture.completedFuture(
                    ToolResult.error(reason == null ? "Cancelled" : reason));
        }

        String outputId;
        String query;
        Integer startLineArg;
        Integer maxLinesArg;
        Integer maxMatchesArg;
        try {
            outputId = arguments.getString("outputId");
            query = arguments.getString("query");
            startLineArg = arguments.getInt("startLine");
            maxLinesArg = arguments.getInt("maxLines");
            maxMatchesArg = arguments.getInt("maxMatches");
        } catch (JaException | IllegalArgumentException error) {
            return CompletableFuture.completedFuture(ToolResult.error("Invalid arguments: " + error.getMessage()));
        }

        if (outputId == null || outputId.isBlank()) {
            return CompletableFuture.completedFuture(ToolResult.error("outputId is required and cannot be blank"));
        }
        if (query != null) {
            return CompletableFuture.completedFuture(executeSearch(context, outputId, query, maxMatchesArg));
        }
        return CompletableFuture.completedFuture(executeRead(context, outputId, startLineArg, maxLinesArg));
    }

    /** Runs a literal case-insensitive search capped to {@link #MAX_MATCHES_LIMIT}. */
    private ToolResult executeSearch(
            ToolCallContext context, String outputId, String query, Integer maxMatchesArg) {
        if (query.isEmpty()) {
            return ToolResult.error("query cannot be empty");
        }
        int requestedMatches = maxMatchesArg == null ? DEFAULT_MAX_MATCHES : maxMatchesArg;
        if (requestedMatches < 1) {
            return ToolResult.error("maxMatches must be at least 1");
        }
        int effectiveMatches = Math.min(requestedMatches, MAX_MATCHES_LIMIT);
        Optional<ToolOutputSlice> sliceOptional =
                store.search(context.sessionKey(), outputId, query, effectiveMatches);
        if (sliceOptional.isEmpty()) {
            return notFoundResult(outputId);
        }
        ToolOutputSlice slice = sliceOptional.get();
        String header = "[outputId=" + slice.outputId()
                + ", mode=search, matches=" + slice.matchCount()
                + ", totalLines=" + slice.totalLines()
                + ", totalBytes=" + slice.totalBytes()
                + ", truncated=" + slice.truncated() + "]";
        String body = slice.content().isEmpty() ? "(no matching lines)" : slice.content();
        JsonObject details = JsonObject.builder()
                .put("outputId", slice.outputId())
                .put("mode", "search")
                .put("query", query)
                .put("startLine", slice.startLine())
                .put("endLine", slice.endLine())
                .put("totalLines", slice.totalLines())
                .put("totalBytes", slice.totalBytes())
                .put("truncated", slice.truncated())
                .put("matchCount", slice.matchCount())
                .build();
        return ToolResult.of(List.of(TextContent.of(header + "\n" + body)), details, false);
    }

    /** Runs a paged line read capped to {@link #MAX_LINES_LIMIT}. */
    private ToolResult executeRead(
            ToolCallContext context, String outputId, Integer startLineArg, Integer maxLinesArg) {
        int startLine = startLineArg == null ? DEFAULT_START_LINE : startLineArg;
        if (startLine < 1) {
            return ToolResult.error("startLine must be at least 1");
        }
        int requestedLines = maxLinesArg == null ? DEFAULT_MAX_LINES : maxLinesArg;
        if (requestedLines < 1) {
            return ToolResult.error("maxLines must be at least 1");
        }
        int effectiveLines = Math.min(requestedLines, MAX_LINES_LIMIT);
        Optional<ToolOutputSlice> sliceOptional =
                store.readLines(context.sessionKey(), outputId, startLine, effectiveLines);
        if (sliceOptional.isEmpty()) {
            return notFoundResult(outputId);
        }
        ToolOutputSlice slice = sliceOptional.get();
        String header = "[outputId=" + slice.outputId()
                + ", lines=" + slice.startLine() + "-" + slice.endLine()
                + ", totalLines=" + slice.totalLines()
                + ", totalBytes=" + slice.totalBytes()
                + ", truncated=" + slice.truncated() + "]";
        String body = slice.endLine() == 0 ? "(empty range)" : slice.content();
        JsonObject details = JsonObject.builder()
                .put("outputId", slice.outputId())
                .put("mode", "readLines")
                .put("startLine", slice.startLine())
                .put("endLine", slice.endLine())
                .put("totalLines", slice.totalLines())
                .put("totalBytes", slice.totalBytes())
                .put("truncated", slice.truncated())
                .build();
        return ToolResult.of(List.of(TextContent.of(header + "\n" + body)), details, false);
    }

    /** Returns an opaque error so callers cannot distinguish missing vs. cross-tenant IDs. */
    private static ToolResult notFoundResult(String outputId) {
        return ToolResult.error("Tool output not found or inaccessible: " + outputId);
    }
}
