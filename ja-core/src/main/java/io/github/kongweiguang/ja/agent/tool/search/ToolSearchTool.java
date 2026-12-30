/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionTarget;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Built-in read-only tool allowing models to discover and load authorized deferred tools on demand.
 *
 * <p>The tool description and schema stay completely static (never embedding dynamic server or tool
 * names) to keep provider prompt-cache prefixes stable across turns. Every result returned by the
 * configured {@link ToolSearchStrategy} is filtered strictly against the run's pre-authorized
 * candidate pool so custom strategies can never escalate tool access.
 *
 * @author kongweiguang
 */
public final class ToolSearchTool implements AgentTool {
    /** Canonical model-facing tool name. */
    public static final String TOOL_NAME = "tool_search";
    /** Details JSON property key storing ordered discovered tool names for durable checkpointing. */
    public static final String DETAILS_DISCOVERED_TOOLS_KEY = "discoveredTools";
    /** Details JSON property key mapping each discovered tool name to its concise summary. */
    public static final String DETAILS_SUMMARIES_KEY = "summaries";

    private static final String STATIC_DESCRIPTION =
            "Search deferred tools by keywords or capability description and load matching tools "
                    + "for use on subsequent turns.";

    private static final ToolFlags FLAGS = ToolFlags.builder()
            .readOnly(true)
            .concurrencySafe(true)
            .evictable(true)
            .prunable(true)
            .requiresApproval(false)
            .returnDirect(false)
            .replayPolicy(ReplayPolicy.SAFE)
            .executionTarget(ToolExecutionTarget.HOST)
            .deferred(false)
            .build();

    private final ToolSearchOptions options;
    private final Function<RunKey, List<ToolSearchCandidate>> candidateProvider;
    private final ToolDefinition definition;

    /**
     * Creates the built-in {@value #TOOL_NAME} tool backed by {@code options} and a per-run
     * authorized candidate supplier.
     *
     * @param options search limits and ranking strategy
     * @param candidateProvider supplier returning authorized deferred candidates for a run
     */
    public ToolSearchTool(
            ToolSearchOptions options,
            Function<RunKey, List<ToolSearchCandidate>> candidateProvider) {
        this.options = Objects.requireNonNull(options, "options");
        this.candidateProvider = Objects.requireNonNull(candidateProvider, "candidateProvider");
        this.definition = buildDefinition(options.maxLimit());
    }

    /** Returns the static model-facing tool definition for {@value #TOOL_NAME}. */
    @Override
    public ToolDefinition definition() {
        return definition;
    }

    /** Declares read-only, concurrency-safe, replay-safe, eager execution capabilities. */
    @Override
    public ToolFlags flags() {
        return FLAGS;
    }

    /**
     * Searches the run's authorized deferred candidates, discards any match outside the allowlist,
     * and emits both concise model text and structured {@value #DETAILS_DISCOVERED_TOOLS_KEY}
     * audit details.
     */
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

        String query;
        Integer limitArg;
        try {
            query = arguments.getString("query");
            limitArg = arguments.getInt("limit");
        } catch (JaException | IllegalArgumentException error) {
            return CompletableFuture.completedFuture(
                    ToolResult.error("Invalid arguments: " + error.getMessage()));
        }

        if (query == null || query.isBlank()) {
            return CompletableFuture.completedFuture(
                    ToolResult.error("query is required and cannot be blank"));
        }
        int requestedLimit = limitArg == null ? options.defaultLimit() : limitArg;
        if (requestedLimit < 1) {
            return CompletableFuture.completedFuture(ToolResult.error("limit must be at least 1"));
        }
        int effectiveLimit = Math.min(requestedLimit, options.maxLimit());
        String trimmedQuery = query.trim();

        List<ToolSearchCandidate> rawCandidates = candidateProvider.apply(context.runKey());
        Map<String, ToolSearchCandidate> allowedByName = new LinkedHashMap<>();
        if (rawCandidates != null) {
            for (ToolSearchCandidate candidate : rawCandidates) {
                if (candidate != null) {
                    allowedByName.putIfAbsent(candidate.name(), candidate);
                }
            }
        }

        if (allowedByName.isEmpty()) {
            return CompletableFuture.completedFuture(emptyResult(trimmedQuery));
        }

        List<ToolSearchCandidate> authorizedCandidates = List.copyOf(allowedByName.values());
        List<ToolSearchMatch> rawMatches = options.strategy()
                .search(new ToolSearchQuery(trimmedQuery, effectiveLimit), authorizedCandidates);

        List<ToolSearchMatch> verifiedMatches = new ArrayList<>();
        LinkedHashSet<String> discoveredNames = new LinkedHashSet<>();
        if (rawMatches != null) {
            for (ToolSearchMatch match : rawMatches) {
                if (match == null) {
                    continue;
                }
                ToolSearchCandidate allowedCandidate = allowedByName.get(match.toolName());
                if (allowedCandidate == null || !discoveredNames.add(match.toolName())) {
                    continue;
                }
                String summary = match.summary().isEmpty()
                        ? Bm25ToolSearchStrategy.summarize(allowedCandidate.description())
                        : match.summary();
                verifiedMatches.add(new ToolSearchMatch(match.toolName(), match.score(), summary));
                if (verifiedMatches.size() >= effectiveLimit) {
                    break;
                }
            }
        }

        if (verifiedMatches.isEmpty()) {
            return CompletableFuture.completedFuture(emptyResult(trimmedQuery));
        }

        List<JsonValue> jsonNames = new ArrayList<>(verifiedMatches.size());
        JsonObject.Builder summaries = JsonObject.builder();
        StringBuilder body = new StringBuilder();
        body.append("Loaded ")
                .append(verifiedMatches.size())
                .append(" tool(s). They are available on your next turn:");
        for (ToolSearchMatch match : verifiedMatches) {
            jsonNames.add(JsonString.of(match.toolName()));
            summaries.put(match.toolName(), match.summary());
            body.append("\n- ").append(match.toolName());
            if (!match.summary().isEmpty()) {
                body.append(": ").append(match.summary());
            }
        }
        JsonObject details = JsonObject.builder()
                .put(DETAILS_DISCOVERED_TOOLS_KEY, JsonArray.of(jsonNames))
                .put(DETAILS_SUMMARIES_KEY, summaries.build())
                .build();
        return CompletableFuture.completedFuture(
                ToolResult.of(List.of(TextContent.of(body.toString())), details, false));
    }

    /**
     * Extracts the ordered, deduplicated list of discovered tool names from a {@code tool_search}
     * {@link ToolResult}'s structured details payload.
     *
     * @param result completed tool result; {@code null} or results without valid details return empty
     * @return immutable ordered list of non-blank discovered tool names
     */
    public static List<String> extractDiscoveredTools(ToolResult result) {
        if (result == null
                || result.isError()
                || !(result.details() instanceof JsonObject details)) {
            return List.of();
        }
        JsonValue raw = details.get(DETAILS_DISCOVERED_TOOLS_KEY);
        if (!(raw instanceof JsonArray array) || array.size() == 0) {
            return List.of();
        }
        LinkedHashSet<String> names = new LinkedHashSet<>();
        for (JsonValue element : array.values()) {
            if (element instanceof JsonString string && !string.value().isBlank()) {
                names.add(string.value());
            }
        }
        return names.isEmpty() ? List.of() : List.copyOf(names);
    }

    /** Builds the static JSON Schema definition parameterized only by the configured {@code maxLimit}. */
    private static ToolDefinition buildDefinition(int maxLimit) {
        JsonObject schema = JsonObject.builder()
                .put("type", "object")
                .put(
                        "properties",
                        JsonObject.builder()
                                .put(
                                        "query",
                                        JsonObject.builder()
                                                .put("type", "string")
                                                .put(
                                                        "description",
                                                        "Keywords or capability description of the tool to find.")
                                                .build())
                                .put(
                                        "limit",
                                        JsonObject.builder()
                                                .put("type", "integer")
                                                .put("minimum", 1)
                                                .put("maximum", maxLimit)
                                                .put("description", "Maximum number of tools to return.")
                                                .build())
                                .build())
                .put("required", JsonArray.of(JsonString.of("query")))
                .put("additionalProperties", false)
                .build();
        return new ToolDefinition(TOOL_NAME, STATIC_DESCRIPTION, schema);
    }

    /** Builds a clean non-error empty discovery result carrying an empty discovered-tools array. */
    private static ToolResult emptyResult(String query) {
        JsonObject details = JsonObject.builder()
                .put(DETAILS_DISCOVERED_TOOLS_KEY, JsonArray.of(List.of()))
                .put(DETAILS_SUMMARIES_KEY, JsonObject.empty())
                .build();
        return ToolResult.of(
                List.of(TextContent.of("No matching deferred tools found for query: " + query)),
                details,
                false);
    }
}
