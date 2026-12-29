/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link ToolOutputProjector} that persists oversized text to a {@link ToolOutputStore} before
 * replacing it with a bounded head/tail preview and retrieval pointer.
 *
 * <p>Enforces write-before-replace so output is never discarded unless storage succeeds; if persistence
 * fails, logs a sanitized warning and falls back to {@link DefaultToolOutputProjector}. Non-prunable
 * tools and {@link ReadToolOutputTool} itself are never offloaded to prevent recursive offload loops.
 *
 * @author kongweiguang
 */
public final class OffloadingToolOutputProjector implements ToolOutputProjector {
    /** Default UTF-8 byte threshold above which text output is offloaded: 64 KiB. */
    public static final int DEFAULT_MAX_BYTES = DefaultToolOutputProjector.DEFAULT_MAX_BYTES;
    /** Default line-count threshold above which text output is offloaded. */
    public static final int DEFAULT_MAX_LINES = DefaultToolOutputProjector.DEFAULT_MAX_LINES;
    /** Default number of leading preview lines retained alongside the pointer. */
    public static final int DEFAULT_PREVIEW_HEAD_LINES = 20;
    /** Default number of trailing preview lines retained alongside the pointer. */
    public static final int DEFAULT_PREVIEW_TAIL_LINES = 20;
    /** Default UTF-8 byte cap on the leading preview section. */
    public static final int DEFAULT_PREVIEW_HEAD_BYTES = 2048;
    /** Default UTF-8 byte cap on the trailing preview section. */
    public static final int DEFAULT_PREVIEW_TAIL_BYTES = 2048;

    private static final Logger LOG = LoggerFactory.getLogger(OffloadingToolOutputProjector.class);

    private final ToolOutputStore store;
    private final DefaultToolOutputProjector fallback;
    private final int maxBytes;
    private final int maxLines;
    private final int previewHeadLines;
    private final int previewTailLines;
    private final int previewHeadBytes;
    private final int previewTailBytes;

    /** Creates a projector using default 64 KiB / 2,000-line thresholds and default preview caps. */
    public OffloadingToolOutputProjector(ToolOutputStore store) {
        this(
                store,
                DEFAULT_MAX_BYTES,
                DEFAULT_MAX_LINES,
                DEFAULT_PREVIEW_HEAD_LINES,
                DEFAULT_PREVIEW_TAIL_LINES,
                DEFAULT_PREVIEW_HEAD_BYTES,
                DEFAULT_PREVIEW_TAIL_BYTES,
                new DefaultToolOutputProjector(DEFAULT_MAX_BYTES, DEFAULT_MAX_LINES));
    }

    /** Creates a projector with custom offload thresholds and matching fallback truncation bounds. */
    public OffloadingToolOutputProjector(ToolOutputStore store, int maxBytes, int maxLines) {
        this(
                store,
                maxBytes,
                maxLines,
                DEFAULT_PREVIEW_HEAD_LINES,
                DEFAULT_PREVIEW_TAIL_LINES,
                DEFAULT_PREVIEW_HEAD_BYTES,
                DEFAULT_PREVIEW_TAIL_BYTES,
                new DefaultToolOutputProjector(maxBytes, maxLines));
    }

    /** Creates a fully customized offloading projector with explicit preview limits and fallback. */
    public OffloadingToolOutputProjector(
            ToolOutputStore store,
            int maxBytes,
            int maxLines,
            int previewHeadLines,
            int previewTailLines,
            int previewHeadBytes,
            int previewTailBytes,
            DefaultToolOutputProjector fallback) {
        this.store = Objects.requireNonNull(store, "store");
        this.fallback = Objects.requireNonNull(fallback, "fallback");
        if (maxBytes < 1 || maxLines < 1) {
            throw new IllegalArgumentException("maxBytes and maxLines must be at least 1");
        }
        if (previewHeadLines < 0 || previewTailLines < 0) {
            throw new IllegalArgumentException("preview line counts cannot be negative");
        }
        if (previewHeadBytes < 0 || previewTailBytes < 0) {
            throw new IllegalArgumentException("preview byte limits cannot be negative");
        }
        this.maxBytes = maxBytes;
        this.maxLines = maxLines;
        this.previewHeadLines = previewHeadLines;
        this.previewTailLines = previewTailLines;
        this.previewHeadBytes = previewHeadBytes;
        this.previewTailBytes = previewTailBytes;
    }

    /**
     * Offloads oversized textual output while leaving non-prunable tools, {@code read_tool_output},
     * small results, and binary attachments untouched.
     */
    @Override
    public ToolResult project(ToolCallContext context, AgentTool tool, ToolResult result) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(tool, "tool");
        Objects.requireNonNull(result, "result");

        String toolName = tool.definition().name();
        if (!tool.flags().prunable() || ReadToolOutputTool.TOOL_NAME.equals(toolName)) {
            return result;
        }
        String original = flatten(result.content());
        int originalBytes = utf8Length(original);
        int originalLines = lineCount(original);
        boolean byteExceeded = originalBytes > maxBytes;
        boolean lineExceeded = originalLines > maxLines;
        if (!byteExceeded && !lineExceeded) {
            return result;
        }

        StoredToolOutputRef ref;
        try {
            ref = store.save(
                    context.sessionKey(),
                    context.runId(),
                    context.toolCallId(),
                    toolName,
                    original);
        } catch (RuntimeException error) {
            LOG.warn(
                    "Failed to offload tool output for tool={} runId={} callId={} ({}); falling back to truncation",
                    toolName,
                    context.runId(),
                    context.toolCallId(),
                    error.getClass().getSimpleName());
            return fallback.project(context, tool, result);
        }

        String reason = byteExceeded && lineExceeded
                ? "BYTE_AND_LINE_LIMIT"
                : byteExceeded ? "BYTE_LIMIT" : "LINE_LIMIT";
        String pointer = "[full output offloaded: outputId=" + ref.outputId()
                + ", totalBytes=" + ref.totalBytes()
                + ", totalLines=" + ref.totalLines()
                + "; call " + ReadToolOutputTool.TOOL_NAME + " to inspect specific lines or search]";
        Preview preview = buildPreview(original, pointer);
        String projectedText = joinPreview(preview.head(), pointer, preview.tail());

        JsonObject offload = JsonObject.builder()
                .put("outputId", ref.outputId())
                .put("totalBytes", ref.totalBytes())
                .put("totalLines", ref.totalLines())
                .put("reason", reason)
                .put("headBytes", utf8Length(preview.head()))
                .put("tailBytes", utf8Length(preview.tail()))
                .build();
        return new ToolResult(
                withProjectedText(result.content(), projectedText),
                detailsWithOffload(result.details(), offload),
                result.isError(),
                result.terminate(),
                result.duration());
    }

    /**
     * Selects disjoint UTF-8-safe head and tail previews bounded by both configured caps and the
     * remaining threshold budget after accounting for the retrieval pointer.
     */
    private Preview buildPreview(String original, String pointer) {
        int remainingBudget = Math.max(0, maxBytes - utf8Length(pointer) - 2);
        int headByteBudget = Math.min(previewHeadBytes, remainingBudget / 2);
        int tailByteBudget = Math.min(previewTailBytes, Math.max(0, remainingBudget - headByteBudget));
        List<String> lines = Arrays.asList(original.split("\\R", -1));
        if (lines.size() <= 1) {
            return new Preview(
                    utf8Prefix(original, headByteBudget),
                    utf8Suffix(original, tailByteBudget));
        }
        int headLineCount = Math.min(previewHeadLines, Math.max(0, lines.size() / 2));
        int tailLineCount = Math.min(previewTailLines, lines.size() - headLineCount);
        String head = headLineCount == 0
                ? ""
                : utf8Prefix(String.join("\n", lines.subList(0, headLineCount)), headByteBudget);
        String tail = tailLineCount == 0
                ? ""
                : utf8Suffix(
                        String.join("\n", lines.subList(lines.size() - tailLineCount, lines.size())),
                        tailByteBudget);
        return new Preview(head, tail);
    }

    /** Joins non-empty head, pointer, and tail sections with newline separators. */
    private static String joinPreview(String head, String pointer, String tail) {
        StringBuilder builder = new StringBuilder();
        if (!head.isEmpty()) {
            builder.append(head).append('\n');
        }
        builder.append(pointer);
        if (!tail.isEmpty()) {
            builder.append('\n').append(tail);
        }
        return builder.toString();
    }

    /** Replaces textual blocks with the offloaded preview while preserving attachments verbatim. */
    private static List<ContentBlock> withProjectedText(
            List<ContentBlock> originalContent, String projectedText) {
        List<ContentBlock> projected = new ArrayList<>(originalContent.size() + 1);
        boolean textInserted = false;
        for (ContentBlock block : originalContent) {
            if (block instanceof AttachmentContent) {
                projected.add(block);
                continue;
            }
            if (!textInserted) {
                projected.add(TextContent.of(projectedText));
                textInserted = true;
            }
        }
        if (!textInserted) {
            projected.add(TextContent.of(projectedText));
        }
        return List.copyOf(projected);
    }

    /** Flattens textual blocks only so attachment base64 payloads never trigger offloading. */
    private static String flatten(List<ContentBlock> content) {
        StringBuilder text = new StringBuilder();
        for (ContentBlock block : content) {
            if (block instanceof AttachmentContent) {
                continue;
            }
            String rendered;
            if (block instanceof TextContent textContent) {
                rendered = textContent.text();
            } else if (block instanceof ThinkingContent thinking) {
                rendered = thinking.thinking();
            } else if (block instanceof ToolCall call) {
                rendered = call.name() + ' ' + call.arguments();
            } else {
                continue;
            }
            if (!text.isEmpty()) {
                text.append('\n');
            }
            text.append(rendered);
        }
        return text.toString();
    }

    /** Adds structured offload metadata without discarding existing result details. */
    private static JsonValue detailsWithOffload(JsonValue details, JsonObject offload) {
        JsonObject.Builder builder = JsonObject.builder();
        if (details instanceof JsonObject object) {
            object.fields().forEach(builder::put);
        } else if (details != null) {
            builder.put("originalDetails", details);
        }
        return builder.put("offload", offload).build();
    }

    /** Counts lines consistently with {@link InMemoryToolOutputStore}. */
    private static int lineCount(String text) {
        if (text.isEmpty()) {
            return 0;
        }
        return text.split("\\R", -1).length;
    }

    /** Computes exact UTF-8 byte length without allocating an encoded copy. */
    private static int utf8Length(String text) {
        int bytes = 0;
        for (int offset = 0; offset < text.length();) {
            int codePoint = text.codePointAt(offset);
            bytes += utf8Length(codePoint);
            offset += Character.charCount(codePoint);
        }
        return bytes;
    }

    /** Returns the UTF-8 width of one Unicode code point. */
    private static int utf8Length(int codePoint) {
        if (codePoint <= 0x7f) {
            return 1;
        }
        if (codePoint <= 0x7ff) {
            return 2;
        }
        if (codePoint <= 0xffff) {
            return 3;
        }
        return 4;
    }

    /** Takes the longest prefix fitting within {@code maxBytes} without splitting a code point. */
    private static String utf8Prefix(String text, int maxBytes) {
        if (maxBytes <= 0) {
            return "";
        }
        int bytes = 0;
        int end = 0;
        while (end < text.length()) {
            int codePoint = text.codePointAt(end);
            int codePointBytes = utf8Length(codePoint);
            if (bytes + codePointBytes > maxBytes) {
                break;
            }
            bytes += codePointBytes;
            end += Character.charCount(codePoint);
        }
        return text.substring(0, end);
    }

    /** Takes the longest suffix fitting within {@code maxBytes} without splitting a code point. */
    private static String utf8Suffix(String text, int maxBytes) {
        if (maxBytes <= 0) {
            return "";
        }
        int bytes = 0;
        int start = text.length();
        while (start > 0) {
            int codePoint = text.codePointBefore(start);
            int codePointBytes = utf8Length(codePoint);
            if (bytes + codePointBytes > maxBytes) {
                break;
            }
            bytes += codePointBytes;
            start -= Character.charCount(codePoint);
        }
        return text.substring(start);
    }

    /** Immutable head/tail preview pair. */
    private record Preview(String head, String tail) {
    }
}
