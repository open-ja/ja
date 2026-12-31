/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp;

import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable result of an MCP tools/call operation.
 *
 * @author kongweiguang
 * @param content model-compatible text and image content extracted from MCP content blocks
 * @param isError tool-level failure reported by the MCP server
 * @param rawPayload safe, bounded metadata projected from the raw tools/call result
 */
public record McpCallResult(List<ContentBlock> content, boolean isError, Object rawPayload) {
    private static final int MAX_CONTENT_TYPE_ENTRIES = 16;

    /** Takes defensive content and payload snapshots while allowing an absent raw payload. */
    public McpCallResult {
        Objects.requireNonNull(content, "content");
        content = List.copyOf(content);
        rawPayload = JsonMaps.copyValue(rawPayload);
    }

    /**
     * Projects this result into bounded metadata safe for ToolResult details, SSE, and logs.
     *
     * <p>Only the server/tool identity, error flag, and aggregate content shape are exposed.
     * Base64 image/binary payloads and unrestricted nested response objects are never retained.
     *
     * @param serverId configured MCP server identity
     * @param toolName remote MCP tool name
     * @return bounded metadata object without payload bodies
     */
    public Map<String, Object> safeDetails(String serverId, String toolName) {
        return safeDetails(serverId, toolName, isError, content);
    }

    /**
     * Builds bounded metadata from any content list so adapters stay safe even with custom clients.
     *
     * @param serverId configured MCP server identity
     * @param toolName remote MCP tool name
     * @param isError tool-level failure flag
     * @param content decoded content blocks
     * @return bounded metadata object without payload bodies
     */
    public static Map<String, Object> safeDetails(
            String serverId, String toolName, boolean isError, List<ContentBlock> content) {
        List<ContentBlock> blocks = content == null ? List.of() : content;
        Set<String> types = new LinkedHashSet<>();
        int attachmentCount = 0;
        for (ContentBlock block : blocks) {
            if (block instanceof ImageContent) {
                types.add("image");
                attachmentCount++;
            } else if (block instanceof DocumentContent) {
                types.add("document");
                attachmentCount++;
            } else if (block instanceof AttachmentContent attachment) {
                types.add(attachment.modality().name().toLowerCase(Locale.ROOT));
                attachmentCount++;
            } else if (block instanceof TextContent) {
                types.add("text");
            } else if (block instanceof ThinkingContent) {
                types.add("thinking");
            } else if (block instanceof ToolCall) {
                types.add("tool_call");
            } else {
                types.add("other");
            }
        }
        List<Object> contentTypes = new ArrayList<>();
        for (String type : types) {
            if (contentTypes.size() >= MAX_CONTENT_TYPE_ENTRIES) {
                break;
            }
            contentTypes.add(type);
        }
        return JsonMaps.builder()
                .put("mcpServerId", serverId == null ? "" : serverId)
                .put("mcpToolName", toolName == null ? "" : toolName)
                .put("isError", isError)
                .put("contentCount", blocks.size())
                .put("contentTypes", contentTypes)
                .put("attachmentCount", attachmentCount)
                .build();
    }
}
