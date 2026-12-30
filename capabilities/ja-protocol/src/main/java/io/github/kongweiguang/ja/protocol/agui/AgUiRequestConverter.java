/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.agui;

import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.protocol.ProtocolMediaGuard;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Parses AG-UI 1.0 {@code RunAgentInput} JSON payloads and converts the latest user turn into a
 * Ja {@link RunRequest} while enforcing {@link ProtocolMediaPolicy}.
 *
 * <p>Remote media URLs are rejected by default to prevent SSRF, and inline base64 payloads are
 * decoded and checked against {@link ProtocolMediaPolicy#maxInlineBytes()} before constructing
 * domain attachments.
 *
 * @author kongweiguang
 */
public final class AgUiRequestConverter {
    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates a converter with default Jackson JSON codec and fail-closed media policy. */
    public AgUiRequestConverter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /** Creates a converter using the supplied codec and fail-closed default media policy. */
    public AgUiRequestConverter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates a converter with explicit JSON codec and media policy boundaries.
     *
     * @param codec non-null JSON codec
     * @param mediaPolicy non-null media validation policy
     */
    public AgUiRequestConverter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /** Parses a raw JSON AG-UI request body into an immutable {@link AgUiRunInput}. */
    public AgUiRunInput parse(String json) {
        if (json == null || json.isBlank()) {
            throw JaException.invalidArgument("AG-UI request body cannot be blank");
        }
        JsonObject root;
        try {
            root = codec.parseObject(json);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.PROTOCOL_ERROR) {
                throw JaException.invalidArgument(
                        "Invalid AG-UI request JSON: " + error.getMessage());
            }
            throw error;
        }
        return parse(root);
    }

    /** Validates and converts a parsed {@link JsonObject} into an immutable {@link AgUiRunInput}. */
    public AgUiRunInput parse(JsonObject root) {
        Objects.requireNonNull(root, "root");
        String threadId = root.getString("threadId");
        String runId = root.getString("runId");
        List<AgUiRunInput.AgUiMessage> messages = parseMessages(root.getArray("messages"));
        List<JsonObject> tools = parseObjectArray(root.getArray("tools"), "tools");
        List<AgUiRunInput.ContextItem> context = parseContext(root.getArray("context"));
        JsonValue state = root.get("state");
        if (state instanceof JsonNull) {
            state = null;
        }
        JsonObject forwardedProps = root.getObject("forwardedProps");
        List<AgUiRunInput.ResumeEntry> resume = parseResume(root.getArray("resume"));
        return new AgUiRunInput(
                threadId, runId, messages, tools, context, state, forwardedProps, resume);
    }

    /** Parses raw AG-UI JSON and converts the latest user message into a Ja {@link RunRequest}. */
    public RunRequest<String> toRunRequest(String json) {
        return toRunRequest(parse(json));
    }

    /**
     * Converts a parsed {@link AgUiRunInput} into a Ja {@link RunRequest} for the latest user
     * message, attaching AG-UI identifiers to {@link RunOptions#metadata()}.
     *
     * @param input parsed AG-UI run input
     * @return immutable Ja run request
     */
    public RunRequest<String> toRunRequest(AgUiRunInput input) {
        Objects.requireNonNull(input, "input");
        AgUiRunInput.AgUiMessage latestUser = findLatestUserMessage(input.messages());
        if (latestUser == null) {
            throw JaException.invalidArgument("AG-UI request must contain at least one user message");
        }
        List<ContentBlock> blocks = extractContentBlocks(latestUser.content());
        if (blocks.isEmpty()) {
            throw JaException.invalidArgument("AG-UI user message contains no supported content");
        }
        Map<String, String> metadata = new LinkedHashMap<>();
        if (input.threadId() != null) {
            metadata.put("agui.threadId", input.threadId());
        }
        if (input.runId() != null) {
            metadata.put("agui.runId", input.runId());
        }
        if (latestUser.id() != null) {
            metadata.put("agui.messageId", latestUser.id());
        }
        RunOptions options = metadata.isEmpty()
                ? RunOptions.empty()
                : RunOptions.builder().metadata(metadata).build();
        RunRequest.Builder<String> builder = RunRequest.<String>builder()
                .message(new UserMessage(blocks))
                .options(options);
        if (input.runId() != null) {
            builder.operationKey(input.runId());
        }
        return builder.build();
    }

    /** Parses the optional {@code messages} array into typed AG-UI messages. */
    private static List<AgUiRunInput.AgUiMessage> parseMessages(JsonArray array) {
        if (array == null) {
            return List.of();
        }
        List<AgUiRunInput.AgUiMessage> result = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            JsonValue item = array.get(i);
            if (!(item instanceof JsonObject obj)) {
                throw JaException.invalidArgument("messages[" + i + "] must be a JSON object");
            }
            String role = obj.getString("role");
            if (role == null || role.isBlank()) {
                throw JaException.invalidArgument("messages[" + i + "].role must not be blank");
            }
            JsonValue content = obj.get("content");
            if (content instanceof JsonNull) {
                content = null;
            }
            List<JsonObject> toolCalls = parseObjectArray(obj.getArray("toolCalls"), "toolCalls");
            result.add(new AgUiRunInput.AgUiMessage(
                    obj.getString("id"),
                    role,
                    obj.getString("name"),
                    content,
                    toolCalls,
                    obj.getString("toolCallId"),
                    obj.getString("error")));
        }
        return result;
    }

    /** Parses the optional {@code context} array into structured description/value pairs. */
    private static List<AgUiRunInput.ContextItem> parseContext(JsonArray array) {
        if (array == null) {
            return List.of();
        }
        List<AgUiRunInput.ContextItem> result = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            JsonValue item = array.get(i);
            if (!(item instanceof JsonObject obj)) {
                throw JaException.invalidArgument("context[" + i + "] must be a JSON object");
            }
            String description = obj.getString("description");
            String value = obj.getString("value");
            if (description == null || value == null) {
                throw JaException.invalidArgument(
                        "context[" + i + "] requires string description and value");
            }
            result.add(new AgUiRunInput.ContextItem(description, value));
        }
        return result;
    }

    /** Parses the optional {@code resume} array used for HITL interrupt resolution. */
    private static List<AgUiRunInput.ResumeEntry> parseResume(JsonArray array) {
        if (array == null) {
            return List.of();
        }
        List<AgUiRunInput.ResumeEntry> result = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            JsonValue item = array.get(i);
            if (!(item instanceof JsonObject obj)) {
                throw JaException.invalidArgument("resume[" + i + "] must be a JSON object");
            }
            String interruptId = obj.getString("interruptId");
            if (interruptId == null || interruptId.isBlank()) {
                throw JaException.invalidArgument("resume[" + i + "].interruptId must not be blank");
            }
            JsonValue payload = obj.get("payload");
            if (payload instanceof JsonNull) {
                payload = null;
            }
            result.add(new AgUiRunInput.ResumeEntry(
                    interruptId, obj.getString("status"), payload));
        }
        return result;
    }

    /** Parses a JSON array whose elements must all be JSON objects. */
    private static List<JsonObject> parseObjectArray(JsonArray array, String fieldName) {
        if (array == null) {
            return List.of();
        }
        List<JsonObject> result = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            JsonValue item = array.get(i);
            if (!(item instanceof JsonObject obj)) {
                throw JaException.invalidArgument(fieldName + "[" + i + "] must be a JSON object");
            }
            result.add(obj);
        }
        return result;
    }

    /**
     * Finds the last message with role {@code user}, rejecting stateless requests that terminate
     * with a {@code tool} result continuation so earlier user prompts are never silently re-run.
     */
    private static AgUiRunInput.AgUiMessage findLatestUserMessage(
            List<AgUiRunInput.AgUiMessage> messages) {
        if (!messages.isEmpty()) {
            AgUiRunInput.AgUiMessage tail = messages.get(messages.size() - 1);
            if ("tool".equalsIgnoreCase(tail.role())) {
                throw JaException.invalidArgument(
                        "Stateless AG-UI request ending with a tool result cannot re-run an "
                                + "earlier user prompt; submit tool outputs via resume or append "
                                + "a follow-up user message");
            }
        }
        for (int i = messages.size() - 1; i >= 0; i--) {
            AgUiRunInput.AgUiMessage candidate = messages.get(i);
            if ("user".equalsIgnoreCase(candidate.role())) {
                return candidate;
            }
        }
        return null;
    }

    /** Converts a string or block-array AG-UI message content value into Ja content blocks. */
    private List<ContentBlock> extractContentBlocks(JsonValue content) {
        if (content == null || content instanceof JsonNull) {
            return List.of();
        }
        if (content instanceof JsonString str) {
            return List.of(TextContent.of(str.value()));
        }
        if (!(content instanceof JsonArray array)) {
            throw JaException.invalidArgument("AG-UI message content must be a string or array");
        }
        List<ContentBlock> blocks = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            JsonValue item = array.get(i);
            if (!(item instanceof JsonObject block)) {
                throw JaException.invalidArgument("content[" + i + "] must be a JSON object");
            }
            String type = block.getString("type");
            if (type == null || type.isBlank()) {
                throw JaException.invalidArgument("content[" + i + "].type must not be blank");
            }
            switch (type.toLowerCase(Locale.ROOT)) {
                case "text" -> {
                    String text = block.getString("text");
                    if (text != null) {
                        blocks.add(TextContent.of(text));
                    }
                }
                case "binary", "file", "image", "image_url" -> blocks.add(convertMediaBlock(block));
                default -> throw JaException.invalidArgument(
                        "Unsupported AG-UI content block type: " + type);
            }
        }
        return blocks;
    }

    /** Converts one binary/file/image content block under {@link ProtocolMediaPolicy}. */
    private ContentBlock convertMediaBlock(JsonObject block) {
        String mimeType = block.getString("mimeType");
        if (mimeType == null) {
            mimeType = block.getString("mediaType");
        }
        String filename = block.getString("filename");
        String inlineData = block.getString("data");
        String url = block.getString("url");
        if (url == null) {
            JsonObject imageUrl = block.getObject("image_url");
            if (imageUrl != null) {
                url = imageUrl.getString("url");
            }
        }
        if (inlineData != null && !inlineData.isBlank()) {
            return buildInlineAttachment(inlineData, mimeType, filename);
        }
        if (url == null || url.isBlank()) {
            throw JaException.invalidArgument("Media content block requires 'data' or 'url'");
        }
        if (ProtocolMediaGuard.isDataUri(url)) {
            ProtocolMediaGuard.ParsedDataUri parsed = ProtocolMediaGuard.parseBase64DataUri(
                    url, mimeType, mediaPolicy, "AG-UI media");
            return buildAttachmentFromValidated(parsed.compactBase64(), parsed.mimeType(), filename);
        }
        URI uri = ProtocolMediaGuard.validateRemoteMediaUrl(url, mediaPolicy);
        return TextContent.of("[media:" + SensitiveDataSanitizer.sanitize(uri.toString()) + "]");
    }

    /** Validates base64 encoding, decoded byte size, and creates the matching Ja attachment block. */
    private ContentBlock buildInlineAttachment(
            String rawBase64, String mimeType, String filename) {
        if (mimeType == null || mimeType.isBlank()) {
            throw JaException.invalidAttachment("Inline media block requires a MIME type");
        }
        String normalizedMime = mimeType.strip().toLowerCase(Locale.ROOT);
        String compactBase64 = ProtocolMediaGuard.validateInlineBase64(
                rawBase64, mediaPolicy.maxInlineBytes(), "AG-UI media");
        return buildAttachmentFromValidated(compactBase64, normalizedMime, filename);
    }

    /** Builds either an {@link ImageContent} or {@link DocumentContent} from validated base64. */
    private static ContentBlock buildAttachmentFromValidated(
            String compactBase64, String normalizedMime, String filename) {
        if (normalizedMime.startsWith("image/")) {
            return new ImageContent(compactBase64, normalizedMime);
        }
        return new DocumentContent(
                compactBase64, normalizedMime, resolveFileName(filename, normalizedMime));
    }

    /** Supplies a safe default document filename when the client omitted one. */
    private static String resolveFileName(String filename, String mimeType) {
        if (filename != null && !filename.isBlank()) {
            return filename.strip();
        }
        return switch (mimeType) {
            case "application/pdf" -> "document.pdf";
            case "text/plain" -> "document.txt";
            case "text/markdown" -> "document.md";
            case "text/csv" -> "document.csv";
            case "application/json" -> "document.json";
            default -> "attachment";
        };
    }
}
