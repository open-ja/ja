/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.aisdk;

import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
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
 * Parses Vercel AI SDK v5+ {@code useChat} JSON bodies and converts the latest user message into a
 * Ja {@link RunRequest} under {@link ProtocolMediaPolicy}.
 *
 * <p>Enforces fail-closed remote URL blocking and strict inline base64 byte-size checks before
 * creating Ja multimodal attachment blocks.
 *
 * @author kongweiguang
 */
public final class AiSdkRequestConverter {
    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates a converter with default Jackson JSON codec and fail-closed media policy. */
    public AiSdkRequestConverter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /** Creates a converter using the supplied codec and default fail-closed media policy. */
    public AiSdkRequestConverter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates a converter with explicit JSON codec and media policy boundaries.
     *
     * @param codec non-null JSON codec
     * @param mediaPolicy non-null media validation policy
     */
    public AiSdkRequestConverter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /** Parses a raw JSON {@code useChat} request body into an immutable {@link AiSdkChatRequest}. */
    public AiSdkChatRequest parse(String json) {
        if (json == null || json.isBlank()) {
            throw JaException.invalidArgument("AI SDK chat request body cannot be blank");
        }
        Map<String, Object> root;
        try {
            root = codec.parseObject(json);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.PROTOCOL_ERROR) {
                throw JaException.invalidArgument(
                        "Invalid AI SDK request JSON: " + error.getMessage());
            }
            throw error;
        }
        return parse(root);
    }

    /** Validates and converts a parsed JSON object map into an immutable {@link AiSdkChatRequest}. */
    public AiSdkChatRequest parse(Map<String, Object> root) {
        Objects.requireNonNull(root, "root");
        String id = JsonMaps.getString(root, "id");
        String trigger = JsonMaps.getString(root, "trigger");
        Map<String, Object> metadata = JsonMaps.getObject(root, "metadata");
        List<AiSdkChatRequest.UiMessage> messages = parseMessages(JsonMaps.getList(root, "messages"));
        return new AiSdkChatRequest(id, messages, trigger, metadata);
    }

    /** Parses raw {@code useChat} JSON and converts the latest user message into a {@link RunRequest}. */
    public RunRequest<String> toRunRequest(String json) {
        return toRunRequest(parse(json));
    }

    /**
     * Converts a parsed {@link AiSdkChatRequest} into a Ja {@link RunRequest} for the latest user
     * turn, carrying chat identifiers in {@link RunOptions#metadata()}.
     *
     * @param request parsed AI SDK chat request
     * @return immutable Ja run request
     */
    public RunRequest<String> toRunRequest(AiSdkChatRequest request) {
        Objects.requireNonNull(request, "request");
        AiSdkChatRequest.UiMessage latestUser = findLatestUserMessage(request.messages());
        if (latestUser == null) {
            throw JaException.invalidArgument(
                    "AI SDK chat request must contain at least one user message");
        }
        List<ContentBlock> blocks = extractContentBlocks(latestUser);
        if (blocks.isEmpty()) {
            throw JaException.invalidArgument("AI SDK user message contains no supported content");
        }
        Map<String, String> metadata = new LinkedHashMap<>();
        if (request.id() != null) {
            metadata.put("aisdk.chatId", request.id());
        }
        if (request.trigger() != null) {
            metadata.put("aisdk.trigger", request.trigger());
        }
        if (latestUser.id() != null) {
            metadata.put("aisdk.messageId", latestUser.id());
        }
        RunOptions options = metadata.isEmpty()
                ? RunOptions.empty()
                : RunOptions.builder().metadata(metadata).build();
        return RunRequest.<String>builder()
                .message(new UserMessage(blocks))
                .options(options)
                .build();
    }

    /** Parses the {@code messages} array into typed {@link AiSdkChatRequest.UiMessage} entries. */
    private static List<AiSdkChatRequest.UiMessage> parseMessages(List<Object> array) {
        if (array == null) {
            return List.of();
        }
        List<AiSdkChatRequest.UiMessage> result = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            Map<String, Object> obj = asObject(array.get(i), "messages[" + i + "] must be a JSON object");
            String role = JsonMaps.getString(obj, "role");
            if (role == null || role.isBlank()) {
                throw JaException.invalidArgument("messages[" + i + "].role must not be blank");
            }
            List<AiSdkChatRequest.UiPart> parts = parseParts(JsonMaps.getList(obj, "parts"), i);
            String content = JsonMaps.getString(obj, "content");
            result.add(new AiSdkChatRequest.UiMessage(JsonMaps.getString(obj, "id"), role, parts, content));
        }
        return result;
    }

    /** Parses one message's {@code parts} array into typed {@link AiSdkChatRequest.UiPart} entries. */
    private static List<AiSdkChatRequest.UiPart> parseParts(List<Object> array, int messageIndex) {
        if (array == null) {
            return List.of();
        }
        List<AiSdkChatRequest.UiPart> parts = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            Map<String, Object> obj = asObject(
                    array.get(i),
                    "messages[" + messageIndex + "].parts[" + i + "] must be a JSON object");
            String type = JsonMaps.getString(obj, "type");
            if (type == null || type.isBlank()) {
                throw JaException.invalidArgument(
                        "messages[" + messageIndex + "].parts[" + i + "].type must not be blank");
            }
            String mediaType = JsonMaps.getString(obj, "mediaType");
            if (mediaType == null) {
                mediaType = JsonMaps.getString(obj, "mimeType");
            }
            parts.add(new AiSdkChatRequest.UiPart(
                    type,
                    JsonMaps.getString(obj, "text"),
                    JsonMaps.getString(obj, "url"),
                    mediaType,
                    JsonMaps.getString(obj, "filename"),
                    obj));
        }
        return parts;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asObject(Object item, String errorMessage) {
        if (item instanceof Map<?, ?> map) {
            return (Map<String, Object>) map;
        }
        throw JaException.invalidArgument(errorMessage);
    }

    /**
     * Finds the last message with role {@code user}, rejecting stateless requests ending with a
     * {@code tool} result message so callers never silently re-run an earlier user prompt.
     */
    private static AiSdkChatRequest.UiMessage findLatestUserMessage(
            List<AiSdkChatRequest.UiMessage> messages) {
        if (!messages.isEmpty()) {
            AiSdkChatRequest.UiMessage tail = messages.get(messages.size() - 1);
            if ("tool".equalsIgnoreCase(tail.role())) {
                throw JaException.invalidArgument(
                        "Stateless AI SDK request ending with a tool result cannot re-run an "
                                + "earlier user prompt; submit tool outputs to the suspended run "
                                + "or append a follow-up user message");
            }
        }
        for (int i = messages.size() - 1; i >= 0; i--) {
            AiSdkChatRequest.UiMessage candidate = messages.get(i);
            if ("user".equalsIgnoreCase(candidate.role())) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * Converts {@code parts} into Ja content blocks, falling back to legacy flat {@code content}
     * whenever {@code parts} is empty or yields zero usable input blocks.
     */
    private List<ContentBlock> extractContentBlocks(AiSdkChatRequest.UiMessage message) {
        List<ContentBlock> blocks = new ArrayList<>();
        boolean sawToolResultPart = false;
        for (AiSdkChatRequest.UiPart part : message.parts()) {
            String type = part.type().toLowerCase(Locale.ROOT);
            switch (type) {
                case "text" -> {
                    if (part.text() != null) {
                        blocks.add(TextContent.of(part.text()));
                    }
                }
                case "file", "image" -> blocks.add(convertFilePart(part));
                case "tool-result", "tool_result", "tool-output-available" -> sawToolResultPart = true;
                default -> {
                    // Ignore non-user-input UI metadata parts (for example step-start markers).
                }
            }
        }
        if (blocks.isEmpty() && message.content() != null) {
            blocks.add(TextContent.of(message.content()));
        }
        if (blocks.isEmpty() && sawToolResultPart) {
            throw JaException.invalidArgument(
                    "Stateless AI SDK request ending with a tool result cannot be converted to a "
                            + "new user prompt; submit tool outputs to the suspended run or "
                            + "append a follow-up user message");
        }
        return blocks;
    }

    /** Converts a {@code file} or {@code image} UI part under {@link ProtocolMediaGuard}. */
    private ContentBlock convertFilePart(AiSdkChatRequest.UiPart part) {
        String url = part.url();
        if (url == null || url.isBlank()) {
            throw JaException.invalidArgument("AI SDK file part requires a non-blank 'url'");
        }
        if (ProtocolMediaGuard.isDataUri(url)) {
            ProtocolMediaGuard.ParsedDataUri parsed = ProtocolMediaGuard.parseBase64DataUri(
                    url, part.mediaType(), mediaPolicy, "AI SDK file");
            if (parsed.mimeType().startsWith("image/")) {
                return new ImageContent(parsed.compactBase64(), parsed.mimeType());
            }
            return new DocumentContent(
                    parsed.compactBase64(),
                    parsed.mimeType(),
                    resolveFileName(part.filename(), parsed.mimeType()));
        }
        URI uri = ProtocolMediaGuard.validateRemoteMediaUrl(url, mediaPolicy);
        String mediaType = part.mediaType();
        boolean isImage = "image".equalsIgnoreCase(part.type())
                || (mediaType != null && mediaType.strip().toLowerCase(Locale.ROOT).startsWith("image/"));
        if (!isImage) {
            throw JaException.unsupportedMedia(
                    "Remote non-image file URLs are not supported; supply inline data URI content");
        }
        return mediaType != null && !mediaType.isBlank()
                ? ImageContent.url(uri.toString(), mediaType.strip().toLowerCase(Locale.ROOT))
                : ImageContent.url(uri.toString());
    }

    /** Supplies a safe default document file name when omitted by the client. */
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
