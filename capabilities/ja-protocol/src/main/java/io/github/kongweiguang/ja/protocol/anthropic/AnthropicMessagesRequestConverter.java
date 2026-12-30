/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.anthropic;

import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.protocol.ProtocolMediaGuard;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Converts inbound {@link AnthropicMessagesRequest} payloads into Ja {@link RunRequest} instances
 * while enforcing {@link ProtocolMediaPolicy} SSRF and inline attachment size boundaries.
 *
 * <p>Remote media URLs are rejected by default so an untrusted HTTP client cannot trigger
 * server-side fetches against internal networks. Inline base64 images and documents are decoded
 * solely to verify syntax and byte ceilings before entering Ja's domain model.
 *
 * @author kongweiguang
 */
public final class AnthropicMessagesRequestConverter {
    private static final String DEFAULT_PDF_FILENAME = "document.pdf";
    private static final String DEFAULT_TEXT_FILENAME = "document.txt";

    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates a converter with the default Jackson codec and default SSRF-safe media policy. */
    public AnthropicMessagesRequestConverter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates a converter with the supplied codec and fail-closed default media policy.
     *
     * @param codec JSON codec for parsing raw request payloads
     */
    public AnthropicMessagesRequestConverter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates a converter with an explicit codec and media safety policy.
     *
     * @param codec JSON codec for parsing raw request payloads
     * @param mediaPolicy policy governing remote media URLs and inline byte limits
     */
    public AnthropicMessagesRequestConverter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /**
     * Parses a raw Anthropic Messages JSON string into an immutable {@link AnthropicMessagesRequest}.
     *
     * @param rawJson raw Anthropic request JSON
     * @return parsed and validated inbound request
     */
    public AnthropicMessagesRequest parse(String rawJson) {
        return AnthropicMessagesRequest.parse(rawJson, codec);
    }

    /**
     * Parses a raw Anthropic Messages JSON string and converts it into a Ja {@link RunRequest}.
     *
     * @param rawJson raw Anthropic request JSON
     * @return converted plain-text run request ready for {@code AgentSession.start}
     */
    public RunRequest<String> toRunRequest(String rawJson) {
        return toRunRequest(parse(rawJson));
    }

    /**
     * Converts a parsed {@link AnthropicMessagesRequest} into a Ja {@link RunRequest}.
     *
     * @param request validated inbound Anthropic request
     * @return converted run request carrying user content blocks and mapped {@link RunOptions}
     */
    public RunRequest<String> toRunRequest(AnthropicMessagesRequest request) {
        Objects.requireNonNull(request, "request");
        AnthropicMessagesRequest.MessageItem latestUser = findLatestUserMessage(request.messages());
        List<ContentBlock> blocks = convertUserParts(latestUser.content());
        if (blocks.isEmpty()) {
            throw JaException.invalidArgument(
                    "Anthropic user message produced no convertible content blocks");
        }

        RunOptions.Builder options = RunOptions.builder();
        if (request.temperature() != null) {
            options.temperature(request.temperature());
        }
        if (request.maxTokens() != null) {
            options.maxTokens(request.maxTokens());
        }
        ThinkingLevel thinkingLevel = mapThinkingLevel(request.thinking());
        if (thinkingLevel != null) {
            options.thinkingLevel(thinkingLevel);
        }

        Map<String, String> metadata = buildMetadata(request);
        if (!metadata.isEmpty()) {
            options.metadata(metadata);
        }

        return RunRequest.<String>builder()
                .message(new UserMessage(blocks))
                .options(options.build())
                .build();
    }

    /**
     * Finds the last {@code user} message that triggers the next agent turn, rejecting stateless
     * requests ending with a pure {@code tool_result} continuation so callers never silently
     * discard tool outputs or re-run an earlier prompt.
     */
    private static AnthropicMessagesRequest.MessageItem findLatestUserMessage(
            List<AnthropicMessagesRequest.MessageItem> messages) {
        AnthropicMessagesRequest.MessageItem tail = messages.get(messages.size() - 1);
        if ("user".equals(tail.role()) && isPureToolResultContinuation(tail.content())) {
            throw JaException.invalidArgument(
                    "Stateless Anthropic request ending with a tool_result continuation cannot "
                            + "be converted to a new user prompt; submit tool outputs to the "
                            + "suspended run or include a follow-up user message");
        }
        for (int index = messages.size() - 1; index >= 0; index--) {
            AnthropicMessagesRequest.MessageItem item = messages.get(index);
            if ("user".equals(item.role())) {
                return item;
            }
        }
        throw JaException.invalidArgument("Anthropic request requires at least one user message");
    }

    /** Returns {@code true} when a user message carries only {@code tool_result} blocks. */
    private static boolean isPureToolResultContinuation(
            List<AnthropicMessagesRequest.ContentPart> parts) {
        boolean hasToolResult = false;
        for (AnthropicMessagesRequest.ContentPart part : parts) {
            if (part instanceof AnthropicMessagesRequest.ToolResultPart) {
                hasToolResult = true;
            } else if (part instanceof AnthropicMessagesRequest.TextPart
                    || part instanceof AnthropicMessagesRequest.ImagePart
                    || part instanceof AnthropicMessagesRequest.DocumentPart) {
                return false;
            }
        }
        return hasToolResult;
    }

    /** Converts Anthropic user content parts into Ja domain {@link ContentBlock}s. */
    private List<ContentBlock> convertUserParts(List<AnthropicMessagesRequest.ContentPart> parts) {
        List<ContentBlock> blocks = new ArrayList<>(parts.size());
        for (AnthropicMessagesRequest.ContentPart part : parts) {
            if (part instanceof AnthropicMessagesRequest.TextPart text) {
                blocks.add(TextContent.of(text.text()));
            } else if (part instanceof AnthropicMessagesRequest.ImagePart image) {
                blocks.add(convertImagePart(image));
            } else if (part instanceof AnthropicMessagesRequest.DocumentPart document) {
                blocks.add(convertDocumentPart(document));
            } else if (part instanceof AnthropicMessagesRequest.ToolResultPart result) {
                String prefix = result.isError() ? "[tool_error:" : "[tool_result:";
                blocks.add(TextContent.of(prefix + result.toolUseId() + "] " + result.content()));
            } else if (part instanceof AnthropicMessagesRequest.ThinkingPart thinking) {
                if (!thinking.thinking().isBlank()) {
                    blocks.add(TextContent.of(thinking.thinking()));
                }
            } else if (part instanceof AnthropicMessagesRequest.ToolUsePart toolUse) {
                blocks.add(TextContent.of(
                        "[tool_use:" + toolUse.name() + "] " + codec.toJson(toolUse.input())));
            }
        }
        return blocks;
    }

    /** Validates and converts an Anthropic image block under {@link ProtocolMediaPolicy}. */
    private ContentBlock convertImagePart(AnthropicMessagesRequest.ImagePart image) {
        if ("base64".equals(image.sourceType())) {
            String mimeType = normalizeMimeType(image.mediaType());
            if (!mimeType.startsWith("image/")) {
                throw JaException.unsupportedMedia(
                        "Unsupported Anthropic image MIME type: " + mimeType);
            }
            String compact = ProtocolMediaGuard.validateInlineBase64(
                    image.data(), mediaPolicy.maxInlineBytes(), "Anthropic image");
            return new ImageContent(compact, mimeType);
        }
        if ("url".equals(image.sourceType())) {
            URI uri = ProtocolMediaGuard.validateRemoteMediaUrl(image.url(), mediaPolicy);
            return TextContent.of("[image_url] " + SensitiveDataSanitizer.sanitize(uri.toString()));
        }
        throw JaException.unsupportedMedia("Unsupported image source type: " + image.sourceType());
    }

    /** Validates and converts an Anthropic document block under {@link ProtocolMediaPolicy}. */
    private ContentBlock convertDocumentPart(AnthropicMessagesRequest.DocumentPart document) {
        String fileName = sanitizeFileName(document.title(), document.mediaType());
        if ("base64".equals(document.sourceType())) {
            String mimeType = normalizeMimeType(document.mediaType());
            String compact = ProtocolMediaGuard.validateInlineBase64(
                    document.data(), mediaPolicy.maxInlineBytes(), "Anthropic document");
            return new DocumentContent(compact, mimeType, fileName);
        }
        if ("text".equals(document.sourceType())) {
            String mimeType = normalizeMimeType(document.mediaType());
            if (document.data() == null) {
                throw JaException.invalidAttachment("Anthropic text document data is null");
            }
            // Fail fast before allocating UTF-8 bytes; every char encodes to >= 1 UTF-8 byte.
            if (document.data().length() > mediaPolicy.maxInlineBytes()) {
                throw JaException.attachmentTooLarge(
                        "Anthropic text document exceeds maxInlineBytes limit of "
                                + mediaPolicy.maxInlineBytes());
            }
            byte[] utf8 = document.data().getBytes(StandardCharsets.UTF_8);
            if (utf8.length > mediaPolicy.maxInlineBytes()) {
                throw JaException.attachmentTooLarge(
                        "Anthropic text document exceeds maxInlineBytes limit of "
                                + mediaPolicy.maxInlineBytes());
            }
            String base64 = Base64.getEncoder().encodeToString(utf8);
            return new DocumentContent(base64, mimeType, fileName);
        }
        if ("url".equals(document.sourceType())) {
            URI uri = ProtocolMediaGuard.validateRemoteMediaUrl(document.url(), mediaPolicy);
            return TextContent.of(
                    "[document_url] " + SensitiveDataSanitizer.sanitize(uri.toString()));
        }
        throw JaException.unsupportedMedia(
                "Unsupported document source type: " + document.sourceType());
    }

    /** Maps Anthropic's thinking budget configuration onto Ja's normalized {@link ThinkingLevel}. */
    private static ThinkingLevel mapThinkingLevel(AnthropicMessagesRequest.ThinkingConfig thinking) {
        if (thinking == null) {
            return null;
        }
        String mode = thinking.type().strip().toLowerCase(Locale.ROOT);
        if ("disabled".equals(mode)) {
            return ThinkingLevel.OFF;
        }
        if (!"enabled".equals(mode)) {
            return null;
        }
        Integer budget = thinking.budgetTokens();
        if (budget == null || budget <= 0) {
            return ThinkingLevel.MEDIUM;
        }
        if (budget <= 1_024) {
            return ThinkingLevel.MINIMAL;
        }
        if (budget <= 2_048) {
            return ThinkingLevel.LOW;
        }
        if (budget <= 4_096) {
            return ThinkingLevel.MEDIUM;
        }
        return ThinkingLevel.HIGH;
    }

    /** Collects non-empty protocol attributes into immutable {@link RunOptions#metadata()}. */
    private static Map<String, String> buildMetadata(AnthropicMessagesRequest request) {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put("protocol", AnthropicMessagesProtocolAdapter.PROTOCOL_ID);
        if (request.model() != null && !request.model().isBlank()) {
            metadata.put("requested_model", request.model());
        }
        if (request.system() != null && !request.system().isBlank()) {
            metadata.put("system_prompt", request.system());
        }
        if (request.topP() != null) {
            metadata.put("top_p", request.topP().toString());
        }
        if (!request.stopSequences().isEmpty()) {
            metadata.put("stop_sequences", String.join(",", request.stopSequences()));
        }
        if (request.userId() != null && !request.userId().isBlank()) {
            metadata.put("user_id", request.userId());
        }
        return metadata;
    }

    /** Normalizes MIME types to lowercase trimmed form. */
    private static String normalizeMimeType(String mimeType) {
        if (mimeType == null || mimeType.isBlank()) {
            throw JaException.invalidAttachment("Anthropic media_type cannot be blank");
        }
        return mimeType.strip().toLowerCase(Locale.ROOT);
    }

    /** Sanitizes optional document titles to a safe file name acceptable to {@link DocumentContent}. */
    private static String sanitizeFileName(String title, String mediaType) {
        String fallback = "application/pdf".equalsIgnoreCase(mediaType)
                ? DEFAULT_PDF_FILENAME
                : DEFAULT_TEXT_FILENAME;
        if (title == null || title.isBlank()) {
            return fallback;
        }
        StringBuilder cleaned = new StringBuilder(title.length());
        for (int index = 0; index < title.length(); index++) {
            char ch = title.charAt(index);
            if (ch == '/' || ch == '\\' || Character.isISOControl(ch)) {
                cleaned.append('_');
            } else {
                cleaned.append(ch);
            }
        }
        String candidate = cleaned.toString().strip();
        if (candidate.isBlank() || ".".equals(candidate) || "..".equals(candidate)) {
            return fallback;
        }
        return candidate;
    }
}
