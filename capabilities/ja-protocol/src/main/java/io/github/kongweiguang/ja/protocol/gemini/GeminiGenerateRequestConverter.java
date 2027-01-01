/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.gemini;

import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.ai.error.JaException;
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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Converts inbound {@link GeminiGenerateRequest} payloads into Ja {@link RunRequest} instances
 * while enforcing {@link ProtocolMediaPolicy} SSRF and inline attachment size constraints.
 *
 * <p>Inline {@code inlineData} images and supported documents are verified for valid base64 syntax
 * and decoded byte length before constructing Ja domain attachments. External {@code fileData}
 * URIs are rejected by default unless explicitly permitted by {@link ProtocolMediaPolicy}.
 *
 * @author kongweiguang
 */
public final class GeminiGenerateRequestConverter {
    private static final Set<String> SUPPORTED_DOCUMENT_MIME_TYPES = Set.of(
            "application/pdf",
            "text/plain",
            "text/markdown",
            "text/csv",
            "application/json");

    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates a converter with the default Jackson codec and fail-closed media policy. */
    public GeminiGenerateRequestConverter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates a converter with the supplied codec and fail-closed default media policy.
     *
     * @param codec JSON codec for parsing raw payloads
     */
    public GeminiGenerateRequestConverter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates a converter with an explicit codec and media safety policy.
     *
     * @param codec JSON codec for parsing raw payloads
     * @param mediaPolicy policy governing remote URIs and inline byte limits
     */
    public GeminiGenerateRequestConverter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /**
     * Parses a raw Gemini JSON payload into an immutable {@link GeminiGenerateRequest}.
     *
     * @param rawJson raw Gemini GenerateContent request JSON
     * @return parsed and validated inbound request
     */
    public GeminiGenerateRequest parse(String rawJson) {
        return GeminiGenerateRequest.parse(rawJson, codec);
    }

    /**
     * Parses a raw Gemini JSON payload and converts it into a Ja {@link RunRequest}.
     *
     * @param rawJson raw Gemini GenerateContent request JSON
     * @return converted plain-text run request
     */
    public RunRequest<String> toRunRequest(String rawJson) {
        return toRunRequest(parse(rawJson));
    }

    /**
     * Converts a parsed {@link GeminiGenerateRequest} into a Ja {@link RunRequest}.
     *
     * @param request validated inbound Gemini request
     * @return converted run request carrying user content blocks and mapped {@link RunOptions}
     */
    public RunRequest<String> toRunRequest(GeminiGenerateRequest request) {
        Objects.requireNonNull(request, "request");
        GeminiGenerateRequest.ContentItem latestUser = findLatestUserContent(request.contents());
        List<ContentBlock> blocks = convertParts(latestUser.parts());
        if (blocks.isEmpty()) {
            throw JaException.invalidArgument(
                    "Gemini user content produced no convertible content blocks");
        }

        RunOptions.Builder options = RunOptions.builder();
        GeminiGenerateRequest.GenerationConfig config = request.generationConfig();
        if (config != null) {
            if (config.temperature() != null) {
                options.temperature(config.temperature());
            }
            if (config.maxOutputTokens() != null) {
                options.maxTokens(config.maxOutputTokens());
            }
            ThinkingLevel thinkingLevel = mapThinkingLevel(config.thinkingConfig());
            if (thinkingLevel != null) {
                options.thinkingLevel(thinkingLevel);
            }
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
     * Finds the last {@code user} content entry initiating the active turn, rejecting stateless
     * requests ending with a pure {@code functionResponse} continuation so callers never silently
     * discard tool outputs or re-run an earlier prompt.
     */
    private static GeminiGenerateRequest.ContentItem findLatestUserContent(
            List<GeminiGenerateRequest.ContentItem> contents) {
        GeminiGenerateRequest.ContentItem tail = contents.get(contents.size() - 1);
        if ("user".equals(tail.role()) && isPureFunctionResponseContinuation(tail.parts())) {
            throw JaException.invalidArgument(
                    "Stateless Gemini request ending with a functionResponse continuation cannot "
                            + "be converted to a new user prompt; submit tool outputs to the "
                            + "suspended run or include a follow-up user content part");
        }
        for (int index = contents.size() - 1; index >= 0; index--) {
            GeminiGenerateRequest.ContentItem item = contents.get(index);
            if ("user".equals(item.role())) {
                return item;
            }
        }
        throw JaException.invalidArgument("Gemini request requires at least one user content entry");
    }

    /** Returns {@code true} when a user content entry carries only {@code functionResponse} parts. */
    private static boolean isPureFunctionResponseContinuation(
            List<GeminiGenerateRequest.Part> parts) {
        boolean hasFunctionResponse = false;
        for (GeminiGenerateRequest.Part part : parts) {
            if (part instanceof GeminiGenerateRequest.FunctionResponsePart) {
                hasFunctionResponse = true;
            } else if (part instanceof GeminiGenerateRequest.TextPart
                    || part instanceof GeminiGenerateRequest.InlineDataPart
                    || part instanceof GeminiGenerateRequest.FileDataPart) {
                return false;
            }
        }
        return hasFunctionResponse;
    }

    /** Converts Gemini parts into Ja domain {@link ContentBlock}s. */
    private List<ContentBlock> convertParts(List<GeminiGenerateRequest.Part> parts) {
        List<ContentBlock> blocks = new ArrayList<>(parts.size());
        for (GeminiGenerateRequest.Part part : parts) {
            if (part instanceof GeminiGenerateRequest.TextPart textPart) {
                blocks.add(TextContent.of(textPart.text()));
            } else if (part instanceof GeminiGenerateRequest.InlineDataPart inlineData) {
                blocks.add(convertInlineData(inlineData));
            } else if (part instanceof GeminiGenerateRequest.FileDataPart fileData) {
                blocks.add(convertFileData(fileData));
            } else if (part instanceof GeminiGenerateRequest.FunctionResponsePart responsePart) {
                String label = responsePart.id() != null && !responsePart.id().isBlank()
                        ? responsePart.name() + ":" + responsePart.id()
                        : responsePart.name();
                blocks.add(TextContent.of(
                        "[function_response:" + label + "] "
                                + codec.toJson(responsePart.response())));
            } else if (part instanceof GeminiGenerateRequest.FunctionCallPart callPart) {
                blocks.add(TextContent.of(
                        "[function_call:" + callPart.name() + "] "
                                + codec.toJson(callPart.args())));
            }
        }
        return blocks;
    }

    /** Validates base64 inline data against {@link ProtocolMediaGuard} and maps image or document blocks. */
    private ContentBlock convertInlineData(GeminiGenerateRequest.InlineDataPart inlineData) {
        String mimeType = inlineData.mimeType().strip().toLowerCase(Locale.ROOT);
        if (mimeType.isBlank()) {
            throw JaException.invalidAttachment("Gemini inlineData mimeType cannot be blank");
        }
        String compact = ProtocolMediaGuard.validateInlineBase64(
                inlineData.data(), mediaPolicy.maxInlineBytes(), "Gemini inlineData");
        if (mimeType.startsWith("image/")) {
            return new ImageContent(compact, mimeType);
        }
        if (SUPPORTED_DOCUMENT_MIME_TYPES.contains(mimeType)) {
            return new DocumentContent(compact, mimeType, defaultFileName(mimeType));
        }
        throw JaException.unsupportedMedia("Unsupported Gemini inlineData MIME type: " + mimeType);
    }

    /** Enforces SSRF protection on remote {@code fileData} URIs using {@link ProtocolMediaGuard}. */
    private ContentBlock convertFileData(GeminiGenerateRequest.FileDataPart fileData) {
        URI uri = ProtocolMediaGuard.validateRemoteMediaUrl(fileData.fileUri(), mediaPolicy);
        String mimeType = fileData.mimeType() == null ? "" : fileData.mimeType().strip().toLowerCase(Locale.ROOT);
        if (mimeType.startsWith("image/")) {
            return ImageContent.url(uri.toString(), mimeType);
        }
        throw JaException.unsupportedMedia(
                "Remote non-image fileData URIs are not supported; supply inline base64 data");
    }

    /** Maps Gemini {@code thinkingBudget} onto Ja's normalized {@link ThinkingLevel}. */
    private static ThinkingLevel mapThinkingLevel(GeminiGenerateRequest.ThinkingConfig config) {
        if (config == null || config.thinkingBudget() == null) {
            return null;
        }
        int budget = config.thinkingBudget();
        if (budget == -1) {
            return ThinkingLevel.MEDIUM;
        }
        if (budget == 0) {
            return ThinkingLevel.OFF;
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

    /** Collects non-empty Gemini protocol metadata for downstream runtime inspection. */
    private static Map<String, String> buildMetadata(GeminiGenerateRequest request) {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put("protocol", GeminiProtocolAdapter.PROTOCOL_ID);
        if (request.systemInstruction() != null && !request.systemInstruction().isBlank()) {
            metadata.put("system_prompt", request.systemInstruction());
        }
        GeminiGenerateRequest.GenerationConfig config = request.generationConfig();
        if (config != null) {
            if (config.topP() != null) {
                metadata.put("top_p", config.topP().toString());
            }
            if (!config.stopSequences().isEmpty()) {
                metadata.put("stop_sequences", String.join(",", config.stopSequences()));
            }
            if (config.responseMimeType() != null && !config.responseMimeType().isBlank()) {
                metadata.put("response_mime_type", config.responseMimeType());
            }
        }
        return metadata;
    }

    /** Selects a safe default filename matching the inline document MIME type. */
    private static String defaultFileName(String mimeType) {
        return switch (mimeType) {
            case "application/pdf" -> "document.pdf";
            case "text/markdown" -> "document.md";
            case "text/csv" -> "document.csv";
            case "application/json" -> "document.json";
            default -> "document.txt";
        };
    }
}
