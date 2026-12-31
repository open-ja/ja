/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.provider;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompatibilityProfile;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.ResponseFormat;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolChoice;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.spi.HttpRequestSpec;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Shared request, content, usage, tool-assembly, parser, and error helpers for OpenAI protocols.
 *
 * @author kongweiguang
 */
final class OpenAiProviderSupport {
    private static final String PDF_MIME_TYPE = "application/pdf";

    /** Prevents instantiation of this static support class. */
    private OpenAiProviderSupport() {
    }

    /** Creates the base streaming request body common to Chat Completions and Responses APIs. */
    static JsonObject.Builder newStreamBody(CompletionRequest request) {
        return JsonObject.builder().put("model", request.model().model()).put("stream", true);
    }

    /** Applies shared temperature, token-limit, and prompt-cache fields. */
    static void applyCommonOptions(
            JsonObject.Builder body, CompletionRequest request, String maxTokensField) {
        if (request.temperature() != null) {
            body.put("temperature", request.temperature());
        }
        if (request.maxTokens() != null) {
            body.put(maxTokensField, request.maxTokens().longValue());
        }
        PromptCachePolicy cachePolicy = ProviderRequestSupport.cachePolicy(request);
        if (cachePolicy.isEnabled()) {
            if (cachePolicy.cacheKey() != null) {
                body.put("prompt_cache_key", cachePolicy.cacheKey());
            }
            if (cachePolicy.retention() != null) {
                body.put("prompt_cache_retention", cachePolicy.retention());
            }
        }
    }

    /** Applies compatibility extensions and builds the authenticated SSE POST request. */
    static HttpRequestSpec finishPost(
            CompletionRequest request,
            JsonObject.Builder body,
            CompatibilityProfile compatibility,
            String credential,
            JsonCodec codec) {
        ProviderRequestSupport.applyExtraBody(body, compatibility, codec);
        Map<String, String> headers =
                ProviderRequestSupport.sseHeaders(request, credential, "Authorization", "Bearer ");
        return HttpRequestSpec.post(
                request.model().endpoint(),
                ProviderRequestSupport.assembleHeaders(request, headers),
                codec.toJson(body.build()));
    }

    /** Builds a plain role/content message object. */
    static JsonObject roleMessage(String role, String content) {
        return JsonObject.builder().put("role", role).put("content", content).build();
    }

    /** Builds the shared strict JSON Schema object used by both OpenAI response-format shapes. */
    static JsonObject jsonSchemaObject(ResponseFormat format) {
        return JsonObject.builder()
                .put("type", "json_schema")
                .put("name", format.name())
                .put("strict", format.strict())
                .put("schema", format.schema())
                .build();
    }

    /** Encodes function tool definitions in either nested (Completions) or flat (Responses) form. */
    static JsonArray encodeTools(List<ToolDefinition> tools, boolean nestedFunction) {
        List<JsonValue> encoded = new ArrayList<>(tools.size());
        for (ToolDefinition tool : tools) {
            JsonObject.Builder schema = JsonObject.builder()
                    .put("name", tool.name())
                    .put("description", tool.description())
                    .put("parameters", tool.parameters());
            if (nestedFunction) {
                encoded.add(JsonObject.builder()
                        .put("type", "function")
                        .put("function", schema.build())
                        .build());
            } else {
                encoded.add(schema.put("type", "function").build());
            }
        }
        return new JsonArray(encoded);
    }

    /** Maps neutral tool choice onto Completions or Responses wire format, omitting Auto. */
    static JsonValue encodeToolChoice(ToolChoice toolChoice, boolean nestedFunction) {
        if (toolChoice instanceof ToolChoice.Auto) {
            return null;
        }
        if (toolChoice instanceof ToolChoice.None) {
            return new JsonString("none");
        }
        if (toolChoice instanceof ToolChoice.Required) {
            return new JsonString("required");
        }
        if (toolChoice instanceof ToolChoice.Named named) {
            JsonObject.Builder choice = JsonObject.builder().put("type", "function");
            return (nestedFunction
                    ? choice.put("function", JsonObject.builder().put("name", named.name()).build())
                    : choice.put("name", named.name())).build();
        }
        throw JaException.invalidArgument("Unsupported tool choice: " + toolChoice);
    }

    /** Converts user text, images, and documents to Completions or Responses wire content. */
    static JsonValue encodeUserContent(List<ContentBlock> content, boolean responsesApi) {
        if (content.size() == 1 && content.get(0) instanceof TextContent text) {
            return new JsonString(text.text());
        }
        String textType = responsesApi ? "input_text" : "text";
        List<JsonValue> values = new ArrayList<>(content.size());
        for (ContentBlock block : content) {
            if (block instanceof TextContent text) {
                values.add(JsonObject.builder().put("type", textType).put("text", text.text()).build());
            } else if (block instanceof ImageContent image) {
                String imageUrl = image.isUrl()
                        ? image.url()
                        : "data:" + image.mimeType() + ";base64," + image.base64Data();
                values.add(responsesApi
                        ? JsonObject.builder().put("type", "input_image").put("image_url", imageUrl).build()
                        : JsonObject.builder()
                                .put("type", "image_url")
                                .put("image_url", JsonObject.builder().put("url", imageUrl).build())
                                .build());
            } else if (block instanceof DocumentContent document) {
                values.add(encodeDocument(document, responsesApi, textType));
            } else {
                throw JaException.invalidArgument(responsesApi
                        ? "Unsupported Responses user content block"
                        : "Unsupported user content block: " + block.getClass().getName());
            }
        }
        return new JsonArray(values);
    }

    /** Encodes PDFs as file inputs and text documents as delimited text blocks. */
    private static JsonObject encodeDocument(
            DocumentContent document, boolean responsesApi, String textType) {
        if (!PDF_MIME_TYPE.equals(document.mimeType())) {
            return JsonObject.builder()
                    .put("type", textType)
                    .put("text", ProviderRequestSupport.delimitedDocument(document))
                    .build();
        }
        String fileData = "data:application/pdf;base64," + document.base64Data();
        if (responsesApi) {
            return JsonObject.builder()
                    .put("type", "input_file")
                    .put("filename", document.fileName())
                    .put("file_data", fileData)
                    .build();
        }
        return JsonObject.builder()
                .put("type", "file")
                .put("file", JsonObject.builder()
                        .put("filename", document.fileName())
                        .put("file_data", fileData)
                        .build())
                .build();
    }

    /** Rejects replaying tool calls whose recorded arguments failed strict parsing. */
    static void validateReplayable(ToolCall call) {
        if (call.hasArgumentsError()) {
            throw JaException.invalidArgument(
                    "Cannot replay invalid tool call arguments: " + call.id());
        }
    }

    /** Parses cumulative OpenAI usage including cache and reasoning token detail subsets. */
    static Usage parseUsage(JsonObject usage, boolean responsesApi) {
        long input = ProviderRequestSupport.longValue(
                usage, responsesApi ? "input_tokens" : "prompt_tokens");
        long output = ProviderRequestSupport.longValue(
                usage, responsesApi ? "output_tokens" : "completion_tokens");
        long cacheWrite = ProviderRequestSupport.longValue(usage, "cache_write_tokens");
        long cacheRead = 0L;
        JsonObject inputDetails = ProviderRequestSupport.object(
                usage, responsesApi ? "input_tokens_details" : "prompt_tokens_details");
        if (inputDetails != null) {
            cacheRead = ProviderRequestSupport.longValue(inputDetails, "cached_tokens");
            if (cacheWrite == 0L) {
                cacheWrite = ProviderRequestSupport.longValue(inputDetails, "cache_write_tokens");
            }
        }
        JsonObject outputDetails = ProviderRequestSupport.object(
                usage, responsesApi ? "output_tokens_details" : "completion_tokens_details");
        long reasoning = outputDetails == null
                ? 0L
                : ProviderRequestSupport.longValue(outputDetails, "reasoning_tokens");
        return ProviderRequestSupport.finalizeUsage(
                input, output, cacheRead, cacheWrite, reasoning,
                ProviderRequestSupport.longValue(usage, "total_tokens"));
    }

    /** Extracts a safe provider error payload and classifies context overflow conditions. */
    static JaException classifyError(
            JsonObject container, JsonCodec codec, String diagnosticPrefix, String fallbackMessage) {
        JsonValue error = container.get("error");
        String code = ProviderRequestSupport.optionalString(container, "code");
        String type = ProviderRequestSupport.optionalString(container, "type");
        String message = ProviderRequestSupport.optionalString(container, "message");
        if (error instanceof JsonObject object) {
            code = nestedString(object, "code", code);
            type = nestedString(object, "type", type);
            String nestedMessage = ProviderRequestSupport.optionalString(object, "message");
            message = nestedMessage != null
                    ? nestedMessage
                    : (fallbackMessage == null ? codec.toJson(error) : message);
        } else if (error instanceof JsonString string) {
            message = string.value();
        } else if (error != null && !(error instanceof JsonNull)
                && (fallbackMessage == null || message == null)) {
            message = codec.toJson(error);
        }
        String effectiveMessage = Objects.toString(
                message, fallbackMessage == null ? "" : fallbackMessage);
        return ProviderRequestSupport.classifyOverflowOrProviderError(
                code, type, effectiveMessage, diagnosticPrefix + effectiveMessage);
    }

    /** Returns an optional string field from {@code object}, keeping {@code fallback} when absent. */
    private static String nestedString(JsonObject object, String key, String fallback) {
        String nested = ProviderRequestSupport.optionalString(object, key);
        return nested != null ? nested : fallback;
    }

    /**
     * Merges non-blank tool identity fields without overwriting established values and rejects
     * conflicting non-blank values immediately so tool-result correlation stays intact.
     */
    static void mergeIdentity(
            ToolAssembly assembly,
            AssistantMessageAccumulator accumulator,
            String id,
            String name,
            String idConflictPrefix,
            String nameConflictPrefix,
            String valueSource) {
        if (id != null && !id.isBlank()) {
            assembly.id = mergeIdentityValue(assembly.id, id, idConflictPrefix, valueSource);
            accumulator.updateToolCallIdentity(assembly.contentIndex, id, null);
        }
        if (name != null && !name.isBlank()) {
            assembly.name = mergeIdentityValue(assembly.name, name, nameConflictPrefix, valueSource);
            accumulator.updateToolCallIdentity(assembly.contentIndex, null, name);
        }
    }

    /** Rejects conflicting non-blank tool identity updates while keeping the established value. */
    private static String mergeIdentityValue(
            String current, String incoming, String conflictPrefix, String valueSource) {
        if (current != null && !current.isBlank() && !current.equals(incoming)) {
            throw JaException.protocolError(
                    conflictPrefix + ": already '" + current
                            + "' but " + valueSource + " supplies '" + incoming + "'");
        }
        return incoming;
    }

    /** Finalizes a tool call exactly once after enforcing non-blank id and name invariants. */
    static void finishToolCall(
            ToolAssembly assembly,
            AssistantMessageAccumulator accumulator,
            JsonCodec codec,
            String callLabel,
            String idField) {
        if (assembly.ended) {
            return;
        }
        if (assembly.id == null || assembly.id.isBlank()) {
            throw JaException.protocolError(
                    callLabel + " at content index " + assembly.contentIndex
                            + " finished without a non-blank " + idField);
        }
        if (assembly.name == null || assembly.name.isBlank()) {
            throw JaException.protocolError(
                    callLabel + " '" + assembly.id + "' finished without a non-blank name");
        }
        ToolCall call = ProviderRequestSupport.parseToolCall(
                assembly.id, assembly.name, assembly.raw.toString(), codec);
        accumulator.endToolCall(assembly.contentIndex, call);
        assembly.ended = true;
    }

    /** Shared per-attempt parser state for OpenAI Chat Completions and Responses streams. */
    abstract static class BaseOpenAiParser implements AbstractStreamingProvider.StreamParser {
        final AssistantMessageAccumulator accumulator;
        final JsonCodec codec;
        final List<ToolAssembly> toolOrder = new ArrayList<>();
        Integer activeText;
        Integer activeThinking;
        StopReason stopReason = StopReason.STOP;
        Usage usage = Usage.ZERO;
        String responseId;

        /** Creates shared parser state bound to one logical message accumulator. */
        BaseOpenAiParser(AssistantMessageAccumulator accumulator, JsonCodec codec) {
            this.accumulator = accumulator;
            this.codec = codec;
        }

        /** Updates response id and usage from an object carrying optional {@code id}/{@code usage}. */
        final void readMetadata(JsonObject source, boolean responsesApi) {
            String id = ProviderRequestSupport.string(source, "id");
            if (id != null) {
                responseId = id;
                accumulator.updateResponseId(id);
            }
            JsonObject usageObject = ProviderRequestSupport.object(source, "usage");
            if (usageObject != null) {
                usage = parseUsage(usageObject, responsesApi);
                accumulator.updateUsage(usage);
            }
        }

        /** Invalidates unfinished tool calls when a stream fails so partial JSON cannot execute. */
        @Override
        public final void onError(JaException error) {
            for (ToolAssembly assembly : toolOrder) {
                if (!assembly.ended) {
                    accumulator.invalidateToolCall(
                            assembly.contentIndex,
                            "Incomplete tool arguments after stream failure (raw length="
                                    + assembly.raw.length() + ")");
                    assembly.ended = true;
                }
            }
        }

        /** Closes any open blocks, finalizes pending tool calls, and completes the message. */
        final AssistantMessage completeMessage(String callLabel, String idField) {
            closeText();
            closeThinking();
            for (ToolAssembly assembly : toolOrder) {
                finishToolCall(assembly, accumulator, codec, callLabel, idField);
            }
            return accumulator.complete(
                    ProviderRequestSupport.finalStopReason(stopReason, !toolOrder.isEmpty()),
                    usage,
                    responseId);
        }

        /** Ends the active text block if open. */
        void closeText() {
            if (activeText != null) {
                accumulator.endText(activeText);
                activeText = null;
            }
        }

        /** Ends the active reasoning block if open. */
        void closeThinking() {
            if (activeThinking != null) {
                accumulator.endThinking(activeThinking);
                activeThinking = null;
            }
        }
    }

    /** Mutable raw state for one streamed OpenAI tool call. */
    static final class ToolAssembly {
        final int contentIndex;
        final StringBuilder raw = new StringBuilder();
        String id;
        String name;
        boolean ended;

        /** Creates assembly state after the corresponding start event has been emitted. */
        ToolAssembly(int contentIndex, String id, String name) {
            this.contentIndex = contentIndex;
            this.id = id;
            this.name = name;
        }
    }
}
