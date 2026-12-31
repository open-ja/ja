/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.provider;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompatibilityProfile;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.HttpRequestSpec;
import io.github.kongweiguang.ja.ai.spi.HttpTransport;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.spi.SseEvent;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import okhttp3.OkHttpClient;

/**
 * OpenAI chat-completions SSE adapter with parallel tool-fragment and reasoning support.
 *
 * @author kongweiguang
 */
public final class OpenAiCompletionsProvider extends AbstractStreamingProvider {
    /** Creates a provider with the default Jackson codec. */
    public OpenAiCompletionsProvider(
            HttpTransport transport, CredentialResolver credentials, RetryPolicy retryPolicy) {
        super(transport, credentials, retryPolicy);
    }

    /** Creates a provider with explicit codec and strategy ports. */
    public OpenAiCompletionsProvider(
            HttpTransport transport,
            JsonCodec codec,
            CredentialResolver credentials,
            RetryPolicy retryPolicy) {
        super(transport, codec, credentials, retryPolicy);
    }

    /** Creates a provider around a caller-owned OkHttp client. */
    public OpenAiCompletionsProvider(
            OkHttpClient client, CredentialResolver credentials, RetryPolicy retryPolicy) {
        this(new OkHttpTransport(client), credentials, retryPolicy);
    }

    /** Returns the open protocol route identifier. */
    @Override
    public String api() {
        return ModelApi.OPENAI_COMPLETIONS;
    }

    /** Returns the protocol ceiling intersected with the route's declared model capabilities. */
    @Override
    public ModelCapabilities capabilities(ModelRef model) {
        return ProviderRequestSupport.effectiveCapabilities(model);
    }

    /** Rejects unsupported structured-output and attachment requests before any HTTP attempt. */
    @Override
    protected void validateRequest(CompletionRequest request) {
        ProviderRequestSupport.validateRequestConstraints(
                request, capabilities(request.model()), api());
    }

    /**
     * Builds a chat/completions request, keeping the stable prefix ahead of dynamic context and
     * applying compatibility extensions last.
     */
    @Override
    protected HttpRequestSpec buildRequest(CompletionRequest request, String credential) {
        CompatibilityProfile compatibility = request.model().compatibility();
        JsonMaps.Builder body = OpenAiProviderSupport.newStreamBody(request);

        // Trailing system/developer placement keeps both systemPrompt and prior history byte-stable
        // across turns so prefix caches are not invalidated by volatile per-turn context.
        String systemRole = compatibility.useDeveloperRole() ? "developer" : "system";
        List<Object> messages = new ArrayList<>();
        if (request.systemPrompt() != null) {
            messages.add(OpenAiProviderSupport.roleMessage(systemRole, request.systemPrompt()));
        }
        for (Message message : request.messages()) {
            messages.add(toMessage(message, compatibility));
        }
        String dynamicContext = request.dynamicContextPrompt();
        if (dynamicContext != null && !dynamicContext.isBlank()) {
            messages.add(OpenAiProviderSupport.roleMessage(systemRole, dynamicContext));
        }
        body.put("messages", messages);

        if (!request.tools().isEmpty()) {
            body.put("tools", OpenAiProviderSupport.encodeTools(request.tools(), true));
        }
        if (request.responseFormat() != null) {
            body.put("response_format", JsonMaps.builder()
                    .put("type", "json_schema")
                    .put("json_schema", OpenAiProviderSupport.jsonSchemaObject(request.responseFormat()))
                    .build());
        }
        Object toolChoice = OpenAiProviderSupport.encodeToolChoice(request.toolChoice(), true);
        if (toolChoice != null) {
            body.put("tool_choice", toolChoice);
        }
        if (compatibility.supportsStreamUsage()) {
            body.put("stream_options", JsonMaps.builder().put("include_usage", true).build());
        }
        if (compatibility.supportsReasoningEffort()
                && request.thinkingLevel() != ThinkingLevel.OFF) {
            body.put("reasoning_effort", request.thinkingLevel().name().toLowerCase(Locale.ROOT));
        }
        OpenAiProviderSupport.applyCommonOptions(body, request, "max_tokens");
        return OpenAiProviderSupport.finishPost(request, body, compatibility, credential, codec());
    }

    /** Creates fresh per-attempt SSE assembly state. */
    @Override
    protected StreamParser createParser(
            CompletionRequest request, AssistantMessageAccumulator accumulator) {
        return new CompletionsParser(request, accumulator);
    }

    /** Converts one domain message to its OpenAI chat representation. */
    private Map<String, Object> toMessage(Message message, CompatibilityProfile compatibility) {
        if (message instanceof SystemMessage system) {
            return OpenAiProviderSupport.roleMessage(
                    compatibility.useDeveloperRole() ? "developer" : "system",
                    ProviderRequestSupport.renderSystem(system));
        }
        if (message instanceof UserMessage user) {
            return JsonMaps.builder()
                    .put("role", "user")
                    .put("content", OpenAiProviderSupport.encodeUserContent(user.content(), false))
                    .build();
        }
        if (message instanceof AssistantMessage assistant) {
            JsonMaps.Builder converted = JsonMaps.builder().put("role", "assistant");
            String text = ProviderRequestSupport.text(assistant.content());
            if (text.isEmpty()) {
                converted.put("content", null);
            } else {
                converted.put("content", text);
            }
            if (!assistant.thinking().isEmpty()
                    && compatibility.reasoningContentField() != null) {
                converted.put(compatibility.reasoningContentField(), assistant.thinking());
            }
            if (assistant.hasToolCalls()) {
                List<Object> calls = new ArrayList<>();
                for (ToolCall call : assistant.toolCalls()) {
                    OpenAiProviderSupport.validateReplayable(call);
                    calls.add(JsonMaps.builder()
                            .put("id", call.id())
                            .put("type", "function")
                            .put("function", JsonMaps.builder()
                                    .put("name", call.name())
                                    .put("arguments", codec().toJson(call.arguments()))
                                    .build())
                            .build());
                }
                converted.put("tool_calls", calls);
            }
            return converted.build();
        }
        if (message instanceof ToolResultMessage result) {
            ProviderRequestSupport.rejectToolResultAttachments(result.content(), "OpenAI");
            return JsonMaps.builder()
                    .put("role", "tool")
                    .put("tool_call_id", result.toolCallId())
                    .put("name", result.toolName())
                    .put("content", ProviderRequestSupport.text(result.content()))
                    .build();
        }
        throw JaException.internalError("Unsupported message type: " + message.getClass().getName(), null);
    }

    /** Mutable protocol assembly for one attempt; no state is shared across HTTP responses. */
    private final class CompletionsParser extends OpenAiProviderSupport.BaseOpenAiParser {
        private final CompletionRequest request;
        private final Map<Integer, OpenAiProviderSupport.ToolAssembly> toolsByProviderIndex =
                new LinkedHashMap<>();
        private boolean doneMarker;

        /** Creates parser state linked to the logical request's shared accumulator. */
        private CompletionsParser(CompletionRequest request, AssistantMessageAccumulator accumulator) {
            super(accumulator, codec());
            this.request = request;
        }

        /** Decodes one chunk and routes each delta to its independent block assembler. */
        @Override
        public void onEvent(SseEvent event) {
            if (doneMarker) {
                return;
            }
            if (event.isDoneMarker()) {
                doneMarker = true;
                return;
            }
            if (event.data().isBlank()) {
                return;
            }
            Map<String, Object> root = codec().parseObject(event.data());
            raiseProviderError(root);
            readMetadata(root, false);
            List<Object> choices = ProviderRequestSupport.array(root, "choices");
            if (choices == null || choices.isEmpty()) {
                return;
            }
            Map<String, Object> choice = ProviderRequestSupport.objectAt(choices, 0);
            Map<String, Object> delta = ProviderRequestSupport.object(choice, "delta");
            if (delta != null) {
                String reasoningField = request.model().compatibility().reasoningContentField();
                if (reasoningField != null) {
                    String reasoning = ProviderRequestSupport.string(delta, reasoningField);
                    if (reasoning != null && !reasoning.isEmpty()) {
                        appendThinking(reasoning);
                    }
                }
                String text = ProviderRequestSupport.string(delta, "content");
                if (text != null && !text.isEmpty()) {
                    appendText(text);
                }
                List<Object> toolCalls = ProviderRequestSupport.array(delta, "tool_calls");
                if (toolCalls != null) {
                    appendToolCalls(toolCalls);
                }
            }
            String finishReason = ProviderRequestSupport.string(choice, "finish_reason");
            if (finishReason != null && !finishReason.isEmpty()) {
                stopReason = mapFinishReason(finishReason);
            }
        }

        /** Requires [DONE], closes open blocks, and parses complete tool argument texts. */
        @Override
        public AssistantMessage complete() {
            if (!doneMarker) {
                throw JaException.providerError(
                        "OpenAI completions stream ended before [DONE]", true, null, null);
            }
            return completeMessage("OpenAI tool call", "id");
        }

        /** Appends visible text, closing reasoning when the provider switches modalities. */
        private void appendText(String text) {
            closeThinking();
            if (activeText == null) {
                activeText = accumulator.beginText();
            }
            accumulator.appendText(activeText, text);
        }

        /** Appends reasoning, closing text when reasoning resumes. */
        private void appendThinking(String thinking) {
            closeText();
            if (activeThinking == null) {
                activeThinking = accumulator.beginThinking();
            }
            accumulator.appendThinking(activeThinking, thinking);
        }

        /** Routes interleaved tool fragments by provider index rather than arrival order alone. */
        private void appendToolCalls(List<Object> calls) {
            closeText();
            closeThinking();
            for (int index = 0; index < calls.size(); index++) {
                Map<String, Object> call = ProviderRequestSupport.objectAt(calls, index);
                int providerIndex = providerIndex(call);
                Map<String, Object> function = ProviderRequestSupport.object(call, "function");
                OpenAiProviderSupport.ToolAssembly assembly = toolsByProviderIndex.get(providerIndex);
                if (assembly == null) {
                    String id = function == null ? "" : Objects.toString(
                            ProviderRequestSupport.string(call, "id"), "");
                    String name = function == null
                            ? ""
                            : Objects.toString(ProviderRequestSupport.string(function, "name"), "");
                    assembly = new OpenAiProviderSupport.ToolAssembly(
                            accumulator.beginToolCall(id, name), id, name);
                    toolsByProviderIndex.put(providerIndex, assembly);
                    toolOrder.add(assembly);
                }
                // P1-05: Ignore blank identity placeholders and reject conflicting identities so
                // empty gateway placeholders cannot erase an established id or name.
                String id = ProviderRequestSupport.string(call, "id");
                String name = function == null ? null : ProviderRequestSupport.string(function, "name");
                OpenAiProviderSupport.mergeIdentity(
                        assembly,
                        accumulator,
                        id,
                        name,
                        "Conflicting OpenAI tool call id for index " + providerIndex,
                        "Conflicting OpenAI tool call name for index " + providerIndex,
                        "delta");
                if (function != null) {
                    String fragment = ProviderRequestSupport.string(function, "arguments");
                    if (fragment != null && !fragment.isEmpty()) {
                        assembly.raw.append(fragment);
                        accumulator.appendToolCall(assembly.contentIndex, fragment);
                    }
                }
            }
        }

        /** Parses a non-negative provider tool index and reports overflow as a protocol failure. */
        private static int providerIndex(Map<String, Object> call) {
            try {
                int index = Math.toIntExact(ProviderRequestSupport.longValue(call, "index"));
                if (index < 0) {
                    throw JaException.protocolError("OpenAI tool index cannot be negative");
                }
                return index;
            } catch (ArithmeticException error) {
                throw JaException.protocolError("OpenAI tool index is out of range", error);
            }
        }

        /** Maps known finish reasons and rejects silent unknown-state fallback. */
        private static StopReason mapFinishReason(String reason) {
            return switch (reason) {
                case "stop", "stop_sequence" -> StopReason.STOP;
                case "length", "max_tokens" -> StopReason.LENGTH;
                case "tool_calls", "function_call" -> StopReason.TOOL_USE;
                case "content_filter", "refusal" -> throw JaException.providerError(
                        "Model output was filtered: " + reason, false, null, null);
                default -> throw JaException.protocolError("Unknown OpenAI finish_reason: " + reason);
            };
        }

        /** Raises an error payload even when a gateway returned HTTP 200. */
        private void raiseProviderError(Map<String, Object> root) {
            if (root.get("error") == null) {
                return;
            }
            throw OpenAiProviderSupport.classifyError(root, codec(), "OpenAI stream error: ", null);
        }
    }
}
