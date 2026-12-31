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
import okhttp3.OkHttpClient;

/**
 * OpenAI Responses SSE adapter with item-correlated reasoning, text, and function arguments.
 *
 * @author kongweiguang
 */
public final class OpenAiResponsesProvider extends AbstractStreamingProvider {
    /** Creates a provider with the default Jackson codec. */
    public OpenAiResponsesProvider(
            HttpTransport transport, CredentialResolver credentials, RetryPolicy retryPolicy) {
        super(transport, credentials, retryPolicy);
    }

    /** Creates a provider with explicit codec and strategy ports. */
    public OpenAiResponsesProvider(
            HttpTransport transport,
            JsonCodec codec,
            CredentialResolver credentials,
            RetryPolicy retryPolicy) {
        super(transport, codec, credentials, retryPolicy);
    }

    /** Creates a provider around a caller-owned OkHttp client. */
    public OpenAiResponsesProvider(
            OkHttpClient client, CredentialResolver credentials, RetryPolicy retryPolicy) {
        this(new OkHttpTransport(client), credentials, retryPolicy);
    }

    /** Returns the responses protocol route identifier. */
    @Override
    public String api() {
        return ModelApi.OPENAI_RESPONSES;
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
     * Builds a Responses API request using input items and function tool schemas while keeping
     * instructions byte-stable ahead of volatile dynamic context.
     */
    @Override
    protected HttpRequestSpec buildRequest(CompletionRequest request, String credential) {
        CompatibilityProfile compatibility = request.model().compatibility();
        JsonMaps.Builder body = OpenAiProviderSupport.newStreamBody(request);
        if (request.systemPrompt() != null) {
            body.put("instructions", request.systemPrompt());
        }
        List<Object> input = new ArrayList<>();
        for (Message message : request.messages()) {
            input.addAll(toInputItems(message));
        }
        // Emit dynamicContextPrompt as a trailing developer item so instructions, tools, and prior
        // input items remain prefix-stable across turns.
        String dynamicContext = request.dynamicContextPrompt();
        if (dynamicContext != null && !dynamicContext.isBlank()) {
            input.add(OpenAiProviderSupport.roleMessage("developer", dynamicContext));
        }
        body.put("input", input);
        if (!request.tools().isEmpty()) {
            body.put("tools", OpenAiProviderSupport.encodeTools(request.tools(), false));
        }
        if (request.responseFormat() != null) {
            body.put("text", JsonMaps.builder()
                    .put("format", OpenAiProviderSupport.jsonSchemaObject(request.responseFormat()))
                    .build());
        }
        Object toolChoice = OpenAiProviderSupport.encodeToolChoice(request.toolChoice(), false);
        if (toolChoice != null) {
            body.put("tool_choice", toolChoice);
        }
        if (compatibility.supportsReasoningEffort()
                && request.thinkingLevel() != ThinkingLevel.OFF) {
            body.put("reasoning", JsonMaps.builder()
                    .put("effort", request.thinkingLevel().name().toLowerCase(Locale.ROOT))
                    .put("summary", "auto")
                    .build());
        }
        OpenAiProviderSupport.applyCommonOptions(body, request, "max_output_tokens");
        return OpenAiProviderSupport.finishPost(request, body, compatibility, credential, codec());
    }

    /** Creates fresh item-correlated parser state for each HTTP attempt. */
    @Override
    protected StreamParser createParser(
            CompletionRequest request, AssistantMessageAccumulator accumulator) {
        return new ResponsesParser(accumulator);
    }

    /** Converts domain history to Responses input messages and function call items. */
    private List<Object> toInputItems(Message message) {
        List<Object> items = new ArrayList<>();
        if (message instanceof SystemMessage system) {
            items.add(OpenAiProviderSupport.roleMessage(
                    "system", ProviderRequestSupport.renderSystem(system)));
        } else if (message instanceof UserMessage user) {
            items.add(JsonMaps.builder()
                    .put("role", "user")
                    .put("content", OpenAiProviderSupport.encodeUserContent(user.content(), true))
                    .build());
        } else if (message instanceof AssistantMessage assistant) {
            String text = ProviderRequestSupport.text(assistant.content());
            if (!text.isEmpty()) {
                items.add(JsonMaps.builder()
                        .put("role", "assistant")
                        .put("content", List.of(JsonMaps.builder()
                                .put("type", "output_text")
                                .put("text", text)
                                .build()))
                        .build());
            }
            for (ToolCall call : assistant.toolCalls()) {
                OpenAiProviderSupport.validateReplayable(call);
                items.add(JsonMaps.builder()
                        .put("type", "function_call")
                        .put("call_id", call.id())
                        .put("name", call.name())
                        .put("arguments", codec().toJson(call.arguments()))
                        .build());
            }
        } else if (message instanceof ToolResultMessage result) {
            ProviderRequestSupport.rejectToolResultAttachments(result.content(), "OpenAI Responses");
            items.add(JsonMaps.builder()
                    .put("type", "function_call_output")
                    .put("call_id", result.toolCallId())
                    .put("output", ProviderRequestSupport.text(result.content()))
                    .build());
        } else {
            throw JaException.internalError("Unsupported message type: " + message.getClass().getName(), null);
        }
        return items;
    }

    /** Decodes Responses event types while ignoring unknown events for forward compatibility. */
    private final class ResponsesParser extends OpenAiProviderSupport.BaseOpenAiParser {
        private final Map<String, OpenAiProviderSupport.ToolAssembly> toolsByItemId =
                new LinkedHashMap<>();
        private String activeTextItem;
        private String activeThinkingItem;
        private boolean terminal;

        /** Creates parser state sharing only the logical accumulator. */
        private ResponsesParser(AssistantMessageAccumulator accumulator) {
            super(accumulator, codec());
        }

        /** Routes one Responses SSE event to its item assembler. */
        @Override
        public void onEvent(SseEvent event) {
            if (terminal || event.data().isBlank()) {
                return;
            }
            Map<String, Object> root = codec().parseObject(event.data());
            String type = ProviderRequestSupport.string(root, "type");
            if (type == null) {
                type = event.event();
            }
            if (type == null) {
                throw JaException.protocolError("Responses event is missing its type");
            }
            switch (type) {
                case "response.created", "response.in_progress" -> readResponse(root);
                case "response.output_item.added" -> addOutputItem(root);
                case "response.output_item.done" -> completeOutputItem(root);
                case "response.function_call_arguments.delta" -> appendArguments(root);
                case "response.function_call_arguments.done" -> completeArguments(root);
                case "response.output_text.delta" -> appendText(root);
                case "response.output_text.done" -> closeText();
                case "response.reasoning_summary_text.delta", "response.reasoning_text.delta" ->
                        appendThinking(root);
                case "response.reasoning_summary_text.done", "response.reasoning_text.done" ->
                        closeThinking();
                case "response.completed" -> completeResponse(root, false);
                case "response.incomplete" -> completeResponse(root, true);
                case "response.failed" -> throw responseFailure(root);
                case "error" -> throw responseFailure(root);
                default -> {
                    // Unknown event types are ignored so newer compatible servers remain usable.
                }
            }
        }

        /** Requires a terminal response event and finalizes all outstanding item state. */
        @Override
        public AssistantMessage complete() {
            if (!terminal) {
                throw JaException.providerError(
                        "OpenAI Responses stream ended without a terminal response event",
                        true,
                        null,
                        null);
            }
            return completeMessage("OpenAI Responses function call", "call_id");
        }

        /** Reads response id and cumulative usage from a response-bearing event. */
        private void readResponse(Map<String, Object> root) {
            Map<String, Object> response = ProviderRequestSupport.object(root, "response");
            if (response != null) {
                readMetadata(response, true);
            }
        }

        /** Starts a function call when its output item is added. */
        private void addOutputItem(Map<String, Object> root) {
            Map<String, Object> item = ProviderRequestSupport.object(root, "item");
            if (item == null || !"function_call".equals(ProviderRequestSupport.string(item, "type"))) {
                return;
            }
            closeText();
            closeThinking();
            String itemId = itemId(item);
            // P1-05A: item.id and call_id are DIFFERENT protocol identifiers. Never substitute
            // item.id for a missing call_id — a tool result correlated by the wrong identifier
            // would silently misroute execution. Require an authentic call_id from the start.
            String callId = ProviderRequestSupport.string(item, "call_id");
            String name = ProviderRequestSupport.string(item, "name");
            if (callId == null || callId.isBlank()) {
                throw JaException.protocolError(
                        "OpenAI Responses function_call item '" + itemId
                                + "' is missing a non-blank call_id");
            }
            if (name == null || name.isBlank()) {
                throw JaException.protocolError(
                        "OpenAI Responses function_call item '" + itemId
                                + "' is missing a non-blank name");
            }
            // P1-05A: Reject duplicate output_item.added for an already-allocated item key
            // BEFORE mutating any map, list, or emitting events. A second added event for the
            // same item would otherwise overwrite the assembly map while leaving both assemblies
            // in toolOrder, producing divergent argument state.
            if (toolsByItemId.containsKey(itemId)) {
                throw JaException.protocolError(
                        "Duplicate OpenAI Responses output_item.added for item_id: " + itemId);
            }
            OpenAiProviderSupport.ToolAssembly assembly = new OpenAiProviderSupport.ToolAssembly(
                    accumulator.beginToolCall(callId, name), callId, name);
            toolsByItemId.put(itemId, assembly);
            toolOrder.add(assembly);
            String initialArguments = ProviderRequestSupport.string(item, "arguments");
            if (initialArguments != null && !initialArguments.isEmpty()) {
                assembly.raw.append(initialArguments);
                accumulator.appendToolCall(assembly.contentIndex, initialArguments);
            }
        }

        /** Uses a completed output item as a fallback when no separate arguments.done arrived. */
        private void completeOutputItem(Map<String, Object> root) {
            Map<String, Object> item = ProviderRequestSupport.object(root, "item");
            if (item == null || !"function_call".equals(ProviderRequestSupport.string(item, "type"))) {
                return;
            }
            String itemId = itemId(item);
            OpenAiProviderSupport.ToolAssembly assembly = toolsByItemId.get(itemId);
            if (assembly == null) {
                throw JaException.protocolError(
                        "Unknown Responses function output_item.done item_id: " + itemId);
            }
            // P1-05A: output_item.done may carry call_id/name that must match the identity
            // established by output_item.added — even after arguments.done already finalized.
            mergeIdentity(assembly, item, itemId);
            if (!assembly.ended) {
                String arguments = ProviderRequestSupport.string(item, "arguments");
                if (arguments != null) {
                    assembly.raw.setLength(0);
                    assembly.raw.append(arguments);
                }
                finishToolCall(assembly);
            }
        }

        /**
         * Merges non-blank call_id and name from an event item into the assembly, rejecting
         * any conflicting non-blank value as a protocol error.
         */
        private void mergeIdentity(
                OpenAiProviderSupport.ToolAssembly assembly,
                Map<String, Object> item,
                String itemId) {
            OpenAiProviderSupport.mergeIdentity(
                    assembly,
                    accumulator,
                    ProviderRequestSupport.string(item, "call_id"),
                    ProviderRequestSupport.string(item, "name"),
                    "Conflicting OpenAI Responses call_id for item '" + itemId + "'",
                    "Conflicting OpenAI Responses name for item '" + itemId + "'",
                    "event");
        }

        /** Appends one arguments delta to the call identified by item_id. */
        private void appendArguments(Map<String, Object> root) {
            OpenAiProviderSupport.ToolAssembly assembly = requireTool(root);
            if (assembly.ended) {
                throw JaException.protocolError(
                        "Function argument delta arrived after arguments.done for item_id: "
                                + itemId(root));
            }
            // P1-05A: Merge any non-blank call_id/name supplied alongside the delta, rejecting
            // conflicts with the identity established by output_item.added.
            mergeIdentity(assembly, root, itemId(root));
            String delta = ProviderRequestSupport.string(root, "delta");
            if (delta == null) {
                throw JaException.protocolError("Function argument delta is missing delta text");
            }
            if (!delta.isEmpty()) {
                assembly.raw.append(delta);
                accumulator.appendToolCall(assembly.contentIndex, delta);
            }
        }

        /** Replaces fragments with the authoritative complete arguments text and emits ToolCallEnd. */
        private void completeArguments(Map<String, Object> root) {
            OpenAiProviderSupport.ToolAssembly assembly = requireTool(root);
            // P1-05A: Merge any non-blank call_id/name supplied alongside arguments.done,
            // rejecting conflicts before finalizing the call.
            mergeIdentity(assembly, root, itemId(root));
            String arguments = ProviderRequestSupport.string(root, "arguments");
            if (arguments == null) {
                throw JaException.protocolError("Function arguments.done is missing arguments");
            }
            assembly.raw.setLength(0);
            assembly.raw.append(arguments);
            finishToolCall(assembly);
        }

        /** Appends output text, separating different item ids into different content blocks. */
        private void appendText(Map<String, Object> root) {
            closeThinking();
            String itemId = itemId(root);
            if (activeText != null && !itemId.equals(activeTextItem)) {
                closeText();
            }
            if (activeText == null) {
                activeText = accumulator.beginText();
                activeTextItem = itemId;
            }
            String delta = ProviderRequestSupport.string(root, "delta");
            if (delta != null && !delta.isEmpty()) {
                accumulator.appendText(activeText, delta);
            }
        }

        /** Appends reasoning summary or reasoning text with item-based block separation. */
        private void appendThinking(Map<String, Object> root) {
            closeText();
            String itemId = itemId(root);
            if (activeThinking != null && !itemId.equals(activeThinkingItem)) {
                closeThinking();
            }
            if (activeThinking == null) {
                activeThinking = accumulator.beginThinking();
                activeThinkingItem = itemId;
            }
            String delta = ProviderRequestSupport.string(root, "delta");
            if (delta != null && !delta.isEmpty()) {
                accumulator.appendThinking(activeThinking, delta);
            }
        }

        /** Ends the active text block and clears its item association. */
        @Override
        void closeText() {
            super.closeText();
            activeTextItem = null;
        }

        /** Ends the active reasoning block and clears its item association. */
        @Override
        void closeThinking() {
            super.closeThinking();
            activeThinkingItem = null;
        }

        /**
         * Marks completed or incomplete responses and validates the exact incomplete termination reason.
         *
         * <p>Only {@code max_output_tokens} means the provider hit the output token limit. Other reasons
         * (filtering, timeout, unknown, or missing metadata) must surface as real failures rather than a
         * fake {@link StopReason#LENGTH} which could alter tool truncation handling.
         */
        private void completeResponse(Map<String, Object> root, boolean incomplete) {
            readResponse(root);
            if (!incomplete) {
                terminal = true;
                stopReason = StopReason.STOP;
                return;
            }
            Map<String, Object> response = ProviderRequestSupport.object(root, "response");
            Map<String, Object> details = response == null
                    ? null
                    : ProviderRequestSupport.object(response, "incomplete_details");
            if (details == null) {
                details = ProviderRequestSupport.object(root, "incomplete_details");
            }
            String reason = details == null
                    ? null
                    : ProviderRequestSupport.string(details, "reason");
            if ("max_output_tokens".equals(reason)) {
                terminal = true;
                stopReason = StopReason.LENGTH;
                return;
            }
            if ("content_filter".equals(reason)) {
                throw JaException.providerError(
                        "OpenAI Responses output was filtered: content_filter", false, null, null);
            }
            if (reason == null || reason.isBlank()) {
                throw JaException.protocolError(
                        "OpenAI Responses incomplete event is missing incomplete_details.reason");
            }
            throw JaException.protocolError(
                    "OpenAI Responses incomplete event has unsupported reason: " + reason);
        }

        /**
         * Returns and parses one final tool call exactly once.
         *
         * <p>P1-05: The Responses API correlates function calls by immutable item identity, so
         * id/name cannot be overwritten by later deltas. Finalization still rejects blank
         * identities because a function_call item that never carried a real name or call_id
         * would produce an uncorrelatable tool-result pair.
         */
        private void finishToolCall(OpenAiProviderSupport.ToolAssembly assembly) {
            OpenAiProviderSupport.finishToolCall(
                    assembly, accumulator, codec(), "OpenAI Responses function call", "call_id");
        }

        /** Resolves mandatory item_id state or fails instead of associating fragments blindly. */
        private OpenAiProviderSupport.ToolAssembly requireTool(Map<String, Object> root) {
            String itemId = itemId(root);
            OpenAiProviderSupport.ToolAssembly assembly = toolsByItemId.get(itemId);
            if (assembly == null) {
                throw JaException.protocolError("Unknown Responses function item_id: " + itemId);
            }
            return assembly;
        }

        /** Reads an item id from either an event root or an output item. */
        private static String itemId(Map<String, Object> object) {
            String itemId = ProviderRequestSupport.string(object, "item_id");
            if (itemId == null) {
                itemId = ProviderRequestSupport.string(object, "id");
            }
            if (itemId == null) {
                itemId = ProviderRequestSupport.string(object, "call_id");
            }
            if (itemId == null || itemId.isBlank()) {
                throw JaException.protocolError("Responses event is missing item_id");
            }
            return itemId;
        }

        /** Extracts a safe provider error from response.failed or error events. */
        private JaException responseFailure(Map<String, Object> root) {
            Map<String, Object> response = ProviderRequestSupport.object(root, "response");
            Map<String, Object> container = response == null ? root : response;
            return OpenAiProviderSupport.classifyError(
                    container, codec(), "OpenAI Responses error: ", "unknown provider error");
        }
    }
}
