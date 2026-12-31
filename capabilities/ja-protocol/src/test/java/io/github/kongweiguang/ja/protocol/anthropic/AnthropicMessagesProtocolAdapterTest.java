/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.anthropic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.WireCompletionContext;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireHistoryLookup;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.delivery.WireTranslationSession;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.provider.AnthropicMessagesProvider;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.Test;

/**
 * Unit and MockWebServer round-trip tests verifying Anthropic Messages request conversion,
 * non-streaming encoding, error redaction, SSE block framing, and full fidelity against
 * {@link AnthropicMessagesProvider}.
 *
 * @author kongweiguang
 */
class AnthropicMessagesProtocolAdapterTest {
    private static final JsonCodec CODEC = new JacksonJsonCodec();
    private static final CredentialResolver CREDENTIALS = id -> Optional.of("test-key");

    /** Verifies stable protocol identity, media types, headers, and non-streaming support. */
    @Test
    void protocolMetadataAndHeaders() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter();
        assertEquals("anthropic-messages", adapter.protocolId());
        assertEquals("text/event-stream; charset=utf-8", adapter.contentType(true));
        assertEquals("application/json", adapter.contentType(false));
        assertEquals("no-cache", adapter.responseHeaders(true).get("Cache-Control"));
        assertTrue(adapter.responseHeaders(false).isEmpty());
        assertTrue(adapter.supportsNonStreaming());
    }

    /** Verifies inbound JSON parsing and conversion of multimodal blocks, thinking, and metadata. */
    @Test
    void parsesAndConvertsInboundRequestWithAttachmentsAndThinking() {
        String imageB64 = Base64.getEncoder().encodeToString("png-bytes".getBytes(StandardCharsets.UTF_8));
        String json = """
                {
                  "model": "claude-sonnet-4-20250514",
                  "max_tokens": 2048,
                  "system": [
                    {"type": "text", "text": "Be concise."},
                    {"type": "text", "text": "Cite facts."}
                  ],
                  "stream": true,
                  "temperature": 0.4,
                  "top_p": 0.9,
                  "stop_sequences": ["END"],
                  "thinking": {"type": "enabled", "budget_tokens": 4096},
                  "metadata": {"user_id": "user-42"},
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {"type": "text", "text": "Inspect this"},
                        {
                          "type": "image",
                          "source": {
                            "type": "base64",
                            "media_type": "image/png",
                            "data": "%s"
                          }
                        },
                        {
                          "type": "document",
                          "title": "../notes.txt",
                          "source": {
                            "type": "text",
                            "media_type": "text/plain",
                            "data": "hello doc"
                          }
                        }
                      ]
                    }
                  ]
                }
                """.formatted(imageB64);

        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        AnthropicMessagesRequest parsed = adapter.requestConverter().parse(json);
        assertEquals("claude-sonnet-4-20250514", parsed.model());
        assertEquals(2048, parsed.maxTokens());
        assertEquals("Be concise.\n\nCite facts.", parsed.system());
        assertTrue(parsed.stream());
        assertEquals("user-42", parsed.userId());
        assertEquals(List.of("END"), parsed.stopSequences());

        RunRequest<String> runRequest = adapter.requestConverter().toRunRequest(parsed);
        assertEquals(3, runRequest.message().content().size());
        assertEquals("Inspect this", assertInstanceOf(TextContent.class, runRequest.message().content().get(0)).text());
        ImageContent image = assertInstanceOf(ImageContent.class, runRequest.message().content().get(1));
        assertEquals("image/png", image.mimeType());
        assertEquals(imageB64, image.base64Data());
        DocumentContent doc = assertInstanceOf(DocumentContent.class, runRequest.message().content().get(2));
        assertEquals("text/plain", doc.mimeType());
        assertFalse(doc.fileName().contains("/"));

        assertEquals(2048, runRequest.options().maxTokens());
        assertEquals(0.4, runRequest.options().temperature());
        assertEquals(ThinkingLevel.MEDIUM, runRequest.options().thinkingLevel());
        assertEquals("user-42", runRequest.options().metadata().get("user_id"));
        assertEquals("Be concise.\n\nCite facts.", runRequest.options().metadata().get("system_prompt"));
    }

    /** Verifies SSRF protection rejects remote media URLs and enforces maxInlineBytes ceilings. */
    @Test
    void rejectsRemoteMediaUrlAndOversizedInlinePayload() {
        AnthropicMessagesProtocolAdapter defaultAdapter = new AnthropicMessagesProtocolAdapter(CODEC);
        String remoteUrlJson = """
                {
                  "model": "claude-sonnet-4-20250514",
                  "max_tokens": 256,
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {
                          "type": "image",
                          "source": {"type": "url", "url": "https://internal.example/secret.png"}
                        }
                      ]
                    }
                  ]
                }
                """;
        JaException remoteError = assertThrows(
                JaException.class, () -> defaultAdapter.requestConverter().toRunRequest(remoteUrlJson));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, remoteError.errorCode());

        AnthropicMessagesProtocolAdapter tinyAdapter = new AnthropicMessagesProtocolAdapter(
                CODEC, new ProtocolMediaPolicy(false, 4L));
        String bigB64 = Base64.getEncoder().encodeToString("0123456789".getBytes(StandardCharsets.UTF_8));
        String bigImageJson = """
                {
                  "model": "claude-sonnet-4-20250514",
                  "max_tokens": 256,
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {
                          "type": "image",
                          "source": {"type": "base64", "media_type": "image/png", "data": "%s"}
                        }
                      ]
                    }
                  ]
                }
                """.formatted(bigB64);
        JaException sizeError = assertThrows(
                JaException.class, () -> tinyAdapter.requestConverter().toRunRequest(bigImageJson));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, sizeError.errorCode());

        // M4: text document exceeding maxInlineBytes fails fast before UTF-8 allocation.
        String bigTextDocJson = """
                {
                  "model": "claude-sonnet-4-20250514",
                  "max_tokens": 256,
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {
                          "type": "document",
                          "source": {"type": "text", "media_type": "text/plain", "data": "0123456789"}
                        }
                      ]
                    }
                  ]
                }
                """;
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE,
                assertThrows(JaException.class,
                        () -> tinyAdapter.requestConverter().toRunRequest(bigTextDocJson)).errorCode());

        // M10: non-image MIME type on base64 image block throws UNSUPPORTED_MEDIA.
        String badImageMimeJson = """
                {
                  "model": "claude-sonnet-4-20250514",
                  "max_tokens": 256,
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {
                          "type": "image",
                          "source": {"type": "base64", "media_type": "application/pdf", "data": "YQ=="}
                        }
                      ]
                    }
                  ]
                }
                """;
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA,
                assertThrows(JaException.class,
                        () -> defaultAdapter.requestConverter().toRunRequest(badImageMimeJson)).errorCode());
    }

    /** Verifies non-streaming Anthropic message JSON encoding with thinking, text, tools, and usage. */
    @Test
    void encodesNonStreamingMessageResponse() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-1"), "run-100");
        ToolCall call = ToolCall.of("toolu_1", "get_weather", JsonMaps.of("city", "Tokyo"));
        Usage usage = new Usage(80L, 25L, 12L, 8L, 0L, 105L);
        AssistantMessage message = new AssistantMessage(
                List.of(
                        new ThinkingContent("Need weather", "sig-9", false),
                        TextContent.of("Checking Tokyo"),
                        call),
                ModelApi.ANTHROPIC_MESSAGES,
                "anthropic",
                "claude-sonnet-4-20250514",
                "msg_upstream",
                usage,
                StopReason.TOOL_USE,
                null,
                Instant.now(),
                Duration.ofMillis(120));
        AgentResult<String> result = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                message,
                "Checking Tokyo",
                usage,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(120),
                null,
                "completed");

        String encoded = adapter.encodeResponse(result, ProtocolResponseOptions.defaults());
        Map<String, Object> root = CODEC.parseObject(encoded);
        assertEquals("msg_run-100", JsonMaps.getString(root, "id"));
        assertEquals("message", JsonMaps.getString(root, "type"));
        assertEquals("assistant", JsonMaps.getString(root, "role"));
        assertEquals("claude-sonnet-4-20250514", JsonMaps.getString(root, "model"));
        assertEquals("tool_use", JsonMaps.getString(root, "stop_reason"));
        assertNull(JsonMaps.getString(root, "stop_sequence"));

        List<Object> content = JsonMaps.getList(root, "content");
        assertEquals(3, content.size());
        Map<String, Object> thinkingBlock = asMap(content.get(0));
        assertEquals("thinking", JsonMaps.getString(thinkingBlock, "type"));
        assertEquals("Need weather", JsonMaps.getString(thinkingBlock, "thinking"));
        assertEquals("sig-9", JsonMaps.getString(thinkingBlock, "signature"));

        Map<String, Object> textBlock = asMap(content.get(1));
        assertEquals("text", JsonMaps.getString(textBlock, "type"));
        assertEquals("Checking Tokyo", JsonMaps.getString(textBlock, "text"));

        Map<String, Object> toolBlock = asMap(content.get(2));
        assertEquals("tool_use", JsonMaps.getString(toolBlock, "type"));
        assertEquals("toolu_1", JsonMaps.getString(toolBlock, "id"));
        assertEquals("get_weather", JsonMaps.getString(toolBlock, "name"));
        assertEquals("Tokyo", JsonMaps.getString(JsonMaps.getObject(toolBlock, "input"), "city"));

        Map<String, Object> wireUsage = JsonMaps.getObject(root, "usage");
        assertEquals(80, JsonMaps.getInt(wireUsage, "input_tokens"));
        assertEquals(8, JsonMaps.getInt(wireUsage, "cache_creation_input_tokens"));
        assertEquals(12, JsonMaps.getInt(wireUsage, "cache_read_input_tokens"));
        assertEquals(25, JsonMaps.getInt(wireUsage, "output_tokens"));
    }

    /** Verifies error encoding maps status categories and redacts leaked credentials. */
    @Test
    void encodesRedactedAnthropicError() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        Map<String, Object> rateLimited = CODEC.parseObject(
                adapter.encodeError(JaException.rateLimited("Too fast with sk-secret12345", 429, null)));
        assertEquals("error", JsonMaps.getString(rateLimited, "type"));
        assertEquals("rate_limit_error", JsonMaps.getString(JsonMaps.getObject(rateLimited, "error"), "type"));
        assertFalse(JsonMaps.getString(JsonMaps.getObject(rateLimited, "error"), "message").contains("sk-secret12345"));

        Map<String, Object> invalid = CODEC.parseObject(
                adapter.encodeError(JaException.invalidArgument("bad field")));
        assertEquals("invalid_request_error", JsonMaps.getString(JsonMaps.getObject(invalid, "error"), "type"));
    }

    /** Verifies heartbeat uses named {@code ping}, never emits {@code [DONE]}, and honors includeReasoning=false. */
    @Test
    void streamSessionEmitsPingAndHonorsReasoningToggle() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-ping"), "run-ping");
        WireTranslationSession session = adapter
                .streamTranslator(ProtocolStreamOptions.builder()
                        .modelId("claude-sonnet-4-20250514")
                        .includeReasoning(false)
                        .build())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));

        List<WireFrame> ping = session.onHeartbeat();
        assertEquals(1, ping.size());
        assertEquals(WireFrame.Kind.NAMED_EVENT, ping.get(0).kind());
        assertEquals("ping", ping.get(0).event());
        assertEquals("{\"type\":\"ping\"}", ping.get(0).data());

        AssistantMessage partial = new AssistantMessage(
                List.of(ThinkingContent.of("hidden")),
                ModelApi.ANTHROPIC_MESSAGES,
                "anthropic",
                "claude-sonnet-4-20250514",
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ZERO);
        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onLiveEvent(
                live(runKey, 1L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "hidden", partial))),
                0L));
        frames.addAll(session.onLiveEvent(
                live(runKey, 2L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Visible", partial))),
                0L));
        frames.addAll(session.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));

        assertTrue(frames.stream().allMatch(frame -> frame.kind() == WireFrame.Kind.NAMED_EVENT));
        assertTrue(frames.stream().noneMatch(frame -> frame.data().contains("[DONE]")));
        assertTrue(frames.stream().noneMatch(frame -> frame.data().contains("thinking_delta")));
        assertEquals("message_stop", frames.get(frames.size() - 1).event());
    }

    /**
     * Full MockWebServer round-trip proving SSE frames emitted by
     * {@link AnthropicMessagesStreamSession} decode cleanly via {@link AnthropicMessagesProvider}
     * with exact thinking, signature, text, tool call, usage, and stop reason fidelity.
     */
    @Test
    void roundTripsStreamingSseThroughAnthropicMessagesProvider() throws Exception {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-rt"), "run-ant-rt");
        WireTranslationSession session = adapter
                .streamTranslator(ProtocolStreamOptions.builder()
                        .modelId("claude-sonnet-4-20250514")
                        .includeReasoning(true)
                        .includeUsage(true)
                        .build())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));

        ToolCall weatherCall = ToolCall.of(
                "toolu_weather_1",
                "weather",
                JsonMaps.of("city", "Paris", "unit", "c"));
        Usage usage = new Usage(120L, 45L, 30L, 15L, 0L, 165L);
        ThinkingContent signedThinking = new ThinkingContent("Plan step", "sig-ant-1", false);
        AssistantMessage partialWithSignature = new AssistantMessage(
                List.of(signedThinking),
                ModelApi.ANTHROPIC_MESSAGES,
                "anthropic",
                "claude-sonnet-4-20250514",
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ZERO);
        AssistantMessage finalAssistant = new AssistantMessage(
                List.of(signedThinking, TextContent.of("Hello world"), weatherCall),
                ModelApi.ANTHROPIC_MESSAGES,
                "anthropic",
                "claude-sonnet-4-20250514",
                "msg_run-ant-rt",
                usage,
                StopReason.TOOL_USE,
                null,
                Instant.now(),
                Duration.ofMillis(80));
        AgentResult<String> result = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                finalAssistant,
                "Hello world",
                usage,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(80),
                null,
                "completed");

        List<WireFrame> emitted = new ArrayList<>();
        emitted.addAll(session.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunStarted(runKey, "default")), 1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 2L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingStart(0, partialWithSignature))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 3L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "Plan ", partialWithSignature))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 4L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "step", partialWithSignature))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 5L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingEnd(0, "Plan step", partialWithSignature))),
                1L));
        emitted.addAll(session.onHeartbeat());
        emitted.addAll(session.onLiveEvent(
                live(runKey, 6L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextStart(1, finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 7L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Hello ", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 8L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "world", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 9L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextEnd(1, "Hello world", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 10L, new AgentEvent.MessageDelta(
                        runKey, "att-1",
                        new AssistantMessageEvent.ToolCallStart(2, "toolu_weather_1", "weather", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 11L, new AgentEvent.MessageDelta(
                        runKey, "att-1",
                        new AssistantMessageEvent.ToolCallDelta(2, "{\"city\":\"Paris\",", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 12L, new AgentEvent.MessageDelta(
                        runKey, "att-1",
                        new AssistantMessageEvent.ToolCallDelta(2, "\"unit\":\"c\"}", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 13L, new AgentEvent.MessageDelta(
                        runKey, "att-1",
                        new AssistantMessageEvent.ToolCallEnd(2, weatherCall, finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 14L, new AgentEvent.MessageDelta(
                        runKey, "att-1",
                        new AssistantMessageEvent.Done(StopReason.TOOL_USE, finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 15L, new AgentEvent.RunCompleted(runKey, result)), 2L));
        emitted.addAll(session.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));

        String sseBody = renderSse(emitted);
        assertFalse(sseBody.contains("[DONE]"));

        try (MockWebServer server = new MockWebServer();
                OkHttpTransport transport = new OkHttpTransport()) {
            server.start();
            server.enqueue(new MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", adapter.contentType(true))
                    .setBody(sseBody));

            AnthropicMessagesProvider provider = new AnthropicMessagesProvider(
                    transport, CODEC, CREDENTIALS, RetryPolicy.none());
            ModelRef model = ModelRef.anthropic(
                    "claude-sonnet-4-20250514", server.url("/").uri(), "ANTHROPIC_API_KEY");
            CompletionRequest request = CompletionRequest.builder()
                    .model(model)
                    .addMessage(UserMessage.text("What is the weather in Paris?"))
                    .build();

            EventStream<AssistantMessageEvent, AssistantMessage> stream =
                    provider.stream(request, CancellationToken.none());
            AssistantMessage decoded = stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertEquals("msg_run-ant-rt", decoded.responseId());
            assertEquals("Plan step", decoded.thinking());
            ThinkingContent decodedThinking = assertInstanceOf(ThinkingContent.class, decoded.content().get(0));
            assertEquals("sig-ant-1", decodedThinking.thinkingSignature());
            assertEquals("Hello world", decoded.text());
            assertEquals(1, decoded.toolCalls().size());
            ToolCall decodedCall = decoded.toolCalls().get(0);
            assertEquals("toolu_weather_1", decodedCall.id());
            assertEquals("weather", decodedCall.name());
            assertEquals("Paris", JsonMaps.getString(decodedCall.arguments(), "city"));
            assertEquals("c", JsonMaps.getString(decodedCall.arguments(), "unit"));
            assertEquals(StopReason.TOOL_USE, decoded.stopReason());
            assertEquals(120L, decoded.usage().inputTokens());
            assertEquals(45L, decoded.usage().outputTokens());
            assertEquals(30L, decoded.usage().cacheReadTokens());
            assertEquals(15L, decoded.usage().cacheWriteTokens());
            assertEquals(165L, decoded.usage().totalTokens());
        }
    }

    /** Verifies lazy message_start real model ID, multi-turn end_turn + usage sum, redacted_thinking backfill, journal replay, outcome_unknown, and pure tool_result rejection. */
    @Test
    void verifiesLazyMessageStartMultiTurnUsageRedactedThinkingReplayAndErrorHandling() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-ant-h"), "run-ant-h");
        ModelRef model = ModelRef.mock("claude-3-7-sonnet");

        // 1. Lazy message_start carries real model ID from TurnStarted (not premature "ja-agent"),
        //    multi-turn tool loop ending with text emits stop_reason = "end_turn", and usage accumulates.
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> frames = new ArrayList<>();
        // RunStarted must NOT emit message_start prematurely!
        assertTrue(session.onLiveEvent(live(runKey, 1L, new AgentEvent.RunStarted(runKey, null)), 1L).isEmpty());
        frames.addAll(session.onLiveEvent(live(runKey, 2L, new AgentEvent.TurnStarted(runKey, 0, model)), 2L));
        AssistantMessage partial = new AssistantMessage(
                List.of(), ModelApi.ANTHROPIC_MESSAGES, "anthropic", "claude-3-7-sonnet",
                null, Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ZERO);
        frames.addAll(session.onLiveEvent(live(runKey, 3L, new AgentEvent.MessageDelta(
                runKey, "a1", new AssistantMessageEvent.ToolCallStart(0, "toolu_1", "lookup", partial))), 2L));
        frames.addAll(session.onLiveEvent(live(runKey, 4L, new AgentEvent.MessageDelta(
                runKey, "a1", new AssistantMessageEvent.ToolCallEnd(
                        0, ToolCall.of("toolu_1", "lookup", JsonMaps.empty()), partial))), 2L));
        frames.addAll(session.onLiveEvent(live(runKey, 5L, new AgentEvent.ModelCallEnded(
                runKey, 0, "a1", model, "turn", new Usage(10, 5, 0, 0, 0, 15),
                Duration.ofMillis(10), "tool_use", null)), 3L));

        frames.addAll(session.onLiveEvent(live(runKey, 6L, new AgentEvent.TurnStarted(runKey, 1, model)), 4L));
        frames.addAll(session.onLiveEvent(live(runKey, 7L, new AgentEvent.MessageDelta(
                runKey, "a2", new AssistantMessageEvent.TextDelta(0, "Final answer", partial))), 4L));
        frames.addAll(session.onLiveEvent(live(runKey, 8L, new AgentEvent.ModelCallEnded(
                runKey, 1, "a2", model, "turn", new Usage(20, 15, 0, 0, 0, 35),
                Duration.ofMillis(10), "end_turn", null)), 5L));
        frames.addAll(session.onComplete(new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));

        assertEquals("message_start", frames.get(0).event());
        assertEquals("claude-3-7-sonnet",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(frames.get(0).data()), "message"), "model"));
        WireFrame msgDeltaFrame = frames.stream()
                .filter(f -> "message_delta".equals(f.event())).findFirst().orElseThrow();
        Map<String, Object> msgDelta = CODEC.parseObject(msgDeltaFrame.data());
        assertEquals("end_turn", JsonMaps.getString(JsonMaps.getObject(msgDelta, "delta"), "stop_reason"));
        assertEquals(30, JsonMaps.getInt(JsonMaps.getObject(msgDelta, "usage"), "input_tokens"));
        assertEquals(20, JsonMaps.getInt(JsonMaps.getObject(msgDelta, "usage"), "output_tokens"));

        // 2. Journal replay hydration via WireHistoryLookup including redacted_thinking + StoredRun usage.
        Usage totalUsage = new Usage(40, 25, 0, 0, 0, 65);
        AssistantMessage redactedAssistant = new AssistantMessage(
                List.of(
                        new ThinkingContent("", "opaque-redacted-blob", true),
                        TextContent.of("Hydrated text")),
                ModelApi.ANTHROPIC_MESSAGES, "anthropic", "claude-3-7-sonnet",
                null, totalUsage, StopReason.STOP, null, Instant.now(), Duration.ofMillis(5));
        StoredRun storedRun = new StoredRun(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 1L, null, "e1", "e2",
                RunProfileSnapshot.fromProfile(RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO.withConsumed(1, 0, totalUsage),
                null, null, null, null, 0, null, null, null, Instant.now(), Instant.now(), Instant.now());
        WireHistoryLookup lookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "e2".equals(entryId) ? Optional.of(redactedAssistant) : Optional.empty();
            }

            @Override
            public Optional<StoredRun> findRun() {
                return Optional.of(storedRun);
            }

            @Override
            public Optional<SuspensionBatch> findOpenSuspension() {
                return Optional.empty();
            }
        };
        WireTranslationSession replaySession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), lookup));
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(runKey, 1L, "message.end", "e2", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.completed", null,
                        JsonMaps.of("terminalState", "COMPLETED"), Instant.now()), 1L));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("\"type\":\"redacted_thinking\"")
                && f.data().contains("opaque-redacted-blob")));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("Hydrated text")));

        // 3. RunOutcomeUnknown emits event: error (not end_turn), and flat run.failed payload preserves message.
        WireTranslationSession unknownSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> unknownFrames = unknownSession.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunOutcomeUnknown(runKey, "b-u", List.of("tc-1"))), 1L);
        assertEquals(1, unknownFrames.size());
        assertEquals("error", unknownFrames.get(0).event());

        WireTranslationSession flatFailSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> failFrames = flatFailSession.onReplayedJournal(
                new JournalEvent(runKey, 1L, "run.failed", null,
                        JsonMaps.builder()
                                .put("errorCode", JaErrorCode.RATE_LIMITED.code())
                                .put("errorMessage", "Quota exceeded")
                                .build(),
                        Instant.now()), 1L);
        assertEquals("error", failFrames.get(0).event());
        assertEquals("rate_limit_error",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(failFrames.get(0).data()), "error"), "type"));
        assertEquals("Quota exceeded",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(failFrames.get(0).data()), "error"), "message"));

        // 4. Non-streaming encodeResponse throws failure for FAILED runs.
        AgentResult<String> failedResult = new AgentResult<>(
                runKey, RunState.FAILED, null, null, Usage.ZERO, RunAccounting.ZERO, 1,
                Duration.ofMillis(5), JaException.unauthorized("bad key"), "failed");
        assertEquals(JaErrorCode.UNAUTHORIZED,
                assertThrows(JaException.class,
                        () -> adapter.encodeResponse(failedResult, ProtocolResponseOptions.defaults()))
                        .errorCode());

        // 5. Stateless request ending with pure tool_result continuation fails with INVALID_ARGUMENT.
        String pureToolResult = """
                {
                  "model": "claude-3-7-sonnet",
                  "max_tokens": 256,
                  "messages": [
                    {"role": "user", "content": "Check weather"},
                    {"role": "assistant", "content": [
                      {"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {}}
                    ]},
                    {"role": "user", "content": [
                      {"type": "tool_result", "tool_use_id": "toolu_1", "content": "Sunny"}
                    ]}
                  ]
                }
                """;
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class,
                        () -> adapter.requestConverter().toRunRequest(pureToolResult)).errorCode());
    }

    /** Verifies resumed-run replay, live & replayed RunPaused, and stale stop-reason reset. */
    @Test
    void verifiesResumedReplayRunPausedAndStaleStopReasonReset() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-ant-m"), "run-ant-m");
        ModelRef model = ModelRef.mock("claude-3-7-sonnet");

        // 1. M1: cursor-0 replay of run.suspended -> run.resumed -> message.end -> run.completed.
        AssistantMessage resumedMsg = new AssistantMessage(
                List.of(TextContent.of("Anthropic resumed final")),
                ModelApi.ANTHROPIC_MESSAGES, "anthropic", "claude-3-7-sonnet", null,
                new Usage(20L, 10L, 0L, 0L, 0L, 30L), StopReason.STOP, null,
                Instant.now(), Duration.ofMillis(5));
        StoredRun completedRun = new StoredRun(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 1L, null, "e1", "e-final",
                RunProfileSnapshot.fromProfile(RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO.withConsumed(2, 0, resumedMsg.usage()),
                null, null, null, null, 0, null, null, null, Instant.now(), Instant.now(), Instant.now());
        WireHistoryLookup resumedLookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "e-final".equals(entryId) ? Optional.of(resumedMsg) : Optional.empty();
            }

            @Override
            public Optional<StoredRun> findRun() {
                return Optional.of(completedRun);
            }

            @Override
            public Optional<SuspensionBatch> findOpenSuspension() {
                return Optional.empty();
            }
        };
        WireTranslationSession replay = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), resumedLookup));
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 1L, "run.suspended", null,
                        JsonMaps.of("batchId", "b-1"), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 3L, "message.end", "e-final", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 4L, "run.completed", null, JsonMaps.empty(), Instant.now()), 1L));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("Anthropic resumed final")));
        assertEquals("message_stop", replayed.getLast().event());

        // 2. M2: live RunPaused emits message_start + message_delta("end_turn") + message_stop.
        WireTranslationSession livePause = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> pausedFrames = livePause.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunPaused(runKey, "op", "maintenance", Instant.now())), 1L);
        assertEquals(List.of("message_start", "message_delta", "message_stop"),
                pausedFrames.stream().map(WireFrame::event).toList());
        assertEquals("end_turn",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(pausedFrames.get(1).data()), "delta"), "stop_reason"));

        // M2: replayed run.paused emits end_turn when run is still paused.
        WireTranslationSession replayPause = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> replayedPaused = replayPause.onReplayedJournal(
                new JournalEvent(runKey, 1L, "run.paused", null, JsonMaps.empty(), Instant.now()), 1L);
        assertEquals(List.of("message_start", "message_delta", "message_stop"),
                replayedPaused.stream().map(WireFrame::event).toList());
        assertEquals("end_turn",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(replayedPaused.get(1).data()), "delta"), "stop_reason"));

        // 3. M3: stale latestStopReason=LENGTH resets on DraftReset so retry emits end_turn.
        WireTranslationSession resetSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        AssistantMessage partial = new AssistantMessage(
                List.of(), ModelApi.ANTHROPIC_MESSAGES, "anthropic", "claude-3-7-sonnet",
                null, Usage.ZERO, StopReason.LENGTH, null, Instant.now(), Duration.ZERO);
        List<WireFrame> resetFrames = new ArrayList<>();
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 1L,
                new AgentEvent.MessageDelta(runKey, "a1", new AssistantMessageEvent.Done(StopReason.LENGTH, partial))), 0L));
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 2L,
                new AgentEvent.DraftReset(runKey, "a1", "a2", "retry")), 1L));
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 3L,
                new AgentEvent.MessageDelta(runKey, "a2", new AssistantMessageEvent.TextDelta(0, "ok", partial))), 1L));
        resetFrames.addAll(resetSession.onComplete(new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));
        WireFrame deltaFrame = resetFrames.stream()
                .filter(f -> "message_delta".equals(f.event())).findFirst().orElseThrow();
        assertEquals("end_turn",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(deltaFrame.data()), "delta"), "stop_reason"));
    }

    /** Verifies null/blank request parse returns HTTP 400 and multi-wait/cross-wait replay + live race guards. */
    @Test
    void verifiesNullParseHttp400AndMultiWaitCrossWaitReplay() {
        AnthropicMessagesProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> AnthropicMessagesRequest.parse(null, CODEC)).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> AnthropicMessagesRequest.parse("  ", CODEC)).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> adapter.requestConverter().parse(null)).errorCode());

        RunKey runKey = RunKey.of(SessionKey.of("sess-ant-mw"), "run-ant-mw");
        ModelRef model = ModelRef.mock("claude-3-7-sonnet");
        SuspensionBatch batch2 = new SuspensionBatch(
                "b2", runKey, 2L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-2", 0, "int-2",
                        new ApprovalRequest("tc-2", "deploy", JsonMaps.empty(), "Approve"),
                        null, ItemState.PENDING, null, null, null, null)),
                Instant.now(), null);
        StoredRun suspendedRun = new StoredRun(
                runKey, RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, 2L, null, "e1", null,
                RunProfileSnapshot.fromProfile(
                        RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO,
                null, null, null, null, 0, null, null, null, Instant.now(), Instant.now(), null);
        WireHistoryLookup multiWaitLookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return Optional.empty();
            }

            @Override
            public Optional<StoredRun> findRun() {
                return Optional.of(suspendedRun);
            }

            @Override
            public Optional<SuspensionBatch> findOpenSuspension() {
                return Optional.of(batch2);
            }

            @Override
            public long journalHighWatermark() {
                return 6L;
            }
        };

        WireTranslationSession replay = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 1L, "suspension.opened", null,
                        JsonMaps.of("batchId", "b1"), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.suspended", null,
                        JsonMaps.of("batchId", "b1"), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 3L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 4L, "run.paused", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 5L, "suspension.opened", null,
                        JsonMaps.of("batchId", "b2"), Instant.now()), 1L).isEmpty());
        List<WireFrame> terminal = replay.onReplayedJournal(
                new JournalEvent(runKey, 6L, "run.suspended", null,
                        JsonMaps.of("batchId", "b2"), Instant.now()), 1L);
        assertEquals(List.of("message_start", "message_delta", "message_stop"),
                terminal.stream().map(WireFrame::event).toList());
        assertEquals("tool_use",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(terminal.get(1).data()), "delta"), "stop_reason"));

        // Live race guard: stale RunSuspended(b1) / RunPaused must NOT terminate stream.
        WireTranslationSession liveRace = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        assertTrue(liveRace.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunSuspended(runKey, "b1", 0)), 2L).isEmpty());
        assertTrue(liveRace.onLiveEvent(
                live(runKey, 2L, new AgentEvent.RunPaused(runKey, "op", "old", Instant.now())), 3L).isEmpty());
        List<WireFrame> liveB2 = liveRace.onLiveEvent(
                live(runKey, 3L, new AgentEvent.RunSuspended(runKey, "b2", 1)), 6L);
        assertEquals("message_stop", liveB2.getLast().event());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return assertInstanceOf(Map.class, value);
    }

    /** Wraps one {@link AgentEvent} into a live envelope for session unit tests. */
    private static LiveRunEvent live(RunKey runKey, long sequence, AgentEvent event) {
        return new LiveRunEvent(runKey, 1L, sequence, null, event);
    }

    /** Serializes {@link WireFrame} values to raw HTTP SSE text matching transport bridge output. */
    private static String renderSse(List<WireFrame> frames) {
        StringBuilder out = new StringBuilder();
        for (WireFrame frame : frames) {
            switch (frame.kind()) {
                case NAMED_EVENT -> out.append("event: ").append(frame.event()).append('\n')
                        .append("data: ").append(frame.data()).append("\n\n");
                case DATA, RAW_DATA -> out.append("data: ").append(frame.data()).append("\n\n");
                case COMMENT -> out.append(": ").append(frame.data()).append("\n\n");
                default -> throw new IllegalStateException("Unexpected frame kind: " + frame.kind());
            }
        }
        return out.toString();
    }
}
