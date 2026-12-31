/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.gemini;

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
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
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
import io.github.kongweiguang.ja.ai.provider.google.GoogleGeminiProvider;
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
 * Unit and MockWebServer round-trip tests verifying Google Gemini GenerateContent request
 * conversion, non-streaming response encoding, error mapping, strict terminal-only
 * {@code finishReason} framing, and full fidelity against {@link GoogleGeminiProvider}.
 *
 * @author kongweiguang
 */
class GeminiProtocolAdapterTest {
    private static final JsonCodec CODEC = new JacksonJsonCodec();
    private static final CredentialResolver CREDENTIALS = id -> Optional.of("test-key");

    /** Verifies stable protocol identity, media types, headers, and non-streaming support. */
    @Test
    void protocolMetadataAndHeaders() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter();
        assertEquals("google-gemini", adapter.protocolId());
        assertEquals("text/event-stream; charset=utf-8", adapter.contentType(true));
        assertEquals("application/json", adapter.contentType(false));
        assertEquals("no-cache", adapter.responseHeaders(true).get("Cache-Control"));
        assertTrue(adapter.responseHeaders(false).isEmpty());
        assertTrue(adapter.supportsNonStreaming());
    }

    /** Verifies inbound parsing and conversion of inline media, systemInstruction, and generationConfig. */
    @Test
    void parsesAndConvertsInboundRequestWithInlineDataAndGenerationConfig() {
        String imgB64 = Base64.getEncoder().encodeToString("jpeg-bytes".getBytes(StandardCharsets.UTF_8));
        String pdfB64 = Base64.getEncoder().encodeToString("%PDF-1.4".getBytes(StandardCharsets.UTF_8));
        String json = """
                {
                  "systemInstruction": {
                    "parts": [{"text": "You are precise."}]
                  },
                  "generationConfig": {
                    "temperature": 0.25,
                    "maxOutputTokens": 1024,
                    "topP": 0.85,
                    "stopSequences": ["STOP_HERE"],
                    "responseMimeType": "application/json",
                    "responseSchema": {"type": "object"},
                    "thinkingConfig": {"thinkingBudget": 2048, "includeThoughts": true}
                  },
                  "contents": [
                    {
                      "role": "user",
                      "parts": [
                        {"text": "Summarize these"},
                        {"inlineData": {"mimeType": "image/jpeg", "data": "%s"}},
                        {"inlineData": {"mimeType": "application/pdf", "data": "%s"}}
                      ]
                    }
                  ]
                }
                """.formatted(imgB64, pdfB64);

        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        GeminiGenerateRequest parsed = adapter.requestConverter().parse(json);
        assertEquals("You are precise.", parsed.systemInstruction());
        assertEquals(1024, parsed.generationConfig().maxOutputTokens());
        assertEquals(List.of("STOP_HERE"), parsed.generationConfig().stopSequences());
        assertEquals("application/json", parsed.generationConfig().responseMimeType());

        RunRequest<String> runRequest = adapter.requestConverter().toRunRequest(parsed);
        assertEquals(3, runRequest.message().content().size());
        assertEquals("Summarize these",
                assertInstanceOf(TextContent.class, runRequest.message().content().get(0)).text());
        ImageContent img = assertInstanceOf(ImageContent.class, runRequest.message().content().get(1));
        assertEquals("image/jpeg", img.mimeType());
        DocumentContent pdf = assertInstanceOf(DocumentContent.class, runRequest.message().content().get(2));
        assertEquals("application/pdf", pdf.mimeType());
        assertEquals("document.pdf", pdf.fileName());

        assertEquals(0.25, runRequest.options().temperature());
        assertEquals(1024, runRequest.options().maxTokens());
        assertEquals(ThinkingLevel.LOW, runRequest.options().thinkingLevel());
        assertEquals("You are precise.", runRequest.options().metadata().get("system_prompt"));
        assertEquals("application/json", runRequest.options().metadata().get("response_mime_type"));
    }

    /** Verifies SSRF protection rejects remote {@code fileData} URIs and enforces maxInlineBytes. */
    @Test
    void rejectsRemoteFileDataAndOversizedInlinePayload() {
        GeminiProtocolAdapter defaultAdapter = new GeminiProtocolAdapter(CODEC);
        String remoteJson = """
                {
                  "contents": [
                    {
                      "role": "user",
                      "parts": [
                        {"fileData": {"mimeType": "image/png", "fileUri": "https://169.254.169.254/latest"}}
                      ]
                    }
                  ]
                }
                """;
        JaException remoteError = assertThrows(
                JaException.class, () -> defaultAdapter.requestConverter().toRunRequest(remoteJson));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, remoteError.errorCode());

        GeminiProtocolAdapter tinyAdapter = new GeminiProtocolAdapter(
                CODEC, new ProtocolMediaPolicy(false, 4L));
        String bigB64 = Base64.getEncoder().encodeToString("0123456789".getBytes(StandardCharsets.UTF_8));
        String bigJson = """
                {
                  "contents": [
                    {
                      "role": "user",
                      "parts": [
                        {"inlineData": {"mimeType": "image/png", "data": "%s"}}
                      ]
                    }
                  ]
                }
                """.formatted(bigB64);
        JaException sizeError = assertThrows(
                JaException.class, () -> tinyAdapter.requestConverter().toRunRequest(bigJson));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, sizeError.errorCode());
    }

    /** Verifies non-streaming Gemini GenerateContentResponse JSON encoding. */
    @Test
    void encodesNonStreamingGenerateContentResponse() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-g1"), "run-g1");
        ToolCall call = ToolCall.of("call-1", "search", JsonMaps.of("q", "ja"))
                .withThoughtSignature("ts-call-1");
        Usage usage = new Usage(100L, 20L, 40L, 0L, 15L, 135L);
        AssistantMessage message = new AssistantMessage(
                List.of(
                        new ThinkingContent("Reasoning", "sig-1", false),
                        TextContent.of("Answer"),
                        call),
                ModelApi.GOOGLE_GEMINI,
                "google",
                "gemini-2.5-pro",
                "resp-upstream",
                usage,
                StopReason.TOOL_USE,
                null,
                Instant.now(),
                Duration.ofMillis(90));
        AgentResult<String> result = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                message,
                "Answer",
                usage,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(90),
                null,
                "completed");

        Map<String, Object> root = CODEC.parseObject(
                adapter.encodeResponse(result, ProtocolResponseOptions.defaults()));
        assertEquals("run-g1", JsonMaps.getString(root, "responseId"));
        assertEquals("gemini-2.5-pro", JsonMaps.getString(root, "modelVersion"));
        Map<String, Object> candidate = asMap(JsonMaps.getList(root, "candidates").get(0));
        assertEquals(0, JsonMaps.getInt(candidate, "index"));
        assertEquals("STOP", JsonMaps.getString(candidate, "finishReason"));

        List<Object> parts = JsonMaps.getList(JsonMaps.getObject(candidate, "content"), "parts");
        assertEquals(3, parts.size());
        Map<String, Object> thought = asMap(parts.get(0));
        assertEquals(Boolean.TRUE, JsonMaps.getBoolean(thought, "thought"));
        assertEquals("Reasoning", JsonMaps.getString(thought, "text"));
        assertEquals("sig-1", JsonMaps.getString(thought, "thoughtSignature"));

        Map<String, Object> text = asMap(parts.get(1));
        assertEquals("Answer", JsonMaps.getString(text, "text"));

        Map<String, Object> fnPart = asMap(parts.get(2));
        assertEquals("ts-call-1", JsonMaps.getString(fnPart, "thoughtSignature"));
        assertEquals("search", JsonMaps.getString(JsonMaps.getObject(fnPart, "functionCall"), "name"));
        assertEquals("ja", JsonMaps.getString(JsonMaps.getObject(JsonMaps.getObject(fnPart, "functionCall"), "args"), "q"));

        Map<String, Object> usageMeta = JsonMaps.getObject(root, "usageMetadata");
        assertEquals(100, JsonMaps.getInt(usageMeta, "promptTokenCount"));
        assertEquals(20, JsonMaps.getInt(usageMeta, "candidatesTokenCount"));
        assertEquals(135, JsonMaps.getInt(usageMeta, "totalTokenCount"));
        assertEquals(15, JsonMaps.getInt(usageMeta, "thoughtsTokenCount"));
        assertEquals(40, JsonMaps.getInt(usageMeta, "cachedContentTokenCount"));
    }

    /** Verifies error encoding emits Google RPC status structure with secret redaction. */
    @Test
    void encodesRedactedGoogleRpcError() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        Map<String, Object> rateLimit = CODEC.parseObject(
                adapter.encodeError(JaException.rateLimited("Quota hit api_key=sk-secret999", 429, null)));
        Map<String, Object> err = JsonMaps.getObject(rateLimit, "error");
        assertEquals(429, JsonMaps.getInt(err, "code"));
        assertEquals("RESOURCE_EXHAUSTED", JsonMaps.getString(err, "status"));
        assertFalse(JsonMaps.getString(err, "message").contains("sk-secret999"));

        Map<String, Object> invalid = CODEC.parseObject(
                adapter.encodeError(JaException.invalidArgument("bad request")));
        assertEquals(400, JsonMaps.getInt(JsonMaps.getObject(invalid, "error"), "code"));
        assertEquals("INVALID_ARGUMENT", JsonMaps.getString(JsonMaps.getObject(invalid, "error"), "status"));
    }

    /** Verifies unnamed DATA framing, comment keep-alive, and terminal-only {@code finishReason}. */
    @Test
    void streamSessionEmitsUnnamedDataAndTerminalOnlyFinishReason() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-g2"), "run-g2");
        WireTranslationSession session = adapter
                .streamTranslator(ProtocolStreamOptions.builder()
                        .modelId("gemini-2.5-flash")
                        .includeReasoning(false)
                        .build())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));

        List<WireFrame> heartbeat = session.onHeartbeat();
        assertEquals(1, heartbeat.size());
        assertEquals(WireFrame.Kind.COMMENT, heartbeat.get(0).kind());
        assertEquals("keep-alive", heartbeat.get(0).data());

        AssistantMessage partial = new AssistantMessage(
                List.of(),
                ModelApi.GOOGLE_GEMINI,
                "google",
                "gemini-2.5-flash",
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
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Part 1", partial))),
                0L));
        frames.addAll(session.onLiveEvent(
                live(runKey, 3L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Part 2", partial))),
                0L));
        frames.addAll(session.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));

        assertEquals(3, frames.size());
        for (int index = 0; index < frames.size(); index++) {
            WireFrame frame = frames.get(index);
            assertEquals(WireFrame.Kind.DATA, frame.kind());
            assertNull(frame.event());
            assertFalse(frame.data().contains("[DONE]"));
            Map<String, Object> parsed = CODEC.parseObject(frame.data());
            Map<String, Object> candidate = asMap(JsonMaps.getList(parsed, "candidates").get(0));
            if (index < frames.size() - 1) {
                assertFalse(candidate.containsKey("finishReason"),
                        "Intermediate chunk must not contain finishReason");
            } else {
                assertEquals("STOP", JsonMaps.getString(candidate, "finishReason"));
                assertTrue(parsed.containsKey("usageMetadata"));
            }
        }
    }

    /**
     * Full MockWebServer round-trip proving SSE frames emitted by {@link GeminiStreamSession}
     * decode cleanly via {@link GoogleGeminiProvider} with exact thinking, thoughtSignature, text,
     * functionCall, usageMetadata, and finishReason fidelity.
     */
    @Test
    void roundTripsStreamingSseThroughGoogleGeminiProvider() throws Exception {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-gem-rt"), "run-gem-rt");
        WireTranslationSession session = adapter
                .streamTranslator(ProtocolStreamOptions.builder()
                        .modelId("gemini-2.5-pro")
                        .includeReasoning(true)
                        .includeUsage(true)
                        .build())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));

        ToolCall lookupCall = ToolCall.of(
                "call-g1",
                "lookup",
                JsonMaps.of("id", 42))
                .withThoughtSignature("ts-call-1");
        Usage usage = new Usage(100L, 25L, 40L, 0L, 12L, 137L);
        ThinkingContent signedThought = new ThinkingContent("Think deep", "sig-gem-1", false);
        AssistantMessage partialThought = new AssistantMessage(
                List.of(signedThought),
                ModelApi.GOOGLE_GEMINI,
                "google",
                "gemini-2.5-pro",
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ZERO);
        AssistantMessage finalAssistant = new AssistantMessage(
                List.of(signedThought, TextContent.of("Hello Gemini"), lookupCall),
                ModelApi.GOOGLE_GEMINI,
                "google",
                "gemini-2.5-pro",
                "run-gem-rt",
                usage,
                StopReason.TOOL_USE,
                null,
                Instant.now(),
                Duration.ofMillis(70));
        AgentResult<String> result = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                finalAssistant,
                "Hello Gemini",
                usage,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(70),
                null,
                "completed");

        List<WireFrame> emitted = new ArrayList<>();
        emitted.addAll(session.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunStarted(runKey, "default")), 1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 2L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "Think ", partialThought))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 3L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "deep", partialThought))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 4L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ThinkingEnd(0, "Think deep", partialThought))),
                1L));
        emitted.addAll(session.onHeartbeat());
        emitted.addAll(session.onLiveEvent(
                live(runKey, 5L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Hello ", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 6L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Gemini", finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 7L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.ToolCallEnd(2, lookupCall, finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 8L, new AgentEvent.MessageDelta(
                        runKey, "att-1", new AssistantMessageEvent.Done(StopReason.TOOL_USE, finalAssistant))),
                1L));
        emitted.addAll(session.onLiveEvent(
                live(runKey, 9L, new AgentEvent.RunCompleted(runKey, result)), 2L));
        emitted.addAll(session.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));

        String sseBody = renderSse(emitted);
        assertFalse(sseBody.contains("event:"));
        assertFalse(sseBody.contains("[DONE]"));

        try (MockWebServer server = new MockWebServer();
                OkHttpTransport transport = new OkHttpTransport()) {
            server.start();
            server.enqueue(new MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", adapter.contentType(true))
                    .setBody(sseBody));

            GoogleGeminiProvider provider = new GoogleGeminiProvider(
                    transport, CODEC, CREDENTIALS, RetryPolicy.none());
            ModelRef model = ModelRef.gemini(
                    "gemini-2.5-pro", server.url("/").uri(), "GEMINI_API_KEY");
            CompletionRequest request = CompletionRequest.builder()
                    .model(model)
                    .addMessage(UserMessage.text("Look up 42"))
                    .build();

            EventStream<AssistantMessageEvent, AssistantMessage> stream =
                    provider.stream(request, CancellationToken.none());
            AssistantMessage decoded = stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertEquals("run-gem-rt", decoded.responseId());
            assertEquals("Think deep", decoded.thinking());
            ThinkingContent decodedThinking = assertInstanceOf(ThinkingContent.class, decoded.content().get(0));
            assertEquals("sig-gem-1", decodedThinking.thinkingSignature());
            assertEquals("Hello Gemini", decoded.text());
            assertEquals(1, decoded.toolCalls().size());
            ToolCall decodedCall = decoded.toolCalls().get(0);
            assertEquals("call-g1", decodedCall.id());
            assertEquals("lookup", decodedCall.name());
            assertEquals(42, JsonMaps.getInt(decodedCall.arguments(), "id"));
            assertEquals("ts-call-1", decodedCall.thoughtSignature());
            assertEquals(StopReason.TOOL_USE, decoded.stopReason());
            assertEquals(100L, decoded.usage().inputTokens());
            assertEquals(25L, decoded.usage().outputTokens());
            assertEquals(40L, decoded.usage().cacheReadTokens());
            assertEquals(12L, decoded.usage().reasoningTokens());
            assertEquals(137L, decoded.usage().totalTokens());
        }
    }

    /** Verifies Gemini dynamic thinkingBudget -1, StopReason.ERROR -> OTHER, thoughtSignature round-trip, multi-turn usage sum, replay hydration, outcome_unknown, and pure functionResponse rejection. */
    @Test
    void verifiesDynamicThinkingBudgetStopReasonUsageAccumulationReplayAndContinuationRejection() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-gem-h"), "run-gem-h");
        ModelRef model = ModelRef.mock("gemini-2.5-pro");

        // 1. Gemini 2.5 dynamic thinkingBudget == -1 is allowed; < -1 is rejected.
        String dynamicBudgetJson = """
                {
                  "generationConfig": {"thinkingConfig": {"thinkingBudget": -1, "includeThoughts": true}},
                  "contents": [{"role": "user", "parts": [{"text": "Reason dynamically"}]}]
                }
                """;
        RunRequest<String> dynamicReq = adapter.requestConverter().toRunRequest(dynamicBudgetJson);
        assertEquals(ThinkingLevel.MEDIUM, dynamicReq.options().thinkingLevel());
        assertThrows(JaException.class, () -> new GeminiGenerateRequest.ThinkingConfig(-2, true));

        // 2. StopReason.ERROR maps to "OTHER" (not "SAFETY").
        assertEquals("OTHER", GeminiProtocolAdapter.mapFinishReason(StopReason.ERROR));

        // 3. thoughtSignature-only part contains "text": "" so it round-trips through GeminiGenerateRequest.
        WireTranslationSession sigSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        AssistantMessage partialThought = new AssistantMessage(
                List.of(new ThinkingContent("deep", "sig-rt", false)),
                ModelApi.GOOGLE_GEMINI, "google", "gemini-2.5-pro", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ZERO);
        List<WireFrame> sigFrames = sigSession.onLiveEvent(
                live(runKey, 1L, new AgentEvent.MessageDelta(
                        runKey, "a1", new AssistantMessageEvent.ThinkingEnd(0, "deep", partialThought))), 0L);
        Map<String, Object> sigPart = asMap(JsonMaps.getList(JsonMaps.getObject(
                asMap(JsonMaps.getList(CODEC.parseObject(sigFrames.get(0).data()), "candidates").get(0)),
                "content"), "parts").get(0));
        assertEquals("", JsonMaps.getString(sigPart, "text"));
        assertEquals("sig-rt", JsonMaps.getString(sigPart, "thoughtSignature"));
        Map<String, Object> roundTripReq = JsonMaps.of(
                "contents", List.of(JsonMaps.of(
                        "role", "model",
                        "parts", List.of(sigPart))));
        GeminiGenerateRequest parsedRoundTrip = GeminiGenerateRequest.fromJson(roundTripReq);
        assertEquals(1, parsedRoundTrip.contents().size());

        // 4. Multi-turn usage accumulates via plus(...) instead of overwriting.
        WireTranslationSession usageSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        usageSession.onLiveEvent(live(runKey, 1L, new AgentEvent.ModelCallEnded(
                runKey, 0, "a1", model, "turn", new Usage(10, 5, 0, 0, 2, 15),
                Duration.ofMillis(10), null, null)), 1L);
        usageSession.onLiveEvent(live(runKey, 2L, new AgentEvent.ModelCallEnded(
                runKey, 1, "a2", model, "turn", new Usage(25, 15, 0, 0, 3, 40),
                Duration.ofMillis(10), null, null)), 2L);
        List<WireFrame> finalFrames = usageSession.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true));
        Map<String, Object> usageMeta = JsonMaps.getObject(CODEC.parseObject(finalFrames.get(0).data()), "usageMetadata");
        assertEquals(35, JsonMaps.getInt(usageMeta, "promptTokenCount"));
        assertEquals(20, JsonMaps.getInt(usageMeta, "candidatesTokenCount"));
        assertEquals(55, JsonMaps.getInt(usageMeta, "totalTokenCount"));

        // 5. Journal replay hydration via WireHistoryLookup + flat run.failed + RunOutcomeUnknown.
        Usage storedUsage = new Usage(60, 30, 0, 0, 5, 90);
        AssistantMessage persisted = new AssistantMessage(
                List.of(TextContent.of("Hydrated Gemini text")),
                ModelApi.GOOGLE_GEMINI, "google", "gemini-2.5-pro", null,
                storedUsage, StopReason.STOP, null, Instant.now(), Duration.ofMillis(5));
        StoredRun storedRun = new StoredRun(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 1L, null, "e1", "e2",
                RunProfileSnapshot.fromProfile(RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO.withConsumed(1, 0, storedUsage),
                null, null, null, null, 0, null, null, null, Instant.now(), Instant.now(), Instant.now());
        WireHistoryLookup lookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "e2".equals(entryId) ? Optional.of(persisted) : Optional.empty();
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
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("Hydrated Gemini text")));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("\"totalTokenCount\":90")));

        WireTranslationSession unknownSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> unknownFrames = unknownSession.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunOutcomeUnknown(runKey, "b-u", List.of("tc-1"))), 1L);
        assertEquals("ABORTED",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(unknownFrames.get(0).data()), "error"), "status"));

        // 6. Non-streaming encodeResponse throws on FAILED run.
        AgentResult<String> failedResult = new AgentResult<>(
                runKey, RunState.FAILED, null, null, Usage.ZERO, RunAccounting.ZERO, 1,
                Duration.ofMillis(5), JaException.providerError("upstream", false, 502, null), "failed");
        assertEquals(JaErrorCode.PROVIDER_ERROR,
                assertThrows(JaException.class,
                        () -> adapter.encodeResponse(failedResult, ProtocolResponseOptions.defaults()))
                        .errorCode());

        // 7. Stateless request ending with pure functionResponse continuation fails with INVALID_ARGUMENT.
        String pureFnResp = """
                {
                  "contents": [
                    {"role": "user", "parts": [{"text": "Run lookup"}]},
                    {"role": "model", "parts": [{"functionCall": {"name": "lookup", "args": {}}}]},
                    {"role": "user", "parts": [{"functionResponse": {"name": "lookup", "response": {"ok": true}}}]}
                  ]
                }
                """;
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class,
                        () -> adapter.requestConverter().toRunRequest(pureFnResp)).errorCode());
    }

    /** Verifies resumed-run replay, stale stop-reason reset, and redacted thinking filtering. */
    @Test
    void verifiesResumedReplayStaleStopReasonAndRedactedThinkingFiltering() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-gem-m"), "run-gem-m");
        ModelRef model = ModelRef.mock("gemini-2.5-pro");

        // 1. M1: cursor-0 replay of run.suspended -> run.resumed -> message.end -> run.completed.
        AssistantMessage resumedMsg = new AssistantMessage(
                List.of(TextContent.of("Gemini resumed final")),
                ModelApi.GOOGLE_GEMINI, "google", "gemini-2.5-pro", null,
                new Usage(25L, 12L, 0L, 0L, 0L, 37L), StopReason.STOP, null,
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
                new JournalEvent(runKey, 1L, "run.suspended", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 3L, "message.end", "e-final", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 4L, "run.completed", null, JsonMaps.empty(), Instant.now()), 1L));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("Gemini resumed final")));
        Map<String, Object> terminalChunk = CODEC.parseObject(replayed.getLast().data());
        assertEquals("STOP",
                JsonMaps.getString(asMap(JsonMaps.getList(terminalChunk, "candidates").get(0)), "finishReason"));

        // 2. M3: stale latestStopReason=LENGTH resets on DraftReset -> emits "STOP".
        WireTranslationSession resetSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        AssistantMessage partial = new AssistantMessage(
                List.of(), ModelApi.GOOGLE_GEMINI, "google", "gemini-2.5-pro", null,
                Usage.ZERO, StopReason.LENGTH, null, Instant.now(), Duration.ZERO);
        resetSession.onLiveEvent(live(runKey, 1L,
                new AgentEvent.MessageDelta(runKey, "a1", new AssistantMessageEvent.Done(StopReason.LENGTH, partial))), 0L);
        resetSession.onLiveEvent(live(runKey, 2L,
                new AgentEvent.DraftReset(runKey, "a1", "a2", "retry")), 1L);
        resetSession.onLiveEvent(live(runKey, 3L,
                new AgentEvent.MessageDelta(runKey, "a2", new AssistantMessageEvent.TextDelta(0, "ok", partial))), 1L);
        List<WireFrame> finalFrames = resetSession.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true));
        Map<String, Object> finalCand = asMap(JsonMaps.getList(CODEC.parseObject(finalFrames.get(0).data()), "candidates").get(0));
        assertEquals("STOP", JsonMaps.getString(finalCand, "finishReason"));

        // 3. M10: redacted thinking filtered out of encodeResponse parts.
        AssistantMessage redactedMsg = new AssistantMessage(
                List.of(
                        new ThinkingContent("SECRET_REDACTED", "opaque", true),
                        TextContent.of("Visible")),
                ModelApi.GOOGLE_GEMINI, "google", "gemini-2.5-pro", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ZERO);
        AgentResult<String> redactedRes = new AgentResult<>(
                runKey, RunState.COMPLETED, redactedMsg, "Visible", Usage.ZERO,
                RunAccounting.ZERO, 1, Duration.ZERO, null, "completed");
        Map<String, Object> encoded = CODEC.parseObject(
                adapter.encodeResponse(redactedRes, ProtocolResponseOptions.defaults()));
        List<Object> parts = JsonMaps.getList(
                JsonMaps.getObject(asMap(JsonMaps.getList(encoded, "candidates").get(0)), "content"), "parts");
        assertEquals(1, parts.size());
        assertEquals("Visible", JsonMaps.getString(asMap(parts.get(0)), "text"));
    }

    /** Verifies null/blank request parse returns HTTP 400 and multi-wait/cross-wait replay + live race guards. */
    @Test
    void verifiesNullParseHttp400AndMultiWaitCrossWaitReplay() {
        GeminiProtocolAdapter adapter = new GeminiProtocolAdapter(CODEC);
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> GeminiGenerateRequest.parse(null, CODEC)).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> GeminiGenerateRequest.parse("  ", CODEC)).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> adapter.requestConverter().parse(null)).errorCode());

        RunKey runKey = RunKey.of(SessionKey.of("sess-gem-mw"), "run-gem-mw");
        ModelRef model = ModelRef.mock("gemini-2.5-pro");
        StoredRun completedRun = new StoredRun(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 2L, null, "e1", "e-final",
                RunProfileSnapshot.fromProfile(
                        RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO,
                null, null, null, null, 0, null, null, null, Instant.now(), Instant.now(), Instant.now());
        AssistantMessage finalMsg = new AssistantMessage(
                List.of(TextContent.of("Cross-wait final")),
                ModelApi.GOOGLE_GEMINI, "google", "gemini-2.5-pro", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ofMillis(5));
        WireHistoryLookup completedLookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "e-final".equals(entryId) ? Optional.of(finalMsg) : Optional.empty();
            }

            @Override
            public Optional<StoredRun> findRun() {
                return Optional.of(completedRun);
            }

            @Override
            public Optional<SuspensionBatch> findOpenSuspension() {
                return Optional.empty();
            }

            @Override
            public long journalHighWatermark() {
                return 5L;
            }
        };

        // PAUSED -> RESUMED -> SUSPENDED(b1) -> RESUMED -> COMPLETED must not terminate early.
        WireTranslationSession replay = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), completedLookup));
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 1L, "run.paused", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(runKey, 3L, "run.suspended", null,
                        JsonMaps.of("batchId", "b1"), Instant.now()), 1L).isEmpty());
        List<WireFrame> doneFrames = replay.onReplayedJournal(
                new JournalEvent(runKey, 5L, "run.completed", null, JsonMaps.empty(), Instant.now()), 1L);
        assertTrue(doneFrames.stream().anyMatch(f -> f.data().contains("Cross-wait final")));

        // Live race: stale live RunSuspended / RunPaused must NOT terminate when run already completed.
        WireTranslationSession liveRace = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), completedLookup));
        assertTrue(liveRace.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunPaused(runKey, "op", "old", Instant.now())), 1L).isEmpty());
        assertTrue(liveRace.onLiveEvent(
                live(runKey, 2L, new AgentEvent.RunSuspended(runKey, "b1", 0)), 3L).isEmpty());
        List<WireFrame> finalFrames = liveRace.onComplete(
                new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true));
        assertEquals(1, finalFrames.size());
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
