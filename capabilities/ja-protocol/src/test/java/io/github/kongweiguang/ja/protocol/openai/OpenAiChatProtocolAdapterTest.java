/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.openai;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompatibilityProfile;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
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
import io.github.kongweiguang.ja.ai.provider.OpenAiCompletionsProvider;
import io.github.kongweiguang.ja.ai.spi.Credentials;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolMediaGuard;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.Test;

/**
 * Unit and round-trip protocol tests for the core SPI and OpenAI Chat Completions adapter.
 *
 * @author kongweiguang
 */
class OpenAiChatProtocolAdapterTest {
    private static final JsonCodec CODEC = new JacksonJsonCodec();

    /** Verifies core option normalization, defensive copies, media policy, and error mapping. */
    @Test
    void validatesCoreOptionsPolicyRegistryAndErrorMapping() {
        Map<String, Object> mutable = new HashMap<>();
        mutable.put("tenant", "t1");
        ProtocolStreamOptions streamOpts = ProtocolStreamOptions.builder()
                .modelId("   ")
                .includeReasoning(false)
                .includeUsage(true)
                .emitToolResultsAsText(true)
                .attributes(mutable)
                .build();
        mutable.put("tenant", "mutated");
        assertNull(streamOpts.modelId());
        assertFalse(streamOpts.includeReasoning());
        assertTrue(streamOpts.includeUsage());
        assertTrue(streamOpts.emitToolResultsAsText());
        assertEquals("t1", streamOpts.attributes().get("tenant"));
        assertEquals(streamOpts, streamOpts.toBuilder().build());

        ProtocolResponseOptions respOpts = ProtocolResponseOptions.builder()
                .modelId("gpt-4o")
                .includeReasoning(false)
                .includeUsage(false)
                .attribute("trace", "abc")
                .build();
        assertEquals("gpt-4o", respOpts.modelId());
        assertFalse(respOpts.includeReasoning());
        assertFalse(respOpts.includeUsage());
        assertEquals("abc", respOpts.attributes().get("trace"));
        assertEquals(respOpts, respOpts.toBuilder().build());

        ProtocolMediaPolicy mediaDefaults = ProtocolMediaPolicy.defaults();
        assertFalse(mediaDefaults.allowRemoteMediaUrls());
        assertEquals(20L * 1024L * 1024L, mediaDefaults.maxInlineBytes());
        assertThrows(JaException.class, () -> new ProtocolMediaPolicy(false, 0L));

        assertEquals(400, ProtocolErrorPayload.from(JaException.invalidArgument("bad")).httpStatus());
        assertEquals(401, ProtocolErrorPayload.from(JaException.unauthorized("nope")).httpStatus());
        assertEquals(403, ProtocolErrorPayload.from(JaException.executionRejected("deny")).httpStatus());
        assertEquals(404, ProtocolErrorPayload.from(new SessionNotFoundException("s1")).httpStatus());
        assertEquals(409, ProtocolErrorPayload.from(new SessionConflictException("s1", "conflict")).httpStatus());
        assertEquals(409, ProtocolErrorPayload.from(new SessionBusyException("s1")).httpStatus());
        assertEquals(409, ProtocolErrorPayload.from(JaException.runAdmissionOutcomeUnknown("ambiguous")).httpStatus());
        assertEquals(413, ProtocolErrorPayload.from(JaException.requestTooLarge("huge", 413, null)).httpStatus());
        assertEquals(429, ProtocolErrorPayload.from(JaException.rateLimited("slow down", 429, null)).httpStatus());
        assertEquals(504, ProtocolErrorPayload.from(JaException.networkTimeout("timeout", null)).httpStatus());
        assertEquals(504, ProtocolErrorPayload.from(JaException.toolTimeout("tool timeout")).httpStatus());
        assertEquals(502, ProtocolErrorPayload.from(JaException.providerError("up", false, 502, null)).httpStatus());
        assertEquals(502, ProtocolErrorPayload.from(JaException.protocolError("bad wire")).httpStatus());
        assertEquals(500, ProtocolErrorPayload.from(new IllegalStateException("boom sk-secret123456")).httpStatus());
        assertFalse(ProtocolErrorPayload.from(new IllegalStateException("boom sk-secret123456"))
                .message().contains("sk-secret123456"));

        OpenAiChatProtocolAdapter openAi = new OpenAiChatProtocolAdapter(CODEC);
        ProtocolAdapterRegistry registry = ProtocolAdapterRegistry.builder()
                .register(openAi)
                .build();
        assertTrue(registry.find("OPENAI-CHAT").isPresent());
        assertEquals(openAi, registry.require("openai-chat"));
        assertEquals(List.of(openAi), registry.adapters());
        assertTrue(registry.protocolIds().contains("openai-chat"));
        assertThrows(JaException.class, () -> registry.require("missing"));

        // ProtocolAdapters.defaults(codec, mediaPolicy) wires the media policy into all 5 adapters.
        ProtocolMediaPolicy customPolicy = new ProtocolMediaPolicy(true, 128L);
        ProtocolAdapterRegistry allDefaults = ProtocolAdapters.defaults(CODEC, customPolicy);
        assertEquals(5, allDefaults.adapters().size());
        allDefaults.adapters().forEach(adapter -> {
            assertEquals("no-cache", adapter.responseHeaders(true).get("Cache-Control"));
            assertEquals("no", adapter.responseHeaders(true).get("X-Accel-Buffering"));
            assertTrue(adapter.responseHeaders(false).isEmpty());
        });

        // Null keys/values in stream/response options throw JaException.invalidArgument (not NPE).
        Map<String, Object> nullValMap = new HashMap<>();
        nullValMap.put("k", null);
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> new ProtocolStreamOptions(null, true, true, false, nullValMap))
                        .errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> ProtocolStreamOptions.builder().attribute("k", null))
                        .errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> new ProtocolResponseOptions(null, true, true, nullValMap))
                        .errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> ProtocolResponseOptions.builder().attribute(null, "v"))
                        .errorCode());
    }

    /** Verifies ProtocolMediaGuard Base64 OOM pre-check and baseline JDK InetAddress URL checks. */
    @Test
    void mediaGuardBlocksBase64OomAndLocalPrivateAddresses() {
        // Oversized base64 string rejected prior to decoding even with invalid chars beyond limit.
        String hugeInvalid = "!".repeat(64);
        JaException preCheck = assertThrows(
                JaException.class,
                () -> ProtocolMediaGuard.validateInlineBase64(hugeInvalid, 8L, "image"));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, preCheck.errorCode());

        // Whitespace stripped cleanly before size & decode checks; zero-byte payload rejected.
        String spaced = "  YQ== \n ";
        assertEquals("YQ==", ProtocolMediaGuard.validateInlineBase64(spaced, 4L, "image"));
        // Leading whitespace before data: URI must not corrupt MIME header parsing.
        ProtocolMediaGuard.ParsedDataUri leadingWs = ProtocolMediaGuard.parseBase64DataUri(
                "   data:image/png;base64,YQ==", null, ProtocolMediaPolicy.defaults(), "image");
        assertEquals("image/png", leadingWs.mimeType());
        assertEquals("YQ==", leadingWs.compactBase64());
        assertEquals(JaErrorCode.INVALID_ATTACHMENT,
                assertThrows(JaException.class,
                        () -> ProtocolMediaGuard.validateInlineBase64("====", 4L, "image"))
                        .errorCode());
        JaException nonBase64DataUri = assertThrows(JaException.class,
                () -> ProtocolMediaGuard.parseBase64DataUri(
                        "data:image/png,evil;base64,SGVsbG8=",
                        null,
                        ProtocolMediaPolicy.defaults(),
                        "image"));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, nonBase64DataUri.errorCode());
        assertEquals(400, nonBase64DataUri.httpStatus());

        ProtocolMediaPolicy remoteAllowed = new ProtocolMediaPolicy(true, 1024L);
        List<String> blockedUrls = List.of(
                "file:///etc/passwd",
                "ftp://example.com/a.png",
                "https://user:pass@example.com/a.png",
                "http://localhost/a.png",
                "http://localhost./a.png",
                "http://127.0.0.1/a.png",
                "http://169.254.169.254/latest/meta-data",
                "http://10.0.0.1/a.png",
                "http://172.16.0.1/a.png",
                "http://192.168.1.1/a.png",
                "http://0.0.0.0/a.png",
                "http://224.0.0.1/a.png",
                "http://[::1]/a.png",
                "http://[fe80::1]/a.png",
                "http://[::ffff:127.0.0.1]/a.png",
                "http://[::ffff:169.254.169.254]/a.png");
        for (String blocked : blockedUrls) {
            assertThrows(JaException.class,
                    () -> ProtocolMediaGuard.validateRemoteMediaUrl(blocked, remoteAllowed),
                    "Expected baseline media guard block for: " + blocked);
        }

        // Public hosts and public IPs succeed when remote media URLs are opted in.
        assertEquals("https://example.com/pic.png",
                ProtocolMediaGuard.validateRemoteMediaUrl("https://example.com/pic.png", remoteAllowed).toString());
        assertEquals("https://8.8.8.8/pic.png",
                ProtocolMediaGuard.validateRemoteMediaUrl("https://8.8.8.8/pic.png", remoteAllowed).toString());
    }

    /** Verifies stateless OpenAI requests ending with a tool result message fail with HTTP 400. */
    @Test
    void rejectsTrailingToolContinuationInStatelessRequest() {
        OpenAiChatRequestConverter converter = new OpenAiChatRequestConverter(CODEC);
        String trailingToolJson = """
                {
                  "messages": [
                    {"role": "user", "content": "Check weather"},
                    {"role": "assistant", "content": null, "tool_calls": [
                      {"id": "call_1", "type": "function", "function": {"name": "weather", "arguments": "{}"}}
                    ]},
                    {"role": "tool", "tool_call_id": "call_1", "content": "Sunny"}
                  ]
                }
                """;
        JaException rejected = assertThrows(JaException.class, () -> converter.toRunRequest(trailingToolJson));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, rejected.errorCode());
    }

    /** Verifies fast-model journal replay hydration, live MessageEnd backfill, multi-turn finish_reason, zero-arg ToolCallEnd, and error/unknown-outcome handling. */
    @Test
    void handlesJournalReplayHydrationMultiTurnFinishZeroArgToolAndNonCompletedResponses() {
        OpenAiChatProtocolAdapter adapter = new OpenAiChatProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-h"), "run-h");
        ModelRef model = ModelRef.mock("gpt-4.1");

        // 1. Journal replay hydration via WireHistoryLookup (message.end entryId + StoredRun usage).
        Usage runUsage = new Usage(50L, 20L, 0L, 0L, 0L, 70L);
        AssistantMessage persisted = new AssistantMessage(
                List.of(TextContent.of("Fast hydrated answer")),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                "gpt-4.1",
                null,
                runUsage,
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ofMillis(5));
        StoredRun storedRun = new StoredRun(
                runKey,
                RunState.COMPLETED,
                ExecutionPhase.FINALIZE_RUN,
                1L,
                null,
                "e-1",
                "e-2",
                RunProfileSnapshot.fromProfile(RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO.withConsumed(1, 0, runUsage),
                null,
                null,
                null,
                null,
                0,
                null,
                null,
                null,
                Instant.now(),
                Instant.now(),
                Instant.now());
        WireHistoryLookup lookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "e-2".equals(entryId) ? Optional.of(persisted) : Optional.empty();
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
        WireSessionContext replayCtx = new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), lookup);
        WireTranslationSession replaySession = adapter.streamTranslator(ProtocolStreamOptions.defaults()).open(replayCtx);
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(runKey, 1L, "message.end", "e-2", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.completed", null,
                        JsonMaps.of("terminalState", "COMPLETED"), Instant.now()), 1L));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("Fast hydrated answer")));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("\"total_tokens\":70")));
        assertEquals("[DONE]", replayed.getLast().data());

        // 2. Replayed run.failed with flat keys emits OpenAI error frame + [DONE], never "stop".
        WireTranslationSession failReplay = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> failFrames = failReplay.onReplayedJournal(
                new JournalEvent(runKey, 3L, "run.failed", null,
                        JsonMaps.builder()
                                .put("terminalState", "FAILED")
                                .put("errorCode", JaErrorCode.PROVIDER_ERROR.code())
                                .put("errorMessage", "Upstream 502")
                                .build(),
                        Instant.now()), 1L);
        assertEquals(2, failFrames.size());
        assertEquals("upstream_error",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(failFrames.get(0).data()), "error"), "type"));
        assertEquals("Upstream 502",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(failFrames.get(0).data()), "error"), "message"));
        assertEquals("[DONE]", failFrames.get(1).data());

        // 3. Replayed run.suspended with open ExternalCallRequest emits finish_reason = "tool_calls".
        SuspensionBatch extBatch = new SuspensionBatch(
                "b-ext", runKey, 1L, SuspensionState.OPEN,
                List.of(new SuspensionItem("i-1", 0, "int-1",
                        new ExternalCallRequest("tc-ext", "client_fn", JsonMaps.empty(), "", "exec-1", null),
                        null, ItemState.PENDING, null, null, null, null)),
                Instant.now(), null);
        WireHistoryLookup suspLookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return Optional.empty();
            }

            @Override
            public Optional<StoredRun> findRun() {
                return Optional.empty();
            }

            @Override
            public Optional<SuspensionBatch> findOpenSuspension() {
                return Optional.of(extBatch);
            }
        };
        WireTranslationSession suspSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), suspLookup));
        List<WireFrame> suspFrames = suspSession.onReplayedJournal(
                new JournalEvent(runKey, 1L, "run.suspended", null,
                        JsonMaps.of("batchId", "b-ext"), Instant.now()), 1L);
        Map<String, Object> suspChoice = asMap(JsonMaps.getList(CODEC.parseObject(suspFrames.get(0).data()), "choices").get(0));
        assertEquals("tool_calls", JsonMaps.getString(suspChoice, "finish_reason"));

        // 4. Multi-turn tool loop ending with final text emits finish_reason = "stop" (NOT "tool_calls"),
        //    zero-arg ToolCallEnd emits "{}", and live MessageEnd backfills when deltas were missed.
        WireTranslationSession multiTurn = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        AssistantMessage partial = emptyAssistant("gpt-4.1");
        List<WireFrame> mtFrames = new ArrayList<>();
        mtFrames.addAll(multiTurn.onLiveEvent(live(runKey, 1L, new AgentEvent.TurnStarted(runKey, 0, model)), 0L));
        mtFrames.addAll(multiTurn.onLiveEvent(live(runKey, 2L, new AgentEvent.MessageDelta(
                runKey, "a1", new AssistantMessageEvent.ToolCallStart(0, "tc-0", "ping", partial))), 0L));
        mtFrames.addAll(multiTurn.onLiveEvent(live(runKey, 3L, new AgentEvent.MessageDelta(
                runKey, "a1", new AssistantMessageEvent.ToolCallEnd(0, ToolCall.of("tc-0", "ping", JsonMaps.empty()), partial))), 0L));
        mtFrames.addAll(multiTurn.onLiveEvent(live(runKey, 4L, new AgentEvent.TurnStarted(runKey, 1, model)), 1L));
        mtFrames.addAll(multiTurn.onLiveEvent(live(runKey, 5L, new AgentEvent.MessageEnd(runKey, "a2", persisted)), 2L));
        AgentResult<String> doneResult = new AgentResult<>(
                runKey, RunState.COMPLETED, persisted, "Fast hydrated answer", runUsage,
                RunAccounting.ZERO, 2, Duration.ofMillis(10), null, "completed");
        mtFrames.addAll(multiTurn.onLiveEvent(live(runKey, 6L, new AgentEvent.RunCompleted(runKey, doneResult)), 3L));

        // Zero-arg ToolCallEnd emitted "{}" as arguments delta!
        Map<String, Object> zeroArgChunk = CODEC.parseObject(mtFrames.get(1).data());
        Map<String, Object> zeroArgCall = asMap(JsonMaps.getList(
                JsonMaps.getObject(asMap(JsonMaps.getList(zeroArgChunk, "choices").get(0)), "delta"),
                "tool_calls").get(0));
        assertEquals("{}", JsonMaps.getString(JsonMaps.getObject(zeroArgCall, "function"), "arguments"));
        // Live MessageEnd backfilled final text!
        assertTrue(mtFrames.stream().anyMatch(f -> f.data().contains("Fast hydrated answer")));
        // Final finish_reason is "stop" (NOT "tool_calls")!
        Map<String, Object> finalFinishChunk = CODEC.parseObject(mtFrames.get(mtFrames.size() - 3).data());
        assertEquals("stop",
                JsonMaps.getString(asMap(JsonMaps.getList(finalFinishChunk, "choices").get(0)), "finish_reason"));

        // 5. RunOutcomeUnknown emits OpenAI error + [DONE] (not "stop").
        WireTranslationSession unknownSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        List<WireFrame> unknownFrames = unknownSession.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunOutcomeUnknown(runKey, "batch-u", List.of("tc-1"))), 1L);
        assertEquals(2, unknownFrames.size());
        assertEquals("conflict_error",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(unknownFrames.get(0).data()), "error"), "type"));
        assertEquals("[DONE]", unknownFrames.get(1).data());

        // 6. Non-streaming encodeResponse throws failure for FAILED/CANCELLED instead of fabricating "stop".
        AgentResult<String> failedResult = new AgentResult<>(
                runKey, RunState.FAILED, null, null, Usage.ZERO, RunAccounting.ZERO, 1,
                Duration.ofMillis(5), JaException.providerError("upstream 502", false, 502, null), "failed");
        JaException thrown = assertThrows(
                JaException.class,
                () -> adapter.encodeResponse(failedResult, ProtocolResponseOptions.defaults()));
        assertEquals(JaErrorCode.PROVIDER_ERROR, thrown.errorCode());
    }

    /** Verifies inbound request parsing, inline data-URI images, and SSRF protection. */
    @Test
    void parsesAndConvertsOpenAiRequestWithMediaPolicyEnforcement() {
        String tinyPngBase64 = Base64.getEncoder().encodeToString("png-bytes".getBytes(StandardCharsets.UTF_8));
        String json = """
                {
                  "model": "gpt-4.1",
                  "stream": true,
                  "stream_options": {"include_usage": true},
                  "temperature": 0.4,
                  "max_tokens": 200,
                  "max_completion_tokens": 512,
                  "stop": ["END"],
                  "reasoning_effort": "high",
                  "user": "u-42",
                  "response_format": {"type": "json_object"},
                  "messages": [
                    {"role": "developer", "content": "Be brief."},
                    {"role": "assistant", "content": null, "tool_calls": [
                      {"id": "call_1", "type": "function", "function": {"name": "lookup", "arguments": "{}"}}
                    ]},
                    {"role": "tool", "tool_call_id": "call_1", "name": "lookup", "content": "ok"},
                    {"role": "user", "content": [
                      {"type": "text", "text": "Inspect this"},
                      {"type": "image_url", "image_url": {"url": "data:image/png;base64,%s", "detail": "high"}}
                    ]}
                  ]
                }
                """.formatted(tinyPngBase64);

        OpenAiChatRequestConverter converter = new OpenAiChatRequestConverter(CODEC);
        OpenAiChatRequest parsed = converter.parse(json);
        assertEquals("gpt-4.1", parsed.model());
        assertTrue(parsed.stream());
        assertTrue(parsed.includeUsage());
        assertEquals(0.4, parsed.temperature());
        assertEquals(512, parsed.maxTokens());
        assertEquals(List.of("END"), parsed.stop());
        assertEquals("high", parsed.reasoningEffort());
        assertEquals("u-42", parsed.user());
        assertNotNull(parsed.responseFormat());
        assertEquals(4, parsed.messages().size());

        RunRequest<String> runRequest = converter.toRunRequest(parsed);
        assertEquals(2, runRequest.message().content().size());
        assertEquals("Inspect this", assertInstanceOf(TextContent.class, runRequest.message().content().get(0)).text());
        ImageContent img = assertInstanceOf(ImageContent.class, runRequest.message().content().get(1));
        assertEquals("image/png", img.mimeType());
        assertEquals(tinyPngBase64, img.base64Data());
        assertEquals(0.4, runRequest.options().temperature());
        assertEquals(512, runRequest.options().maxTokens());
        assertEquals(ThinkingLevel.HIGH, runRequest.options().thinkingLevel());
        assertEquals("gpt-4.1", runRequest.options().metadata().get("openai.model"));
        assertEquals("u-42", runRequest.options().metadata().get("openai.user"));

        // Default fail-closed SSRF policy rejects remote http(s):// image URLs.
        String remoteUrlJson = """
                {
                  "messages": [
                    {"role": "user", "content": [
                      {"type": "image_url", "image_url": {"url": "https://example.com/pic.png"}}
                    ]}
                  ]
                }
                """;
        JaException remoteBlocked = assertThrows(JaException.class, () -> converter.toRunRequest(remoteUrlJson));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, remoteBlocked.errorCode());

        // Explicitly enabling remote media URLs allows https:// while STILL blocking file://.
        OpenAiChatRequestConverter permissive =
                new OpenAiChatRequestConverter(CODEC, new ProtocolMediaPolicy(true, 1024L));
        RunRequest<String> allowedRemote = permissive.toRunRequest(remoteUrlJson);
        assertEquals(1, allowedRemote.message().content().size());

        String fileUrlJson = """
                {
                  "messages": [
                    {"role": "user", "content": [
                      {"type": "image_url", "image_url": {"url": "file:///etc/passwd"}}
                    ]}
                  ]
                }
                """;
        JaException fileBlocked = assertThrows(JaException.class, () -> permissive.toRunRequest(fileUrlJson));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, fileBlocked.errorCode());

        // Inline payload exceeding maxInlineBytes fails with ATTACHMENT_TOO_LARGE (HTTP 413).
        OpenAiChatRequestConverter tinyCap =
                new OpenAiChatRequestConverter(CODEC, new ProtocolMediaPolicy(false, 4L));
        JaException tooLarge = assertThrows(JaException.class, () -> tinyCap.toRunRequest(parsed));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, tooLarge.errorCode());

        // Malformed client JSON maps to INVALID_ARGUMENT (HTTP 400).
        JaException badJson = assertThrows(JaException.class, () -> converter.parse("{broken"));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, badJson.errorCode());
    }

    /** Verifies non-streaming chat.completion response and redacted error envelope encoding. */
    @Test
    void encodesNonStreamingResponseAndRedactedErrors() {
        OpenAiChatProtocolAdapter adapter = new OpenAiChatProtocolAdapter(CODEC);
        assertEquals("openai-chat", adapter.protocolId());
        assertEquals("text/event-stream; charset=utf-8", adapter.contentType(true));
        assertEquals("application/json", adapter.contentType(false));
        assertTrue(adapter.supportsNonStreaming());

        RunKey runKey = RunKey.of(SessionKey.of("sess-1"), "run-99");
        Usage usage = new Usage(100L, 40L, 25L, 0L, 12L, 140L);
        ToolCall call = ToolCall.of("call_abc", "get_weather", JsonMaps.of("city", "Tokyo"));
        AssistantMessage message = new AssistantMessage(
                List.of(
                        ThinkingContent.of("Checking Tokyo weather"),
                        TextContent.of("Let me check."),
                        call),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                "gpt-4o",
                "resp-1",
                usage,
                StopReason.TOOL_USE,
                null,
                Instant.ofEpochSecond(1_700_000_000L),
                Duration.ofMillis(120));
        AgentResult<String> result = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                message,
                "Let me check.",
                usage,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(120),
                null,
                "completed");

        String encoded = adapter.encodeResponse(result, ProtocolResponseOptions.defaults());
        Map<String, Object> root = CODEC.parseObject(encoded);
        assertEquals("chatcmpl-run-99", JsonMaps.getString(root, "id"));
        assertEquals("chat.completion", JsonMaps.getString(root, "object"));
        assertEquals(1_700_000_000, JsonMaps.getInt(root, "created"));
        assertEquals("gpt-4o", JsonMaps.getString(root, "model"));
        Map<String, Object> choice = asMap(JsonMaps.getList(root, "choices").get(0));
        assertEquals("tool_calls", JsonMaps.getString(choice, "finish_reason"));
        Map<String, Object> msg = JsonMaps.getObject(choice, "message");
        assertEquals("assistant", JsonMaps.getString(msg, "role"));
        assertEquals("Let me check.", JsonMaps.getString(msg, "content"));
        assertEquals("Checking Tokyo weather", JsonMaps.getString(msg, "reasoning_content"));
        Map<String, Object> encodedCall = asMap(JsonMaps.getList(msg, "tool_calls").get(0));
        assertEquals("call_abc", JsonMaps.getString(encodedCall, "id"));
        assertEquals("function", JsonMaps.getString(encodedCall, "type"));
        assertEquals("get_weather", JsonMaps.getString(JsonMaps.getObject(encodedCall, "function"), "name"));
        assertEquals("{\"city\":\"Tokyo\"}", JsonMaps.getString(JsonMaps.getObject(encodedCall, "function"), "arguments"));
        Map<String, Object> encodedUsage = JsonMaps.getObject(root, "usage");
        assertEquals(100, JsonMaps.getInt(encodedUsage, "prompt_tokens"));
        assertEquals(40, JsonMaps.getInt(encodedUsage, "completion_tokens"));
        assertEquals(140, JsonMaps.getInt(encodedUsage, "total_tokens"));
        assertEquals(25, JsonMaps.getInt(JsonMaps.getObject(encodedUsage, "prompt_tokens_details"), "cached_tokens"));
        assertEquals(12, JsonMaps.getInt(JsonMaps.getObject(encodedUsage, "completion_tokens_details"), "reasoning_tokens"));

        String errorJson = adapter.encodeError(
                JaException.unauthorized("Invalid key Bearer secret-token-999"));
        Map<String, Object> errorRoot = CODEC.parseObject(errorJson);
        Map<String, Object> errObj = JsonMaps.getObject(errorRoot, "error");
        assertEquals("authentication_error", JsonMaps.getString(errObj, "type"));
        assertEquals(JaErrorCode.UNAUTHORIZED.code(), JsonMaps.getString(errObj, "code"));
        assertTrue(errObj.containsKey("param"));
        assertNull(errObj.get("param"));
        assertFalse(JsonMaps.getString(errObj, "message").contains("secret-token-999"));
    }

    /** Verifies first-chunk-only role, tool-call delta minimalism, heartbeat, error, and idempotency. */
    @Test
    void enforcesStreamingWireInvariants() {
        OpenAiChatProtocolAdapter adapter = new OpenAiChatProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-stream"), "run-stream-1");
        WireSessionContext ctx = new WireSessionContext(runKey, 1L, DeliveryCursor.START);
        WireTranslationSession session = adapter.streamTranslator(
                ProtocolStreamOptions.builder().modelId("gpt-4o").build()).open(ctx);

        AssistantMessage partial = emptyAssistant("gpt-4o");
        List<WireFrame> all = new ArrayList<>();
        all.addAll(session.onLiveEvent(live(runKey, 1L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.TextDelta(0, "Hi ", partial))), 0L));
        all.addAll(session.onLiveEvent(live(runKey, 2L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.TextDelta(0, "there", partial))), 0L));
        all.addAll(session.onLiveEvent(live(runKey, 3L, new AgentEvent.ToolExecutionEnd(
                runKey, "call-internal", "search", "exec-1", ToolResult.text("secret-internal"))), 1L));
        all.addAll(session.onHeartbeat());

        AgentResult<String> completedResult = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                new AssistantMessage(
                        List.of(TextContent.of("Hi there")),
                        ModelApi.OPENAI_COMPLETIONS,
                        "openai",
                        "gpt-4o",
                        null,
                        new Usage(10L, 5L, 2L, 0L, 0L, 15L),
                        StopReason.STOP,
                        null,
                        Instant.now(),
                        Duration.ofMillis(10)),
                "Hi there",
                new Usage(10L, 5L, 2L, 0L, 0L, 15L),
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(10),
                null,
                "completed");
        all.addAll(session.onLiveEvent(live(runKey, 4L, new AgentEvent.RunCompleted(runKey, completedResult)), 2L));
        // Duplicate completion callback must emit zero additional frames.
        assertTrue(session.onComplete(new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)).isEmpty());

        // Frame 0: first delta includes role="assistant".
        assertEquals(WireFrame.Kind.DATA, all.get(0).kind());
        assertNull(all.get(0).event());
        Map<String, Object> firstDelta = JsonMaps.getObject(
                asMap(JsonMaps.getList(CODEC.parseObject(all.get(0).data()), "choices").get(0)), "delta");
        assertEquals("assistant", JsonMaps.getString(firstDelta, "role"));
        assertEquals("Hi ", JsonMaps.getString(firstDelta, "content"));

        // Frame 1: subsequent delta omits role.
        Map<String, Object> secondDelta = JsonMaps.getObject(
                asMap(JsonMaps.getList(CODEC.parseObject(all.get(1).data()), "choices").get(0)), "delta");
        assertFalse(secondDelta.containsKey("role"));
        assertEquals("there", JsonMaps.getString(secondDelta, "content"));

        // ToolExecutionEnd was NOT emitted as text; frame 2 is the keep-alive comment.
        assertEquals(WireFrame.Kind.COMMENT, all.get(2).kind());
        assertEquals("keep-alive", all.get(2).data());

        // Frame 3: finish chunk; Frame 4: usage chunk with empty choices; Frame 5: raw [DONE].
        Map<String, Object> finishChunk = CODEC.parseObject(all.get(3).data());
        assertEquals("stop", JsonMaps.getString(asMap(JsonMaps.getList(finishChunk, "choices").get(0)), "finish_reason"));
        Map<String, Object> usageChunk = CODEC.parseObject(all.get(4).data());
        assertEquals(0, JsonMaps.getList(usageChunk, "choices").size());
        assertEquals(15, JsonMaps.getInt(JsonMaps.getObject(usageChunk, "usage"), "total_tokens"));
        assertEquals(WireFrame.Kind.RAW_DATA, all.get(5).kind());
        assertEquals("[DONE]", all.get(5).data());

        // Separate session verifying onError emits redacted OpenAI error + [DONE].
        WireTranslationSession errorSession = adapter.streamTranslator(ProtocolStreamOptions.defaults()).open(ctx);
        List<WireFrame> errFrames = errorSession.onError(
                JaException.providerError("Upstream failed with sk-live-99999", false, 502, null));
        assertEquals(2, errFrames.size());
        assertEquals(WireFrame.Kind.DATA, errFrames.get(0).kind());
        assertFalse(errFrames.get(0).data().contains("sk-live-99999"));
        assertEquals("upstream_error",
                JsonMaps.getString(JsonMaps.getObject(CODEC.parseObject(errFrames.get(0).data()), "error"), "type"));
        assertEquals(WireFrame.Kind.RAW_DATA, errFrames.get(1).kind());
        assertEquals("[DONE]", errFrames.get(1).data());
    }

    /**
     * End-to-end round-trip verification: feeds SSE produced by {@link OpenAiChatProtocolAdapter}
     * through OkHttp {@link MockWebServer} into {@code ja-ai}'s {@link OpenAiCompletionsProvider}
     * and asserts lossless decoding of thinking, text, parallel tool calls, stop reason, and usage.
     */
    @Test
    void roundTripsStreamingSseThroughOpenAiCompletionsProvider() throws Exception {
        OpenAiChatProtocolAdapter adapter = new OpenAiChatProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-rt"), "run-rt-1");
        WireSessionContext ctx = new WireSessionContext(runKey, 1L, DeliveryCursor.START);
        WireTranslationSession session = adapter.streamTranslator(
                ProtocolStreamOptions.builder()
                        .modelId("gpt-4o")
                        .includeReasoning(true)
                        .includeUsage(true)
                        .build()).open(ctx);

        AssistantMessage partial = emptyAssistant("gpt-4o");
        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onLiveEvent(live(runKey, 1L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "Plan: ", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 2L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ThinkingDelta(0, "call two tools.", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 3L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "Checking ", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 4L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.TextDelta(1, "now.", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 5L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ToolCallStart(2, "call_0", "weather", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 6L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ToolCallDelta(2, "{\"city\":", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 7L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ToolCallDelta(2, "\"Paris\"}", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 8L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ToolCallStart(3, "call_1", "clock", partial))), 0L));
        frames.addAll(session.onLiveEvent(live(runKey, 9L, new AgentEvent.MessageDelta(
                runKey, "att-1", new AssistantMessageEvent.ToolCallDelta(3, "{\"tz\":\"UTC\"}", partial))), 0L));

        Usage expectedUsage = new Usage(120L, 45L, 30L, 0L, 15L, 165L);
        AssistantMessage finalMsg = new AssistantMessage(
                List.of(
                        ThinkingContent.of("Plan: call two tools."),
                        TextContent.of("Checking now."),
                        ToolCall.of("call_0", "weather", JsonMaps.of("city", "Paris")),
                        ToolCall.of("call_1", "clock", JsonMaps.of("tz", "UTC"))),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                "gpt-4o",
                "chatcmpl-run-rt-1",
                expectedUsage,
                StopReason.TOOL_USE,
                null,
                Instant.now(),
                Duration.ofMillis(50));
        AgentResult<String> result = new AgentResult<>(
                runKey,
                RunState.COMPLETED,
                finalMsg,
                "Checking now.",
                expectedUsage,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(50),
                null,
                "completed");
        frames.addAll(session.onLiveEvent(live(runKey, 10L, new AgentEvent.RunCompleted(runKey, result)), 1L));
        frames.addAll(session.onComplete(new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));

        // Verify tool-call delta frames omit repeated id/type/name.
        Map<String, Object> toolDeltaChunk = CODEC.parseObject(frames.get(5).data());
        List<Object> toolDeltaArr = JsonMaps.getList(
                JsonMaps.getObject(asMap(JsonMaps.getList(toolDeltaChunk, "choices").get(0)), "delta"),
                "tool_calls");
        Map<String, Object> toolDeltaEntry = asMap(toolDeltaArr.get(0));
        assertEquals(0, JsonMaps.getInt(toolDeltaEntry, "index"));
        assertFalse(toolDeltaEntry.containsKey("id"));
        assertFalse(toolDeltaEntry.containsKey("type"));
        assertFalse(JsonMaps.getObject(toolDeltaEntry, "function").containsKey("name"));

        String sseBody = renderSse(frames);

        try (MockWebServer server = new MockWebServer();
             OkHttpTransport transport = new OkHttpTransport()) {
            server.start();
            server.enqueue(new MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", adapter.contentType(true))
                    .setBody(sseBody));

            OpenAiCompletionsProvider provider = new OpenAiCompletionsProvider(
                    transport, CODEC, Credentials.fixed("test-key"), RetryPolicy.none());
            ModelRef model = new ModelRef(
                    "openai",
                    "gpt-4o",
                    ModelApi.OPENAI_COMPLETIONS,
                    URI.create(server.url("/v1/chat/completions").toString()),
                    "test-key",
                    CompatibilityProfile.standard());
            CompletionRequest request = CompletionRequest.builder()
                    .model(model)
                    .addMessage(UserMessage.text("Hello"))
                    .build();

            EventStream<AssistantMessageEvent, AssistantMessage> stream =
                    provider.stream(request, CancellationToken.none());
            AssistantMessage decoded = stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertEquals("chatcmpl-run-rt-1", decoded.responseId());
            assertEquals("Plan: call two tools.", decoded.thinking());
            assertEquals("Checking now.", decoded.text());
            assertEquals(StopReason.TOOL_USE, decoded.stopReason());
            assertEquals(2, decoded.toolCalls().size());

            ToolCall weather = decoded.toolCalls().get(0);
            assertEquals("call_0", weather.id());
            assertEquals("weather", weather.name());
            assertEquals("Paris", JsonMaps.getString(weather.arguments(), "city"));
            assertNull(weather.argumentsError());

            ToolCall clock = decoded.toolCalls().get(1);
            assertEquals("call_1", clock.id());
            assertEquals("clock", clock.name());
            assertEquals("UTC", JsonMaps.getString(clock.arguments(), "tz"));
            assertNull(clock.argumentsError());

            assertEquals(120L, decoded.usage().inputTokens());
            assertEquals(45L, decoded.usage().outputTokens());
            assertEquals(30L, decoded.usage().cacheReadTokens());
            assertEquals(15L, decoded.usage().reasoningTokens());
            assertEquals(165L, decoded.usage().totalTokens());
        }
    }

    /** Verifies resumed-run replay, stale stop-reason reset, redacted thinking filter, multi-turn usage, and post-terminal guards. */
    @Test
    void verifiesResumedReplayStaleStopReasonRedactedThinkingMultiTurnUsageAndPostTerminalGuards() {
        OpenAiChatProtocolAdapter adapter = new OpenAiChatProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-oai-m"), "run-oai-m");
        ModelRef model = ModelRef.mock("gpt-4.1");

        // 1. M1: cursor-0 replay of run.suspended -> run.resumed -> message.end -> run.completed.
        AssistantMessage resumedAnswer = new AssistantMessage(
                List.of(TextContent.of("Resumed final answer")),
                ModelApi.OPENAI_COMPLETIONS, "openai", "gpt-4.1", null,
                new Usage(30L, 10L, 0L, 0L, 0L, 40L), StopReason.STOP, null,
                Instant.now(), Duration.ofMillis(5));
        StoredRun completedRun = new StoredRun(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 1L, null, "e-1", "e-final",
                RunProfileSnapshot.fromProfile(RunProfile.defaults("default", model), "1.0", "fp", runKey.sessionKey()),
                RunAccounting.ZERO.withConsumed(2, 0, resumedAnswer.usage()),
                null, null, null, null, 0, null, null, null, Instant.now(), Instant.now(), Instant.now());
        WireHistoryLookup resumedLookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "e-final".equals(entryId) ? Optional.of(resumedAnswer) : Optional.empty();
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
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 1L, "run.suspended", null,
                        JsonMaps.of("batchId", "b-1"), Instant.now()), 1L));
        assertTrue(replayed.isEmpty(), "Historical run.suspended must not terminate a resumed run");
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 2L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 3L, "message.end", "e-final", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(runKey, 4L, "run.completed", null, JsonMaps.empty(), Instant.now()), 1L));
        assertTrue(replayed.stream().anyMatch(f -> f.data().contains("Resumed final answer")));
        assertEquals("[DONE]", replayed.getLast().data());
        // Post-terminal heartbeat & gap return empty.
        assertTrue(replay.onHeartbeat().isEmpty());
        assertTrue(replay.onGap(runKey, 4L, 5L, "late").isEmpty());

        // 2. M3 + multi-turn message-level usage accumulation + default model "ja-agent".
        WireTranslationSession resetSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START));
        AssistantMessage turn0Msg = new AssistantMessage(
                List.of(TextContent.of("truncated")),
                ModelApi.OPENAI_COMPLETIONS, "openai", "", null,
                new Usage(10L, 5L, 0L, 0L, 0L, 15L), StopReason.LENGTH, null,
                Instant.now(), Duration.ZERO);
        AssistantMessage turn1Msg = new AssistantMessage(
                List.of(TextContent.of("clean")),
                ModelApi.OPENAI_COMPLETIONS, "openai", "", null,
                new Usage(20L, 15L, 0L, 0L, 0L, 35L), StopReason.STOP, null,
                Instant.now(), Duration.ZERO);
        List<WireFrame> resetFrames = new ArrayList<>();
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 1L,
                new AgentEvent.MessageDelta(runKey, "a1", new AssistantMessageEvent.Done(StopReason.LENGTH, turn0Msg))), 0L));
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 2L,
                new AgentEvent.DraftReset(runKey, "a1", "a2", "retry")), 1L));
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 3L,
                new AgentEvent.MessageDelta(runKey, "a2", new AssistantMessageEvent.TextDelta(0, "clean", turn1Msg))), 1L));
        resetFrames.addAll(resetSession.onLiveEvent(live(runKey, 4L,
                new AgentEvent.MessageEnd(runKey, "a2", turn1Msg)), 2L));
        resetFrames.addAll(resetSession.onComplete(new WireCompletionContext(runKey, 1L, RunState.COMPLETED, true)));
        Map<String, Object> firstChunk = CODEC.parseObject(resetFrames.get(0).data());
        assertEquals("ja-agent", JsonMaps.getString(firstChunk, "model"));
        Map<String, Object> finishChunk = CODEC.parseObject(resetFrames.get(resetFrames.size() - 3).data());
        assertEquals("stop", JsonMaps.getString(asMap(JsonMaps.getList(finishChunk, "choices").get(0)), "finish_reason"));
        Map<String, Object> usageChunk = CODEC.parseObject(resetFrames.get(resetFrames.size() - 2).data());
        assertEquals(30, JsonMaps.getInt(JsonMaps.getObject(usageChunk, "usage"), "prompt_tokens"));
        assertEquals(20, JsonMaps.getInt(JsonMaps.getObject(usageChunk, "usage"), "completion_tokens"));

        // 3. M10: redacted thinking must NOT leak in encodeResponse.
        AssistantMessage redactedMsg = new AssistantMessage(
                List.of(
                        new ThinkingContent("SECRET_REDACTED", "opaque", true),
                        TextContent.of("Visible answer")),
                ModelApi.OPENAI_COMPLETIONS, "openai", "", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ZERO);
        AgentResult<String> redactedRes = new AgentResult<>(
                runKey, RunState.COMPLETED, redactedMsg, "Visible answer", Usage.ZERO,
                RunAccounting.ZERO, 1, Duration.ZERO, null, "completed");
        Map<String, Object> encoded = CODEC.parseObject(
                adapter.encodeResponse(redactedRes, ProtocolResponseOptions.defaults()));
        assertEquals("ja-agent", JsonMaps.getString(encoded, "model"));
        Map<String, Object> encodedMsg = JsonMaps.getObject(asMap(JsonMaps.getList(encoded, "choices").get(0)), "message");
        assertFalse(encodedMsg.containsKey("reasoning_content"));

        // 4. Empty user message rejected with INVALID_ARGUMENT.
        OpenAiChatRequestConverter defaultConverter = new OpenAiChatRequestConverter();
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> defaultConverter.toRunRequest(
                        "{\"messages\":[{\"role\":\"user\",\"content\":[]}]}")).errorCode());
    }

    /** Verifies multi-wait replay, stale suspension hydration guard, cross-wait replay, and live wait race. */
    @Test
    void handlesMultiWaitCrossWaitReplayAndLiveWaitRace() {
        OpenAiChatProtocolAdapter adapter = new OpenAiChatProtocolAdapter(CODEC);
        RunKey runKey = RunKey.of(SessionKey.of("sess-oai-mw"), "run-oai-mw");
        ModelRef model = ModelRef.mock("gpt-4.1");

        SuspensionBatch batch2 = new SuspensionBatch(
                "b2", runKey, 2L, SuspensionState.OPEN,
                List.of(new SuspensionItem("i-2", 0, "int-2",
                        new ExternalCallRequest("tc-2", "client_fn", JsonMaps.empty(), "", "exec-2", null),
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

        // 1. SUSPENDED(b1) -> RESUMED -> SUSPENDED(b2): b1 must NOT terminate early or hydrate b2.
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
        List<WireFrame> terminalFrames = replay.onReplayedJournal(
                new JournalEvent(runKey, 6L, "run.suspended", null,
                        JsonMaps.of("batchId", "b2"), Instant.now()), 1L);
        assertFalse(terminalFrames.isEmpty());
        Map<String, Object> choice = asMap(JsonMaps.getList(CODEC.parseObject(terminalFrames.get(0).data()), "choices").get(0));
        assertEquals("tool_calls", JsonMaps.getString(choice, "finish_reason"));
        assertEquals("[DONE]", terminalFrames.getLast().data());

        // 2. Live race: stale RunSuspended(b1) & RunPaused below high watermark must NOT terminate stream.
        WireTranslationSession liveRace = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(runKey, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        assertTrue(liveRace.onLiveEvent(
                live(runKey, 1L, new AgentEvent.RunSuspended(runKey, "b1", 0)), 2L).isEmpty());
        assertTrue(liveRace.onLiveEvent(
                live(runKey, 2L, new AgentEvent.RunPaused(runKey, "op", "old", Instant.now())), 3L).isEmpty());
        List<WireFrame> liveB2 = liveRace.onLiveEvent(
                live(runKey, 3L, new AgentEvent.RunSuspended(runKey, "b2", 1)), 6L);
        assertEquals("[DONE]", liveB2.getLast().data());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return assertInstanceOf(Map.class, value);
    }

    /** Serializes translated {@link WireFrame}s into raw HTTP SSE wire bytes. */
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

    /** Creates a live envelope for unit tests. */
    private static LiveRunEvent live(RunKey runKey, long seq, AgentEvent event) {
        return new LiveRunEvent(runKey, 1L, seq, null, event);
    }

    /** Creates an empty assistant snapshot for streaming delta events. */
    private static AssistantMessage emptyAssistant(String model) {
        return new AssistantMessage(
                List.of(),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                model,
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ZERO);
    }
}
