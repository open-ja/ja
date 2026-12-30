/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.agui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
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
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying AG-UI 1.0 wire framing, block state machine, HITL interrupts, and error
 * exclusivity.
 *
 * @author kongweiguang
 */
class AgUiProtocolAdapterTest {
    private static final JsonCodec CODEC = new JacksonJsonCodec();
    private static final RunKey RUN_KEY = RunKey.of(SessionKey.of("thread-1"), "run-1");
    private static final ModelRef MODEL = ModelRef.mock("gpt-test");

    @Test
    void adapterMetadataAndNonStreamingRejection() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        assertEquals("ag-ui", adapter.protocolId());
        assertEquals("text/event-stream; charset=utf-8", adapter.contentType(true));
        assertEquals("application/json", adapter.contentType(false));
        assertFalse(adapter.supportsNonStreaming());

        AgentResult<String> result = new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                emptyAssistant(StopReason.STOP),
                "ok",
                Usage.ZERO,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(10),
                null,
                "completed");
        JaException rejected = assertThrows(
                JaException.class,
                () -> adapter.encodeResponse(result, ProtocolResponseOptions.defaults()));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, rejected.errorCode());

        JsonObject errorJson = CODEC.parseObject(adapter.encodeError(
                JaException.unauthorized("Invalid key sk-secret-token-999")));
        assertEquals("RUN_ERROR", errorJson.getString("type"));
        assertEquals(JaErrorCode.UNAUTHORIZED.code(), errorJson.getString("code"));
        assertNotNull(errorJson.getString("message"));
        assertFalse(errorJson.getString("message").contains("sk-secret-token-999"));
        assertFalse(errorJson.containsKey("error"));
        assertNotNull(errorJson.get("timestamp"));
    }

    @Test
    void requestConverterParsesFullInputAndEnforcesMediaPolicy() {
        AgUiRequestConverter converter = new AgUiRequestConverter(CODEC);
        String pngBase64 = Base64.getEncoder().encodeToString("png-bytes".getBytes(StandardCharsets.UTF_8));
        String json = """
                {
                  "threadId": "thr-42",
                  "runId": "run-99",
                  "messages": [
                    {"id": "m1", "role": "user", "content": "Earlier prompt"},
                    {"id": "m2", "role": "assistant", "content": "Earlier answer"},
                    {
                      "id": "m3",
                      "role": "user",
                      "content": [
                        {"type": "text", "text": "Inspect this image"},
                        {"type": "binary", "mimeType": "image/png", "data": "%s"}
                      ]
                    }
                  ],
                  "tools": [{"name": "client_alert"}],
                  "context": [{"description": "activePage", "value": "/orders"}],
                  "state": {"step": 2},
                  "forwardedProps": {"locale": "zh-CN"},
                  "resume": [
                    {"interruptId": "batch-7:item-2", "status": "approved", "payload": {"ok": true}}
                  ]
                }
                """.formatted(pngBase64);

        AgUiRunInput input = converter.parse(json);
        assertEquals("thr-42", input.threadId());
        assertEquals("run-99", input.runId());
        assertEquals(3, input.messages().size());
        assertEquals(1, input.tools().size());
        assertEquals(1, input.context().size());
        assertEquals("activePage", input.context().getFirst().description());
        assertTrue(input.hasResumeEntries());
        assertEquals("batch-7", input.resume().getFirst().batchId());
        assertEquals("item-2", input.resume().getFirst().itemId());

        RunRequest<String> request = converter.toRunRequest(input);
        assertEquals("run-99", request.operationKey());
        assertEquals(2, request.message().content().size());
        assertEquals(TextContent.of("Inspect this image"), request.message().content().get(0));
        ImageContent image = (ImageContent) request.message().content().get(1);
        assertEquals("image/png", image.mimeType());
        assertEquals(pngBase64, image.base64Data());
        assertEquals("thr-42", request.options().metadata().get("agui.threadId"));

        String remoteUrlJson = """
                {
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}
                      ]
                    }
                  ]
                }
                """;
        JaException remoteBlocked = assertThrows(
                JaException.class, () -> converter.toRunRequest(remoteUrlJson));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, remoteBlocked.errorCode());

        AgUiRequestConverter tightLimit =
                new AgUiRequestConverter(CODEC, new ProtocolMediaPolicy(false, 4L));
        JaException tooLarge = assertThrows(JaException.class, () -> tightLimit.toRunRequest(json));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, tooLarge.errorCode());
    }

    @Test
    void fullMultiTurnToolLoopWithReasoningAndUsage() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> allFrames = new ArrayList<>();
        long seq = 0L;
        allFrames.addAll(session.onOpen());
        allFrames.addAll(session.onLiveEvent(live(seq++, new AgentEvent.RunStarted(RUN_KEY, null)), 1L));
        allFrames.addAll(session.onLiveEvent(live(seq++, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 2L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ThinkingDelta(0, "Let me check", emptyAssistant(StopReason.STOP)))),
                2L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ThinkingDelta(0, " weather.", emptyAssistant(StopReason.STOP)))),
                2L));
        ToolCall call = ToolCall.of("tc-1", "get_weather", JsonObject.builder().put("city", "Shanghai").build());
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallStart(1, "tc-1", "get_weather", emptyAssistant(StopReason.TOOL_USE)))),
                2L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallDelta(1, "{\"city\":\"Shanghai\"}", emptyAssistant(StopReason.TOOL_USE)))),
                2L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallEnd(1, call, emptyAssistant(StopReason.TOOL_USE)))),
                2L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.ToolExecutionEnd(RUN_KEY, "tc-1", "get_weather", "exec-1",
                        ToolResult.text("Sunny 26C"))),
                3L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.ModelCallEnded(RUN_KEY, 0, "a1", MODEL, "turn",
                        new Usage(10, 20, 2, 0, 5, 30), Duration.ofMillis(40), "tool_use", null)),
                4L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.TurnEnd(RUN_KEY, 0, emptyAssistant(StopReason.TOOL_USE), List.of())),
                5L));

        allFrames.addAll(session.onLiveEvent(live(seq++, new AgentEvent.TurnStarted(RUN_KEY, 1, MODEL)), 6L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a2",
                        new AssistantMessageEvent.TextDelta(0, "It is Sunny 26C.", emptyAssistant(StopReason.STOP)))),
                6L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.TurnEnd(RUN_KEY, 1, emptyAssistant(StopReason.STOP), List.of())),
                7L));
        List<WireFrame> heartbeat = session.onHeartbeat();
        assertEquals(1, heartbeat.size());
        assertEquals(WireFrame.Kind.COMMENT, heartbeat.getFirst().kind());
        assertEquals("keep-alive", heartbeat.getFirst().data());
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.RunCompleted(RUN_KEY, completedResult("It is Sunny 26C."))),
                8L));
        allFrames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.COMPLETED, true)));
        assertTrue(session.onHeartbeat().isEmpty(), "Post-terminal heartbeat must emit no frames");

        List<JsonObject> events = parseDataFrames(allFrames);
        List<String> types = events.stream().map(obj -> obj.getString("type")).toList();
        assertEquals(List.of(
                "RUN_STARTED",
                "STEP_STARTED",
                "REASONING_START",
                "REASONING_MESSAGE_START",
                "REASONING_MESSAGE_CONTENT",
                "REASONING_MESSAGE_CONTENT",
                "REASONING_MESSAGE_END",
                "REASONING_END",
                "TOOL_CALL_START",
                "TOOL_CALL_ARGS",
                "TOOL_CALL_END",
                "TOOL_CALL_RESULT",
                "CUSTOM",
                "STEP_FINISHED",
                "STEP_STARTED",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "STEP_FINISHED",
                "RUN_FINISHED"), types);

        assertEquals("thread-1", events.get(0).getString("threadId"));
        assertEquals("run-1", events.get(0).getString("runId"));
        assertEquals("turn-0", events.get(1).getString("stepName"));
        assertEquals("reasoning", events.get(3).getString("role"));
        assertEquals("get_weather", events.get(8).getString("toolCallName"));
        assertFalse(events.get(8).containsKey("parentMessageId"),
                "TOOL_CALL_START must omit parentMessageId when no text message preceded it");
        assertEquals("tool", events.get(11).getString("role"));
        assertEquals("tool-res-tc-1", events.get(11).getString("messageId"));
        assertEquals("Sunny 26C", events.get(11).getString("content"));
        assertEquals("ja.usage", events.get(12).getString("name"));
        assertEquals("assistant", events.get(15).getString("role"));
        assertEquals("success", events.get(19).getObject("outcome").getString("type"));
    }

    @Test
    void draftResetClosesOpenBlocksAndPreventsMessageIdCollision() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.TextDelta(0, "bad draft", emptyAssistant(StopReason.STOP)))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(2L, new AgentEvent.DraftReset(RUN_KEY, "a1", "a2", "provider_retry")),
                2L));
        frames.addAll(session.onLiveEvent(
                live(3L, new AgentEvent.MessageDelta(RUN_KEY, "a2",
                        new AssistantMessageEvent.TextDelta(0, "clean answer", emptyAssistant(StopReason.STOP)))),
                2L));
        frames.addAll(session.onLiveEvent(
                live(4L, new AgentEvent.RunCompleted(RUN_KEY, completedResult("clean answer"))),
                3L));

        List<JsonObject> events = parseDataFrames(frames);
        List<JsonObject> starts = events.stream()
                .filter(e -> "TEXT_MESSAGE_START".equals(e.getString("type")))
                .toList();
        List<JsonObject> ends = events.stream()
                .filter(e -> "TEXT_MESSAGE_END".equals(e.getString("type")))
                .toList();
        assertEquals(2, starts.size());
        assertEquals(2, ends.size());
        assertNotEquals(starts.get(0).getString("messageId"), starts.get(1).getString("messageId"));
        assertEquals(starts.get(0).getString("messageId"), ends.get(0).getString("messageId"));
        assertEquals(starts.get(1).getString("messageId"), ends.get(1).getString("messageId"));
    }

    @Test
    void hitlSuspensionEmitsInterruptOutcome() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        JsonObject schema = JsonObject.builder().put("type", "object").build();
        SuspensionBatch batch = new SuspensionBatch(
                "batch-9",
                RUN_KEY,
                2L,
                SuspensionState.OPEN,
                List.of(
                        new SuspensionItem(
                                "item-1", 0, "intent-1",
                                new ApprovalRequest("tc-approve", "delete_row",
                                        JsonObject.builder().put("id", 7).build(), "Confirm deletion"),
                                null, ItemState.PENDING, null, null, null, null),
                        new SuspensionItem(
                                "item-2", 1, null,
                                new InputRequest("Need reason", "Explain why", schema),
                                null, ItemState.PENDING, null, null, null, null),
                        new SuspensionItem(
                                "item-3", 2, "intent-3",
                                new ExternalCallRequest("tc-ext", "client_sign",
                                        JsonObject.builder().put("doc", "a").build(), "browser", "exec-3", null),
                                null, ItemState.PENDING, null, null, null, null)),
                Instant.now(),
                null);

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(live(1L, new AgentEvent.SuspensionOpened(RUN_KEY, batch)), 2L));
        frames.addAll(session.onLiveEvent(live(2L, new AgentEvent.RunSuspended(RUN_KEY, "batch-9", 0)), 3L));
        frames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.SUSPENDED, true)));

        List<JsonObject> events = parseDataFrames(frames);
        assertEquals(List.of("RUN_STARTED", "STEP_STARTED", "STEP_FINISHED", "RUN_FINISHED"),
                events.stream().map(e -> e.getString("type")).toList());
        JsonObject finish = events.getLast();
        JsonObject outcome = finish.getObject("outcome");
        assertEquals("interrupt", outcome.getString("type"));
        JsonArray interrupts = outcome.getArray("interrupts");
        assertEquals(3, interrupts.size());

        JsonObject first = (JsonObject) interrupts.get(0);
        assertEquals("batch-9:item-1", first.getString("id"));
        assertEquals("approval", first.getString("reason"));
        assertEquals("tc-approve", first.getString("toolCallId"));
        assertEquals("batch-9", first.getObject("metadata").getString("batchId"));
        assertEquals("item-1", first.getObject("metadata").getString("itemId"));
        assertEquals(2, first.getObject("metadata").getInt("revision"));
        assertEquals("APPROVAL", first.getObject("metadata").getString("kind"));

        JsonObject second = (JsonObject) interrupts.get(1);
        assertEquals("input", second.getString("reason"));
        assertEquals(schema, second.getObject("responseSchema"));

        JsonObject third = (JsonObject) interrupts.get(2);
        assertEquals("external_call", third.getString("reason"));
        assertEquals("tc-ext", third.getString("toolCallId"));
    }

    @Test
    void errorClosesAllOpenBlocksAndIsMutuallyExclusiveWithRunFinished() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ThinkingDelta(0, "thinking...", emptyAssistant(StopReason.STOP)))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(2L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallStart(1, "tc-open", "slow_tool", emptyAssistant(StopReason.TOOL_USE)))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(3L, new AgentEvent.RunFailed(
                        RUN_KEY, JaException.providerError("Upstream boom", false, 502, null), RunState.FAILED)),
                2L));
        frames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.FAILED, false)));

        List<JsonObject> events = parseDataFrames(frames);
        List<String> types = events.stream().map(e -> e.getString("type")).toList();
        assertEquals(List.of(
                "RUN_STARTED",
                "STEP_STARTED",
                "REASONING_START",
                "REASONING_MESSAGE_START",
                "REASONING_MESSAGE_CONTENT",
                "REASONING_MESSAGE_END",
                "REASONING_END",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "STEP_FINISHED",
                "RUN_ERROR"), types);
        JsonObject runError = events.getLast();
        assertEquals("Upstream boom", runError.getString("message"));
        assertEquals(JaErrorCode.PROVIDER_ERROR.code(), runError.getString("code"));
        assertFalse(runError.containsKey("error"));
    }

    @Test
    void resumedAdoptedToolCallAndIsolatedSubRunEventsDoNotCorruptParentState() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(
                live(0L, new AgentEvent.ToolExecutionEnd(
                        RUN_KEY, "tc-resumed", "approve_me", "exec-r", ToolResult.text("done"))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.TextDelta(0, "Part 1 ", emptyAssistant(StopReason.STOP)))),
                1L));
        RunKey childKey = RunKey.of(SessionKey.of("child-session"), "child-run");
        frames.addAll(session.onLiveEvent(
                live(2L, new AgentEvent.SubRunEventForwarded(
                        RUN_KEY, childKey, "turn.started", JsonObject.builder().put("turn", 0).build(), Instant.now())),
                1L));
        frames.addAll(session.onLiveEvent(
                live(3L, new AgentEvent.GuardrailTriggered(
                        RUN_KEY, "OUTPUT", "pii", "TRANSFORM", "Masked phone", Instant.now())),
                2L));
        frames.addAll(session.onLiveEvent(
                live(4L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.TextDelta(0, "Part 2", emptyAssistant(StopReason.STOP)))),
                2L));
        frames.addAll(session.onLiveEvent(
                live(5L, new AgentEvent.RunCompleted(RUN_KEY, completedResult("Part 1 Part 2"))),
                3L));

        List<JsonObject> events = parseDataFrames(frames);
        List<String> types = events.stream().map(e -> e.getString("type")).toList();
        assertEquals(List.of(
                "RUN_STARTED",
                "TOOL_CALL_RESULT",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "CUSTOM",
                "CUSTOM",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "RUN_FINISHED"), types);
        assertEquals("ja.subrun", events.get(4).getString("name"));
        assertEquals("ja.guardrail", events.get(5).getString("name"));
        assertEquals(events.get(2).getString("messageId"), events.get(6).getString("messageId"));
        assertEquals(events.get(2).getString("messageId"), events.get(7).getString("messageId"));
    }

    @Test
    void verifiesMalformedJsonHttp400TrailingToolRejectionReplayHydrationPausedAndOutcomeUnknown() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        assertEquals("no-cache", adapter.responseHeaders(true).get("Cache-Control"));
        assertEquals("no", adapter.responseHeaders(true).get("X-Accel-Buffering"));

        // 1. Malformed JSON maps to INVALID_ARGUMENT (HTTP 400, not 502 PROTOCOL_ERROR).
        AgUiRequestConverter converter = adapter.requestConverter();
        JaException badJson = assertThrows(JaException.class, () -> converter.parse("{broken"));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, badJson.errorCode());

        // 2. Trailing tool role continuation rejected instead of silently re-running earlier user message.
        String trailingTool = """
                {
                  "messages": [
                    {"role": "user", "content": "Run tool"},
                    {"role": "assistant", "content": null},
                    {"role": "tool", "toolCallId": "tc-1", "content": "result"}
                  ]
                }
                """;
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> converter.toRunRequest(trailingTool)).errorCode());

        // 3. Fast-model journal replay hydration (message.end entryId + run.suspended with SuspensionBatch).
        AssistantMessage persisted = new AssistantMessage(
                List.of(TextContent.of("Hydrated AG-UI text")),
                ModelApi.MOCK, "mock", "gpt-test", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ofMillis(5));
        SuspensionBatch openBatch = new SuspensionBatch(
                "b-agui", RUN_KEY, 1L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-1", 0, "int-1",
                        new ApprovalRequest("tc-1", "deploy", JsonObject.empty(), "Approve deploy"),
                        null, ItemState.PENDING, null, null, null, null)),
                Instant.now(), null);
        WireHistoryLookup lookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "entry-1".equals(entryId) ? Optional.of(persisted) : Optional.empty();
            }

            @Override
            public Optional<StoredRun> findRun() {
                return Optional.empty();
            }

            @Override
            public Optional<SuspensionBatch> findOpenSuspension() {
                return Optional.of(openBatch);
            }
        };
        WireTranslationSession replaySession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), lookup));
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(RUN_KEY, 1L, "message.end", "entry-1", JsonObject.empty(), Instant.now()), 1L));
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "run.suspended", null,
                        JsonObject.builder().put("batchId", "b-agui").build(), Instant.now()), 1L));
        List<JsonObject> replayEvents = parseDataFrames(replayed);
        assertTrue(replayEvents.stream().anyMatch(e -> "TEXT_MESSAGE_CONTENT".equals(e.getString("type"))
                && "Hydrated AG-UI text".equals(e.getString("delta"))));
        JsonObject replayFinish = replayEvents.getLast();
        assertEquals("RUN_FINISHED", replayFinish.getString("type"));
        assertEquals("interrupt", replayFinish.getObject("outcome").getString("type"));
        assertEquals("b-agui:it-1",
                ((JsonObject) replayFinish.getObject("outcome").getArray("interrupts").get(0)).getString("id"));

        // 4. Replayed run.failed with flat keys emits accurate RUN_ERROR.
        WireTranslationSession flatFail = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<JsonObject> failEvents = parseDataFrames(flatFail.onReplayedJournal(
                new JournalEvent(RUN_KEY, 1L, "run.failed", null,
                        JsonObject.builder()
                                .put("errorCode", JaErrorCode.PROVIDER_ERROR.code())
                                .put("errorMessage", "Upstream outage")
                                .build(),
                        Instant.now()), 1L));
        assertEquals("RUN_ERROR", failEvents.getLast().getString("type"));
        assertEquals("Upstream outage", failEvents.getLast().getString("message"));
        assertEquals(JaErrorCode.PROVIDER_ERROR.code(), failEvents.getLast().getString("code"));

        // 5. RunPaused emits RUN_FINISHED with interrupt reason="paused" (NOT success).
        WireTranslationSession pauseSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<JsonObject> pauseEvents = parseDataFrames(pauseSession.onLiveEvent(
                live(0L, new AgentEvent.RunPaused(RUN_KEY, "admin", "Maintenance window", Instant.now())), 1L));
        JsonObject pauseFinish = pauseEvents.getLast();
        assertEquals("RUN_FINISHED", pauseFinish.getString("type"));
        assertEquals("interrupt", pauseFinish.getObject("outcome").getString("type"));
        JsonObject pauseItem = (JsonObject) pauseFinish.getObject("outcome").getArray("interrupts").get(0);
        assertEquals("pause:run-1", pauseItem.getString("id"));
        assertEquals("paused", pauseItem.getString("reason"));
        assertEquals("Maintenance window", pauseItem.getString("message"));

        // 6. RunOutcomeUnknown closes open blocks/step and emits RUN_ERROR with code="OUTCOME_UNKNOWN".
        WireTranslationSession unknownSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> unknownFrames = new ArrayList<>();
        unknownFrames.addAll(unknownSession.onOpen());
        unknownFrames.addAll(unknownSession.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        unknownFrames.addAll(unknownSession.onLiveEvent(
                live(1L, new AgentEvent.RunOutcomeUnknown(RUN_KEY, "batch-x", List.of("tc-1"))), 2L));
        List<JsonObject> unknownEvents = parseDataFrames(unknownFrames);
        assertEquals(List.of("RUN_STARTED", "STEP_STARTED", "STEP_FINISHED", "RUN_ERROR"),
                unknownEvents.stream().map(e -> e.getString("type")).toList());
        assertEquals("OUTCOME_UNKNOWN", unknownEvents.getLast().getString("code"));
    }

    @Test
    void verifiesResumedReplayToolCallEndWithoutDeltaAndReplayToolClosure() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);

        // 1. M1: cursor-0 replay of run.suspended -> run.resumed -> message.end -> run.completed.
        AssistantMessage resumedMsg = new AssistantMessage(
                List.of(TextContent.of("AG-UI resumed answer")),
                ModelApi.MOCK, "mock", "gpt-test", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ofMillis(5));
        StoredRun completedRun = new StoredRun(
                RUN_KEY, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 1L, null, "e1", "e-final",
                RunProfileSnapshot.fromProfile(RunProfile.defaults("default", MODEL), "1.0", "fp", RUN_KEY.sessionKey()),
                RunAccounting.ZERO,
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
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), resumedLookup));
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 1L, "run.suspended", null,
                        JsonObject.builder().put("batchId", "b-1").build(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "run.resumed", null, JsonObject.empty(), Instant.now()), 1L).isEmpty());
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 3L, "message.end", "e-final", JsonObject.empty(), Instant.now()), 1L));
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 4L, "run.completed", null, JsonObject.empty(), Instant.now()), 1L));
        List<JsonObject> replayEvents = parseDataFrames(replayed);
        assertTrue(replayEvents.stream().anyMatch(e -> "TEXT_MESSAGE_CONTENT".equals(e.getString("type"))
                && "AG-UI resumed answer".equals(e.getString("delta"))));
        assertEquals("RUN_FINISHED", replayEvents.getLast().getString("type"));
        assertEquals("success", replayEvents.getLast().getObject("outcome").getString("type"));

        // 2. M6: ToolCallStart followed directly by ToolCallEnd without ToolCallDelta emits TOOL_CALL_ARGS.
        WireTranslationSession argsSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        ToolCall call = ToolCall.of("tc-no-delta", "lookup", JsonObject.builder().put("id", 7).build());
        List<WireFrame> argsFrames = new ArrayList<>();
        argsFrames.addAll(argsSession.onOpen());
        argsFrames.addAll(argsSession.onLiveEvent(live(0L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.ToolCallStart(
                        0, "tc-no-delta", "lookup", emptyAssistant(StopReason.TOOL_USE)))), 1L));
        argsFrames.addAll(argsSession.onLiveEvent(live(1L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.ToolCallEnd(
                        0, call, emptyAssistant(StopReason.TOOL_USE)))), 1L));
        List<JsonObject> argsEvents = parseDataFrames(argsFrames);
        assertEquals(List.of("RUN_STARTED", "TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END"),
                argsEvents.stream().map(e -> e.getString("type")).toList());
        assertEquals("{\"id\":7}", argsEvents.get(2).getString("delta"));

        // 3. M7: replayToolExecutionEnd closes an open tool call cleanly before TOOL_CALL_RESULT.
        WireTranslationSession closeSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> closeFrames = new ArrayList<>();
        closeFrames.addAll(closeSession.onOpen());
        closeFrames.addAll(closeSession.onLiveEvent(live(0L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.ToolCallStart(
                        0, "tc-open-replay", "search", emptyAssistant(StopReason.TOOL_USE)))), 1L));
        closeFrames.addAll(closeSession.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "tool.execution_end", null,
                        JsonObject.builder()
                                .put("toolCallId", "tc-open-replay")
                                .put("result", JsonObject.builder()
                                        .put("content", JsonArray.of(JsonObject.builder().put("text", "found").build()))
                                        .build())
                                .build(),
                        Instant.now()), 1L));
        List<JsonObject> closeEvents = parseDataFrames(closeFrames);
        assertEquals(List.of("RUN_STARTED", "TOOL_CALL_START", "TOOL_CALL_END", "TOOL_CALL_RESULT"),
                closeEvents.stream().map(e -> e.getString("type")).toList());

        // 4. Task 15: AgUiRunInput validation throws JaException.invalidArgument.
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class,
                        () -> new AgUiRunInput.AgUiMessage(null, "  ", null, null, null, null, null))
                        .errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class,
                        () -> new AgUiRunInput.ResumeEntry("  ", null, null))
                        .errorCode());
    }

    @Test
    void verifiesMultiWaitCrossWaitReplayAndLiveWaitRace() {
        AgUiProtocolAdapter adapter = new AgUiProtocolAdapter(CODEC);
        SuspensionBatch batch2 = new SuspensionBatch(
                "b2", RUN_KEY, 2L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-2", 0, "int-2",
                        new ApprovalRequest("tc-2", "deploy", JsonObject.empty(), "Approve b2"),
                        null, ItemState.PENDING, null, null, null, null)),
                Instant.now(), null);
        StoredRun suspendedRun = new StoredRun(
                RUN_KEY, RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, 2L, null, "e1", null,
                RunProfileSnapshot.fromProfile(
                        RunProfile.defaults("default", MODEL), "1.0", "fp", RUN_KEY.sessionKey()),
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

        // 1. SUSPENDED(b1) -> RESUMED -> PAUSED -> SUSPENDED(b2): b1 & paused must NOT terminate early.
        WireTranslationSession replay = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 1L, "suspension.opened", null,
                        JsonObject.builder().put("batchId", "b1").build(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "run.suspended", null,
                        JsonObject.builder().put("batchId", "b1").build(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 3L, "run.resumed", null, JsonObject.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 4L, "run.paused", null, JsonObject.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 5L, "suspension.opened", null,
                        JsonObject.builder().put("batchId", "b2").build(), Instant.now()), 1L).isEmpty());
        List<JsonObject> terminalEvents = parseDataFrames(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 6L, "run.suspended", null,
                        JsonObject.builder().put("batchId", "b2").build(), Instant.now()), 1L));
        JsonObject finish = terminalEvents.getLast();
        assertEquals("RUN_FINISHED", finish.getString("type"));
        assertEquals("b2:it-2",
                ((JsonObject) finish.getObject("outcome").getArray("interrupts").get(0)).getString("id"));

        // 2. Live race: stale RunSuspended(b1) & RunPaused must NOT terminate stream.
        WireTranslationSession liveRace = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        assertTrue(liveRace.onLiveEvent(
                live(0L, new AgentEvent.RunSuspended(RUN_KEY, "b1", 0)), 2L).isEmpty());
        assertTrue(liveRace.onLiveEvent(
                live(1L, new AgentEvent.RunPaused(RUN_KEY, "op", "old", Instant.now())), 4L).isEmpty());
        List<JsonObject> liveB2 = parseDataFrames(liveRace.onLiveEvent(
                live(2L, new AgentEvent.RunSuspended(RUN_KEY, "b2", 1)), 6L));
        assertEquals("RUN_FINISHED", liveB2.getLast().getString("type"));
        assertEquals("b2:it-2",
                ((JsonObject) liveB2.getLast().getObject("outcome").getArray("interrupts").get(0)).getString("id"));
    }

    /** Parses every emitted {@link WireFrame.Kind#DATA} frame and asserts unnamed SSE framing. */
    private static List<JsonObject> parseDataFrames(List<WireFrame> frames) {
        List<JsonObject> parsed = new ArrayList<>(frames.size());
        for (WireFrame frame : frames) {
            assertEquals(WireFrame.Kind.DATA, frame.kind(), "AG-UI must only emit DATA frames");
            assertNull(frame.event(), "AG-UI SSE frames must not carry an event: name");
            assertNotEquals("[DONE]", frame.data(), "AG-UI must never emit [DONE]");
            JsonObject obj = CODEC.parseObject(frame.data());
            assertNotNull(obj.getString("type"));
            assertNotNull(obj.get("timestamp"));
            parsed.add(obj);
        }
        return parsed;
    }

    /** Wraps an {@link AgentEvent} in a live envelope. */
    private static LiveRunEvent live(long seq, AgentEvent event) {
        return new LiveRunEvent(RUN_KEY, 1L, seq, null, event);
    }

    /** Builds a minimal assistant message snapshot for streaming test events. */
    private static AssistantMessage emptyAssistant(StopReason reason) {
        return new AssistantMessage(
                List.of(),
                ModelApi.MOCK,
                "mock",
                "gpt-test",
                null,
                Usage.ZERO,
                reason,
                null,
                Instant.now(),
                Duration.ZERO);
    }

    /** Builds a minimal completed {@link AgentResult} carrying plain text output. */
    private static AgentResult<String> completedResult(String text) {
        AssistantMessage message = new AssistantMessage(
                List.of(TextContent.of(text)),
                ModelApi.MOCK,
                "mock",
                "gpt-test",
                null,
                new Usage(10, 20, 2, 0, 5, 30),
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ofMillis(15));
        return new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                message,
                text,
                message.usage(),
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(15),
                null,
                "completed");
    }
}
