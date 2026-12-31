/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.aisdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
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
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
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
 * Unit tests verifying Vercel AI SDK UI Message Stream v1 headers, exact wire part names,
 * orphan tool-output backfill, HITL suspension mapping, cancellation, and error closure.
 *
 * @author kongweiguang
 */
class AiSdkProtocolAdapterTest {
    private static final JsonCodec CODEC = new JacksonJsonCodec();
    private static final RunKey RUN_KEY = RunKey.of(SessionKey.of("chat-1"), "run-7");
    private static final ModelRef MODEL = ModelRef.mock("claude-test");

    @Test
    void adapterMetadataHeadersEncodeResponseAndEncodeError() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        assertEquals("vercel-ai-sdk", adapter.protocolId());
        assertEquals("text/event-stream; charset=utf-8", adapter.contentType(true));
        assertEquals("application/json", adapter.contentType(false));
        assertEquals(
                Map.of(
                        "x-vercel-ai-ui-message-stream", "v1",
                        "Cache-Control", "no-cache",
                        "X-Accel-Buffering", "no"),
                adapter.responseHeaders(true));
        assertEquals(Map.of(), adapter.responseHeaders(false));
        assertTrue(adapter.supportsNonStreaming());

        AssistantMessage finalMsg = new AssistantMessage(
                List.of(ThinkingContent.of("step 1"), TextContent.of("Hello!")),
                ModelApi.MOCK,
                "mock",
                "claude-test",
                null,
                new Usage(12, 8, 3, 0, 2, 20),
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ofMillis(20));
        AgentResult<String> result = new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                finalMsg,
                "Hello!",
                finalMsg.usage(),
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(20),
                null,
                "completed");

        Map<String, Object> response = CODEC.parseObject(
                adapter.encodeResponse(result, ProtocolResponseOptions.defaults()));
        assertEquals("msg_run-7", JsonMaps.getString(response, "messageId"));
        assertEquals("stop", JsonMaps.getString(response, "finishReason"));
        List<Object> parts = JsonMaps.getList(response, "parts");
        assertEquals(2, parts.size());
        assertEquals("reasoning", JsonMaps.getString(asMap(parts.get(0)), "type"));
        assertEquals("text", JsonMaps.getString(asMap(parts.get(1)), "type"));
        assertEquals(20, JsonMaps.getInt(JsonMaps.getObject(JsonMaps.getObject(response, "metadata"), "usage"), "totalTokens"));

        Map<String, Object> errorObj = CODEC.parseObject(
                adapter.encodeError(JaException.unauthorized("Bad token sk-live-secret")));
        assertEquals("error", JsonMaps.getString(errorObj, "type"));
        assertNotNull(JsonMaps.getString(errorObj, "errorText"));
        assertFalse(JsonMaps.getString(errorObj, "errorText").contains("sk-live-secret"));
        assertFalse(errorObj.containsKey("error"));
    }

    @Test
    void requestConverterParsesUseChatBodyAndEnforcesMediaPolicy() {
        AiSdkRequestConverter converter = new AiSdkRequestConverter(CODEC);
        String pngB64 = Base64.getEncoder().encodeToString("png".getBytes(StandardCharsets.UTF_8));
        String pdfB64 = Base64.getEncoder().encodeToString("%PDF".getBytes(StandardCharsets.UTF_8));
        String body = """
                {
                  "id": "chat-88",
                  "trigger": "submit-message",
                  "messages": [
                    {
                      "id": "u-1",
                      "role": "user",
                      "parts": [
                        {"type": "text", "text": "Summarize both files"},
                        {"type": "file", "url": "data:image/png;base64,%s", "mediaType": "image/png", "filename": "shot.png"},
                        {"type": "file", "url": "data:application/pdf;base64,%s", "mediaType": "application/pdf", "filename": "spec.pdf"}
                      ]
                    }
                  ]
                }
                """.formatted(pngB64, pdfB64);

        AiSdkChatRequest parsed = converter.parse(body);
        assertEquals("chat-88", parsed.id());
        assertEquals("submit-message", parsed.trigger());
        assertEquals(1, parsed.messages().size());

        RunRequest<String> runRequest = converter.toRunRequest(parsed);
        assertEquals(3, runRequest.message().content().size());
        assertEquals(TextContent.of("Summarize both files"), runRequest.message().content().get(0));
        assertInstanceOf(ImageContent.class, runRequest.message().content().get(1));
        DocumentContent doc = assertInstanceOf(DocumentContent.class, runRequest.message().content().get(2));
        assertEquals("application/pdf", doc.mimeType());
        assertEquals("spec.pdf", doc.fileName());
        assertEquals("chat-88", runRequest.options().metadata().get("aisdk.chatId"));

        String remoteBody = """
                {
                  "messages": [
                    {
                      "role": "user",
                      "parts": [
                        {"type": "file", "url": "https://evil.example/img.png", "mediaType": "image/png"}
                      ]
                    }
                  ]
                }
                """;
        JaException blocked = assertThrows(JaException.class, () -> converter.toRunRequest(remoteBody));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, blocked.errorCode());

        AiSdkRequestConverter smallLimit =
                new AiSdkRequestConverter(CODEC, new ProtocolMediaPolicy(false, 2L));
        JaException tooLarge = assertThrows(JaException.class, () -> smallLimit.toRunRequest(body));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, tooLarge.errorCode());
    }

    @Test
    void fullMultiTurnToolLoopWithReasoningAndUsage() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> allFrames = new ArrayList<>();
        long seq = 0L;
        allFrames.addAll(session.onOpen());
        allFrames.addAll(session.onLiveEvent(live(seq++, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ThinkingDelta(0, "Checking order", emptyAssistant(StopReason.TOOL_USE)))),
                1L));
        Map<String, Object> toolArgs = JsonMaps.of("orderId", "ORD-1");
        ToolCall call = ToolCall.of("tc-1", "lookup_order", toolArgs);
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallStart(1, "tc-1", "lookup_order", emptyAssistant(StopReason.TOOL_USE)))),
                1L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallDelta(1, "{\"orderId\":\"ORD-1\"}", emptyAssistant(StopReason.TOOL_USE)))),
                1L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallEnd(1, call, emptyAssistant(StopReason.TOOL_USE)))),
                1L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.ToolExecutionEnd(
                        RUN_KEY, "tc-1", "lookup_order", "exec-1", ToolResult.text("Shipped"))),
                2L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.TurnEnd(RUN_KEY, 0, emptyAssistant(StopReason.TOOL_USE), List.of())),
                3L));

        allFrames.addAll(session.onLiveEvent(live(seq++, new AgentEvent.TurnStarted(RUN_KEY, 1, MODEL)), 4L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.MessageDelta(RUN_KEY, "a2",
                        new AssistantMessageEvent.TextDelta(0, "Your order shipped.", emptyAssistant(StopReason.STOP)))),
                4L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.TurnEnd(RUN_KEY, 1, emptyAssistant(StopReason.STOP), List.of())),
                5L));
        allFrames.addAll(session.onLiveEvent(
                live(seq++, new AgentEvent.RunCompleted(RUN_KEY, completedResult("Your order shipped."))),
                6L));
        allFrames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.COMPLETED, true)));

        assertEquals(WireFrame.Kind.RAW_DATA, allFrames.getLast().kind());
        assertEquals("[DONE]", allFrames.getLast().data());

        List<Map<String, Object>> parts = parseDataFrames(allFrames.subList(0, allFrames.size() - 1));
        List<String> types = parts.stream().map(p -> JsonMaps.getString(p, "type")).toList();
        assertEquals(List.of(
                "start",
                "start-step",
                "reasoning-start",
                "reasoning-delta",
                "reasoning-end",
                "tool-input-start",
                "tool-input-delta",
                "tool-input-available",
                "tool-output-available",
                "finish-step",
                "start-step",
                "text-start",
                "text-delta",
                "text-end",
                "finish-step",
                "finish"), types);

        assertEquals("msg_run-7", JsonMaps.getString(parts.get(0), "messageId"));
        assertEquals("rsn_0_1", JsonMaps.getString(parts.get(2), "id"));
        assertEquals("{\"orderId\":\"ORD-1\"}", JsonMaps.getString(parts.get(6), "inputTextDelta"));
        assertInstanceOf(Map.class, parts.get(7).get("input"));
        assertEquals("ORD-1", JsonMaps.getString(JsonMaps.getObject(parts.get(7), "input"), "orderId"));
        assertEquals("Shipped", JsonMaps.getString(parts.get(8), "output"));
        assertEquals("txt_1_1", JsonMaps.getString(parts.get(11), "id"));
        assertEquals("stop", JsonMaps.getString(parts.get(15), "finishReason"));
        assertEquals(30, JsonMaps.getInt(JsonMaps.getObject(JsonMaps.getObject(parts.get(15), "messageMetadata"), "usage"), "totalTokens"));
    }

    @Test
    void orphanToolOutputBackfillsInputStartAndAvailable() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(
                live(0L, new AgentEvent.ToolExecutionEnd(
                        RUN_KEY, "tc-orphan-ok", "resume_tool", "exec-1", ToolResult.text("ok"))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.ToolExecutionEnd(
                        RUN_KEY, "tc-orphan-err", "fail_tool", "exec-2", ToolResult.error("failed sk-secret-abc"))),
                2L));

        List<Map<String, Object>> parts = parseDataFrames(frames);
        List<String> types = parts.stream().map(p -> JsonMaps.getString(p, "type")).toList();
        assertEquals(List.of(
                "start",
                "tool-input-start",
                "tool-input-available",
                "tool-output-available",
                "tool-input-start",
                "tool-input-available",
                "tool-output-error"), types);
        assertEquals(JsonMaps.empty(), JsonMaps.getObject(parts.get(2), "input"));
        assertEquals("ok", JsonMaps.getString(parts.get(3), "output"));
        assertFalse(JsonMaps.getString(parts.get(6), "errorText").contains("sk-secret-abc"));
    }

    @Test
    void hitlSuspensionEmitsToolApprovalRequestAndDataPart() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        SuspensionBatch batch = new SuspensionBatch(
                "batch-3",
                RUN_KEY,
                1L,
                SuspensionState.OPEN,
                List.of(
                        new SuspensionItem(
                                "item-a", 0, "intent-a",
                                new ApprovalRequest("tc-del", "delete_file", JsonMaps.empty(), "Confirm"),
                                null, ItemState.PENDING, null, null, null, null),
                        new SuspensionItem(
                                "item-b", 1, null,
                                new InputRequest("Reason", "Provide note", JsonMaps.of("type", "object")),
                                null, ItemState.PENDING, null, null, null, null)),
                Instant.now(),
                null);

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(live(1L, new AgentEvent.SuspensionOpened(RUN_KEY, batch)), 2L));
        frames.addAll(session.onLiveEvent(live(2L, new AgentEvent.RunSuspended(RUN_KEY, "batch-3", 0)), 3L));
        frames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.SUSPENDED, true)));

        assertEquals(WireFrame.Kind.RAW_DATA, frames.getLast().kind());
        assertEquals("[DONE]", frames.getLast().data());

        List<Map<String, Object>> parts = parseDataFrames(frames.subList(0, frames.size() - 1));
        assertEquals(List.of(
                "start",
                "start-step",
                "tool-approval-request",
                "data-ja-suspension",
                "finish-step",
                "finish"), parts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("batch-3:item-a", JsonMaps.getString(parts.get(2), "approvalId"));
        assertEquals("tc-del", JsonMaps.getString(parts.get(2), "toolCallId"));
        assertEquals("USER_INPUT", JsonMaps.getString(JsonMaps.getObject(parts.get(3), "data"), "kind"));
        assertEquals("tool-calls", JsonMaps.getString(parts.get(5), "finishReason"));
    }

    @Test
    void cancellationEmitsAbortAndDone() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.TextDelta(0, "partial", emptyAssistant(StopReason.ABORTED)))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(2L, new AgentEvent.RunFailed(RUN_KEY, JaException.cancelled("User stopped"), RunState.CANCELLED)),
                2L));
        frames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.CANCELLED, true)));

        assertEquals(WireFrame.Kind.RAW_DATA, frames.getLast().kind());
        assertEquals("[DONE]", frames.getLast().data());
        List<Map<String, Object>> parts = parseDataFrames(frames.subList(0, frames.size() - 1));
        assertEquals(List.of(
                "start",
                "start-step",
                "text-start",
                "text-delta",
                "text-end",
                "finish-step",
                "abort"), parts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("User stopped", JsonMaps.getString(parts.getLast(), "reason"));
    }

    @Test
    void errorClosesOpenPartsBeforeErrorFinishAndDone() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ThinkingDelta(0, "deep thought", emptyAssistant(StopReason.ERROR)))),
                1L));
        frames.addAll(session.onError(JaException.providerError("Upstream failed", false, 502, null)));
        frames.addAll(session.onComplete(new WireCompletionContext(RUN_KEY, 1L, RunState.FAILED, false)));

        assertEquals(WireFrame.Kind.RAW_DATA, frames.getLast().kind());
        assertEquals("[DONE]", frames.getLast().data());
        List<Map<String, Object>> parts = parseDataFrames(frames.subList(0, frames.size() - 1));
        assertEquals(List.of(
                "start",
                "start-step",
                "reasoning-start",
                "reasoning-delta",
                "reasoning-end",
                "finish-step",
                "error",
                "finish"), parts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("Upstream failed", JsonMaps.getString(parts.get(6), "errorText"));
        assertEquals("error", JsonMaps.getString(parts.get(7), "finishReason"));
    }

    @Test
    void draftResetClosesOpenPartsAndGeneratesFreshPartIds() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onOpen());
        frames.addAll(session.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        frames.addAll(session.onLiveEvent(
                live(1L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.TextDelta(0, "draft 1", emptyAssistant(StopReason.STOP)))),
                1L));
        frames.addAll(session.onLiveEvent(
                live(2L, new AgentEvent.DraftReset(RUN_KEY, "a1", "a2", "retry")),
                2L));
        frames.addAll(session.onLiveEvent(
                live(3L, new AgentEvent.MessageDelta(RUN_KEY, "a2",
                        new AssistantMessageEvent.TextDelta(0, "draft 2", emptyAssistant(StopReason.STOP)))),
                2L));

        List<Map<String, Object>> parts = parseDataFrames(frames);
        List<Map<String, Object>> textStarts = parts.stream()
                .filter(p -> "text-start".equals(JsonMaps.getString(p, "type")))
                .toList();
        assertEquals(2, textStarts.size());
        assertNotEquals(JsonMaps.getString(textStarts.get(0), "id"), JsonMaps.getString(textStarts.get(1), "id"));
    }

    @Test
    void verifiesMalformedJsonFallbackContentDraftResetToolErrorReplayPausedAndOutcomeUnknown() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        AiSdkRequestConverter converter = adapter.requestConverter();

        // 1. Malformed JSON maps to INVALID_ARGUMENT (HTTP 400).
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> converter.parse("{broken")).errorCode());

        // 2. UiMessage falls back to legacy content when parts yields zero usable input blocks.
        String fallbackJson = """
                {
                  "messages": [
                    {
                      "role": "user",
                      "parts": [{"type": "step-start"}],
                      "content": "Legacy flat content"
                    }
                  ]
                }
                """;
        RunRequest<String> fallbackReq = converter.toRunRequest(fallbackJson);
        assertEquals(List.of(TextContent.of("Legacy flat content")), fallbackReq.message().content());

        // 3. Stateless request ending with tool message rejected with INVALID_ARGUMENT.
        String trailingTool = """
                {
                  "messages": [
                    {"role": "user", "content": "Call tool"},
                    {"role": "tool", "content": "tool result"}
                  ]
                }
                """;
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class, () -> converter.toRunRequest(trailingTool)).errorCode());

        // 4. DraftReset closes open tool-input-start with tool-input-error before clearing.
        WireTranslationSession resetSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> resetFrames = new ArrayList<>();
        resetFrames.addAll(resetSession.onOpen());
        resetFrames.addAll(resetSession.onLiveEvent(
                live(0L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.ToolCallStart(0, "tc-retry", "search", emptyAssistant(StopReason.TOOL_USE)))),
                1L));
        resetFrames.addAll(resetSession.onLiveEvent(
                live(1L, new AgentEvent.DraftReset(RUN_KEY, "a1", "a2", "retry")), 2L));
        List<Map<String, Object>> resetParts = parseDataFrames(resetFrames);
        assertEquals(List.of("start", "tool-input-start", "tool-input-error"),
                resetParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("Draft reset; retrying model turn", JsonMaps.getString(resetParts.get(2), "errorText"));

        // 5. Journal replay hydration via WireHistoryLookup (message.end + run.suspended with SuspensionBatch).
        AssistantMessage persisted = new AssistantMessage(
                List.of(TextContent.of("Hydrated AI SDK text")),
                ModelApi.MOCK, "mock", "claude-test", null,
                Usage.ZERO, StopReason.STOP, null, Instant.now(), Duration.ofMillis(5));
        SuspensionBatch openBatch = new SuspensionBatch(
                "b-sdk", RUN_KEY, 1L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-1", 0, "int-1",
                        new ApprovalRequest("tc-del", "delete", JsonMaps.empty(), "Approve"),
                        null, ItemState.PENDING, null, null, null, null)),
                Instant.now(), null);
        WireHistoryLookup lookup = new WireHistoryLookup() {
            @Override
            public Optional<Message> findMessage(String entryId) {
                return "entry-sdk".equals(entryId) ? Optional.of(persisted) : Optional.empty();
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
                new JournalEvent(RUN_KEY, 1L, "message.end", "entry-sdk", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replaySession.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "run.suspended", null,
                        JsonMaps.of("batchId", "b-sdk"), Instant.now()), 1L));
        assertEquals("[DONE]", replayed.getLast().data());
        List<Map<String, Object>> replayParts = parseDataFrames(replayed.subList(0, replayed.size() - 1));
        assertTrue(replayParts.stream().anyMatch(p -> "text-delta".equals(JsonMaps.getString(p, "type"))
                && "Hydrated AI SDK text".equals(JsonMaps.getString(p, "delta"))));
        assertTrue(replayParts.stream().anyMatch(p -> "tool-approval-request".equals(JsonMaps.getString(p, "type"))
                && "b-sdk:it-1".equals(JsonMaps.getString(p, "approvalId"))));
        assertEquals("finish", JsonMaps.getString(replayParts.getLast(), "type"));
        assertEquals("tool-calls", JsonMaps.getString(replayParts.getLast(), "finishReason"));

        // 6. RunPaused emits data-ja-paused + finish("other") + [DONE].
        WireTranslationSession pauseSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> pauseFrames = pauseSession.onLiveEvent(
                live(0L, new AgentEvent.RunPaused(RUN_KEY, "operator", "Paused by user", Instant.now())), 1L);
        assertEquals("[DONE]", pauseFrames.getLast().data());
        List<Map<String, Object>> pauseParts = parseDataFrames(pauseFrames.subList(0, pauseFrames.size() - 1));
        assertEquals(List.of("start", "data-ja-paused", "finish"),
                pauseParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("other", JsonMaps.getString(pauseParts.getLast(), "finishReason"));

        // 7. RunOutcomeUnknown closes open parts + error + finish("error") + [DONE].
        WireTranslationSession unknownSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> unknownFrames = new ArrayList<>();
        unknownFrames.addAll(unknownSession.onOpen());
        unknownFrames.addAll(unknownSession.onLiveEvent(
                live(0L, new AgentEvent.MessageDelta(RUN_KEY, "a1",
                        new AssistantMessageEvent.TextDelta(0, "partial", emptyAssistant(StopReason.STOP)))), 1L));
        unknownFrames.addAll(unknownSession.onLiveEvent(
                live(1L, new AgentEvent.RunOutcomeUnknown(RUN_KEY, "b-u", List.of("tc-1"))), 2L));
        assertEquals("[DONE]", unknownFrames.getLast().data());
        List<Map<String, Object>> unknownParts = parseDataFrames(unknownFrames.subList(0, unknownFrames.size() - 1));
        assertEquals(List.of("start", "text-start", "text-delta", "text-end", "error", "finish"),
                unknownParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("error", JsonMaps.getString(unknownParts.getLast(), "finishReason"));
    }

    @Test
    void verifiesResumedReplayStopReasonResetToolInputErrorDetailsFallbackAndNonCompletedEncode() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);

        // 1. M1: cursor-0 replay of run.suspended -> run.resumed -> message.end -> run.completed.
        AssistantMessage resumedMsg = new AssistantMessage(
                List.of(TextContent.of("AI SDK resumed final")),
                ModelApi.MOCK, "mock", "claude-test", null,
                new Usage(15L, 9L, 0L, 0L, 0L, 0L), StopReason.STOP, null,
                Instant.now(), Duration.ofMillis(5));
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
                        JsonMaps.of("batchId", "b-1"), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        List<WireFrame> replayed = new ArrayList<>();
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 3L, "message.end", "e-final", JsonMaps.empty(), Instant.now()), 1L));
        replayed.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 4L, "run.completed", null, JsonMaps.empty(), Instant.now()), 1L));
        assertEquals("[DONE]", replayed.getLast().data());
        List<Map<String, Object>> replayParts = parseDataFrames(replayed.subList(0, replayed.size() - 1));
        assertTrue(replayParts.stream().anyMatch(p -> "text-delta".equals(JsonMaps.getString(p, "type"))
                && "AI SDK resumed final".equals(JsonMaps.getString(p, "delta"))));
        Map<String, Object> replayFinish = replayParts.getLast();
        assertEquals("stop", JsonMaps.getString(replayFinish, "finishReason"));
        // Message-level usage captured and totalTokens fallback = 15 + 9 = 24.
        assertEquals(24, JsonMaps.getInt(JsonMaps.getObject(JsonMaps.getObject(replayFinish, "messageMetadata"), "usage"), "totalTokens"));
        assertTrue(replay.onHeartbeat().isEmpty(), "Post-terminal heartbeat must emit no frames");

        // 2. M3: stale lastStopReason=LENGTH resets on TurnStarted & DraftReset.
        WireTranslationSession resetSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        resetSession.onOpen();
        resetSession.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L);
        resetSession.onLiveEvent(live(1L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.Done(StopReason.LENGTH, emptyAssistant(StopReason.LENGTH)))), 1L);
        resetSession.onLiveEvent(live(2L, new AgentEvent.DraftReset(RUN_KEY, "a1", "a2", "retry")), 2L);
        resetSession.onLiveEvent(live(3L, new AgentEvent.MessageDelta(
                RUN_KEY, "a2", new AssistantMessageEvent.TextDelta(0, "ok", emptyAssistant(StopReason.STOP)))), 2L);
        List<WireFrame> resetFinishFrames = resetSession.onComplete(
                new WireCompletionContext(RUN_KEY, 1L, RunState.COMPLETED, true));
        List<Map<String, Object>> resetFinishParts = parseDataFrames(
                resetFinishFrames.subList(0, resetFinishFrames.size() - 1));
        assertEquals("stop", JsonMaps.getString(resetFinishParts.getLast(), "finishReason"));

        // 3. M8: onError closes unfinished tool-input-start with tool-input-error; replayToolExecutionEnd details fallback; input-only suspension -> "other".
        WireTranslationSession errToolSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> errFrames = new ArrayList<>();
        errFrames.addAll(errToolSession.onOpen());
        errFrames.addAll(errToolSession.onLiveEvent(live(0L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.ToolCallStart(
                        0, "tc-broken", "search", emptyAssistant(StopReason.TOOL_USE)))), 1L));
        errFrames.addAll(errToolSession.onError(JaException.providerError("boom", false, 502, null)));
        List<Map<String, Object>> errParts = parseDataFrames(errFrames.subList(0, errFrames.size() - 1));
        assertEquals(List.of("start", "tool-input-start", "tool-input-error", "error", "finish"),
                errParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());

        WireTranslationSession detailsSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> detailsFrames = detailsSession.onReplayedJournal(
                new JournalEvent(RUN_KEY, 1L, "tool.execution_end", null,
                        JsonMaps.builder()
                                .put("toolCallId", "tc-det")
                                .put("toolName", "inspect")
                                .put("result", JsonMaps.of("details", JsonMaps.of(
                                        "apiKey", "secret-val",
                                        "count", 3)))
                                .build(),
                        Instant.now()), 1L);
        List<Map<String, Object>> detailsParts = parseDataFrames(detailsFrames);
        Map<String, Object> outPart = detailsParts.getLast();
        assertEquals("tool-output-available", JsonMaps.getString(outPart, "type"));
        assertEquals("[redacted]", JsonMaps.getString(JsonMaps.getObject(outPart, "output"), "apiKey"));
        assertEquals(3, JsonMaps.getInt(JsonMaps.getObject(outPart, "output"), "count"));

        SuspensionBatch inputOnlyBatch = new SuspensionBatch(
                "batch-in", RUN_KEY, 1L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-in", 0, null,
                        new InputRequest("Ask", "Need info", JsonMaps.of("type", "object")),
                        null, ItemState.PENDING, null, null, null, null)),
                Instant.now(), null);
        WireTranslationSession inputSuspSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> inputSuspFrames = new ArrayList<>();
        inputSuspFrames.addAll(inputSuspSession.onOpen());
        inputSuspFrames.addAll(inputSuspSession.onLiveEvent(
                live(0L, new AgentEvent.SuspensionOpened(RUN_KEY, inputOnlyBatch)), 1L));
        inputSuspFrames.addAll(inputSuspSession.onLiveEvent(
                live(1L, new AgentEvent.RunSuspended(RUN_KEY, "batch-in", 0)), 2L));
        assertEquals("[DONE]", inputSuspFrames.getLast().data());
        List<Map<String, Object>> inputSuspParts = parseDataFrames(
                inputSuspFrames.subList(0, inputSuspFrames.size() - 1));
        assertEquals("other", JsonMaps.getString(inputSuspParts.getLast(), "finishReason"));

        // 4. M9: encodeResponse enforces requireCompletedResult on FAILED runs.
        AgentResult<String> failedResult = new AgentResult<>(
                RUN_KEY, RunState.FAILED, null, null, Usage.ZERO, RunAccounting.ZERO, 1,
                Duration.ofMillis(5), JaException.providerError("upstream 502", false, 502, null), "failed");
        assertEquals(JaErrorCode.PROVIDER_ERROR,
                assertThrows(JaException.class,
                        () -> adapter.encodeResponse(failedResult, ProtocolResponseOptions.defaults()))
                        .errorCode());

        // 5. Task 15: AiSdkChatRequest validation throws JaException.invalidArgument.
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class,
                        () -> new AiSdkChatRequest.UiMessage(null, " ", null, null)).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT,
                assertThrows(JaException.class,
                        () -> new AiSdkChatRequest.UiPart(" ", null, null, null, null, null)).errorCode());
    }

    @Test
    void verifiesMultiWaitCrossWaitReplayAndLiveWaitRace() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);
        AssistantMessage turn1Msg = new AssistantMessage(
                List.of(TextContent.of("Turn 1 before b1")),
                ModelApi.MOCK, "mock", "claude-test", null,
                Usage.ZERO, StopReason.TOOL_USE, null, Instant.now(), Duration.ofMillis(5));
        SuspensionBatch batch2 = new SuspensionBatch(
                "b2", RUN_KEY, 2L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-2", 0, "int-2",
                        new ApprovalRequest("tc-2", "deploy", JsonMaps.empty(), "Approve b2"),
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
                return "e-t1".equals(entryId) ? Optional.of(turn1Msg) : Optional.empty();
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
                return 7L;
            }
        };

        // 1. SUSPENDED(b1) -> RESUMED -> PAUSED -> SUSPENDED(b2):
        //    suspension.opened(b1) must NOT hydrate or emit b2 during turn 1,
        //    and run.suspended(b1) / run.paused must NOT terminate early!
        WireTranslationSession replay = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        List<WireFrame> turn1Frames = new ArrayList<>();
        turn1Frames.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 1L, "message.end", "e-t1", JsonMaps.empty(), Instant.now()), 1L));
        List<WireFrame> b1OpenFrames = replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "suspension.opened", null,
                        JsonMaps.of("batchId", "b1"), Instant.now()), 1L);
        assertTrue(b1OpenFrames.isEmpty(), "Stale suspension.opened(b1) must NOT emit b2 during turn 1");
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 3L, "run.suspended", null,
                        JsonMaps.of("batchId", "b1"), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 4L, "run.resumed", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());
        assertTrue(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 5L, "run.paused", null, JsonMaps.empty(), Instant.now()), 1L).isEmpty());

        List<WireFrame> b2Frames = new ArrayList<>();
        b2Frames.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 6L, "suspension.opened", null,
                        JsonMaps.of("batchId", "b2"), Instant.now()), 1L));
        b2Frames.addAll(replay.onReplayedJournal(
                new JournalEvent(RUN_KEY, 7L, "run.suspended", null,
                        JsonMaps.of("batchId", "b2"), Instant.now()), 1L));
        assertEquals("[DONE]", b2Frames.getLast().data());
        List<Map<String, Object>> b2Parts = parseDataFrames(b2Frames.subList(0, b2Frames.size() - 1));
        long b2ApprovalCount = b2Parts.stream()
                .filter(p -> "tool-approval-request".equals(JsonMaps.getString(p, "type"))
                        && "b2:it-2".equals(JsonMaps.getString(p, "approvalId")))
                .count();
        assertEquals(1L, b2ApprovalCount);
        assertEquals("finish", JsonMaps.getString(b2Parts.getLast(), "type"));
        assertEquals("tool-calls", JsonMaps.getString(b2Parts.getLast(), "finishReason"));
        assertTrue(turn1Frames.stream().anyMatch(f -> f.data().contains("Turn 1 before b1")));

        // 2. Live race: stale RunSuspended(b1) & RunPaused must NOT terminate stream.
        WireTranslationSession liveRace = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), multiWaitLookup));
        assertTrue(liveRace.onLiveEvent(
                live(0L, new AgentEvent.RunSuspended(RUN_KEY, "b1", 0)), 3L).isEmpty());
        assertTrue(liveRace.onLiveEvent(
                live(1L, new AgentEvent.RunPaused(RUN_KEY, "op", "old", Instant.now())), 5L).isEmpty());
        List<WireFrame> liveB2 = liveRace.onLiveEvent(
                live(2L, new AgentEvent.RunSuspended(RUN_KEY, "b2", 1)), 7L);
        assertEquals("[DONE]", liveB2.getLast().data());
        List<Map<String, Object>> liveB2Parts = parseDataFrames(liveB2.subList(0, liveB2.size() - 1));
        assertTrue(liveB2Parts.stream().anyMatch(p -> "tool-approval-request".equals(JsonMaps.getString(p, "type"))
                && "b2:it-2".equals(JsonMaps.getString(p, "approvalId"))));
    }

    @Test
    void verifiesSecondPassAiSdkFramingAndStateFixes() {
        AiSdkProtocolAdapter adapter = new AiSdkProtocolAdapter(CODEC);

        // 1. onComplete(SUSPENDED) hydrates & emits suspension batch BEFORE finish-step/finish/[DONE],
        //    deduplicated by emittedSuspensionBatches.
        SuspensionBatch openBatch = new SuspensionBatch(
                "b-oncomplete", RUN_KEY, 1L, SuspensionState.OPEN,
                List.of(new SuspensionItem("it-oc", 0, "int-oc",
                        new ApprovalRequest("tc-oc", "approve_me", JsonMaps.empty(), "Confirm"),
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
                return Optional.of(openBatch);
            }
        };
        WireTranslationSession onCompleteSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START, Map.of(), suspLookup));
        List<WireFrame> ocFrames = new ArrayList<>();
        ocFrames.addAll(onCompleteSession.onOpen());
        ocFrames.addAll(onCompleteSession.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        ocFrames.addAll(onCompleteSession.onComplete(
                new WireCompletionContext(RUN_KEY, 1L, RunState.SUSPENDED, true)));
        assertEquals("[DONE]", ocFrames.getLast().data());
        List<Map<String, Object>> ocParts = parseDataFrames(ocFrames.subList(0, ocFrames.size() - 1));
        assertEquals(List.of("start", "start-step", "tool-approval-request", "finish-step", "finish"),
                ocParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("b-oncomplete:it-oc", JsonMaps.getString(ocParts.get(2), "approvalId"));
        assertEquals("tool-calls", JsonMaps.getString(ocParts.get(4), "finishReason"));

        // 2. handleTurnEnd closes unfinished tool-input-start with tool-input-error BEFORE finish-step.
        WireTranslationSession turnEndSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> teFrames = new ArrayList<>();
        teFrames.addAll(turnEndSession.onOpen());
        teFrames.addAll(turnEndSession.onLiveEvent(live(0L, new AgentEvent.TurnStarted(RUN_KEY, 0, MODEL)), 1L));
        teFrames.addAll(turnEndSession.onLiveEvent(live(1L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.ToolCallStart(
                        0, "tc-unfinished", "search", emptyAssistant(StopReason.TOOL_USE)))), 1L));
        teFrames.addAll(turnEndSession.onLiveEvent(live(2L, new AgentEvent.TurnEnd(
                RUN_KEY, 0, emptyAssistant(StopReason.STOP), List.of())), 2L));
        List<Map<String, Object>> teParts = parseDataFrames(teFrames);
        assertEquals(List.of("start", "start-step", "tool-input-start", "tool-input-error", "finish-step"),
                teParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
        assertEquals("Tool input did not complete", JsonMaps.getString(teParts.get(3), "errorText"));

        // 3. replayToolExecutionEnd closes active reasoning/text parts BEFORE tool input/output backfill.
        WireTranslationSession replayToolSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        List<WireFrame> rtFrames = new ArrayList<>();
        rtFrames.addAll(replayToolSession.onOpen());
        rtFrames.addAll(replayToolSession.onLiveEvent(live(0L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.TextDelta(
                        0, "Working...", emptyAssistant(StopReason.TOOL_USE)))), 1L));
        rtFrames.addAll(replayToolSession.onReplayedJournal(
                new JournalEvent(RUN_KEY, 2L, "tool.execution_end", null,
                        JsonMaps.builder()
                                .put("toolCallId", "tc-replay-1")
                                .put("toolName", "lookup")
                                .put("result", JsonMaps.of("content", List.of(JsonMaps.of("text", "done"))))
                                .build(),
                        Instant.now()), 1L));
        List<Map<String, Object>> rtParts = parseDataFrames(rtFrames);
        assertEquals(List.of(
                "start",
                "text-start",
                "text-delta",
                "text-end",
                "tool-input-start",
                "tool-input-available",
                "tool-output-available"),
                rtParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());

        // 4. closeUnfinishedToolInputs removes toolCallId from toolInputStarted so retried turn
        //    reusing the same toolCallId emits a fresh tool-input-start.
        WireTranslationSession retryReuseSession = adapter.streamTranslator(ProtocolStreamOptions.defaults())
                .open(new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START));
        ToolCall reusedCall = ToolCall.of("tc-reuse", "search", JsonMaps.of("q", "ja"));
        List<WireFrame> rrFrames = new ArrayList<>();
        rrFrames.addAll(retryReuseSession.onOpen());
        rrFrames.addAll(retryReuseSession.onLiveEvent(live(0L, new AgentEvent.MessageDelta(
                RUN_KEY, "a1", new AssistantMessageEvent.ToolCallStart(
                        0, "tc-reuse", "search", emptyAssistant(StopReason.TOOL_USE)))), 1L));
        rrFrames.addAll(retryReuseSession.onLiveEvent(
                live(1L, new AgentEvent.DraftReset(RUN_KEY, "a1", "a2", "retry")), 2L));
        rrFrames.addAll(retryReuseSession.onLiveEvent(live(2L, new AgentEvent.MessageDelta(
                RUN_KEY, "a2", new AssistantMessageEvent.ToolCallStart(
                        0, "tc-reuse", "search", emptyAssistant(StopReason.TOOL_USE)))), 2L));
        rrFrames.addAll(retryReuseSession.onLiveEvent(live(3L, new AgentEvent.MessageDelta(
                RUN_KEY, "a2", new AssistantMessageEvent.ToolCallEnd(
                        0, reusedCall, emptyAssistant(StopReason.TOOL_USE)))), 2L));
        List<Map<String, Object>> rrParts = parseDataFrames(rrFrames);
        assertEquals(List.of(
                "start",
                "tool-input-start",
                "tool-input-error",
                "tool-input-start",
                "tool-input-available"),
                rrParts.stream().map(p -> JsonMaps.getString(p, "type")).toList());
    }

    /** Parses every emitted {@link WireFrame.Kind#DATA} frame and asserts unnamed SSE framing. */
    private static List<Map<String, Object>> parseDataFrames(List<WireFrame> frames) {
        List<Map<String, Object>> parsed = new ArrayList<>(frames.size());
        for (WireFrame frame : frames) {
            assertEquals(WireFrame.Kind.DATA, frame.kind());
            assertNull(frame.event(), "AI SDK stream frames must not carry an event: name");
            parsed.add(CODEC.parseObject(frame.data()));
        }
        return parsed;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return assertInstanceOf(Map.class, value);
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
                "claude-test",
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
                "claude-test",
                null,
                new Usage(10, 20, 2, 0, 5, 30),
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ofMillis(12));
        return new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                message,
                text,
                message.usage(),
                RunAccounting.ZERO,
                2,
                Duration.ofMillis(12),
                null,
                "completed");
    }
}
