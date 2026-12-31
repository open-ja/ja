/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.delivery.WireTranslationSession;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.agui.AgUiProtocolAdapter;
import io.github.kongweiguang.ja.protocol.aisdk.AiSdkProtocolAdapter;
import io.github.kongweiguang.ja.protocol.anthropic.AnthropicMessagesProtocolAdapter;
import io.github.kongweiguang.ja.protocol.openai.OpenAiChatProtocolAdapter;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for Wave 1A {@code ja-protocol} fixes: interleaved parallel tool calls in
 * Anthropic SSE, blank-ID tool call start deferral, and pluggable {@link MediaUrlPolicy} checks.
 *
 * @author kongweiguang
 */
class Wave1AProtocolRegressionTest {
    private static final JsonCodec CODEC = new JacksonJsonCodec();
    private static final RunKey RUN_KEY =
            new RunKey(new SessionKey("t1", "u1", "s1"), "run-wave1a");
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    /** Verifies interleaved parallel tool calls do not corrupt each other's JSON arguments. */
    @Test
    void anthropicStreamSessionIsolatesInterleavedParallelToolCalls() {
        ProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        WireSessionContext context = new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults()).open(context);

        AssistantMessage partial = new AssistantMessage(
                List.of(), "anthropic", "p", "claude", "m1",
                Usage.ZERO, StopReason.STOP, null, T0, Duration.ZERO);

        List<WireFrame> all = new ArrayList<>();
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallStart(0, "call_a", "tool_a", partial), 1));
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallStart(1, "call_b", "tool_b", partial), 2));
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallDelta(0, "{\"a\":1}", partial), 3));
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallDelta(1, "{\"b\":2}", partial), 4));
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallEnd(
                0, new ToolCall("call_a", "tool_a", JsonMaps.of("a", 1), null), partial), 5));
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallEnd(
                1, new ToolCall("call_b", "tool_b", JsonMaps.of("b", 2), null), partial), 6));

        List<String> startedIds = new ArrayList<>();
        List<String> deltas = new ArrayList<>();
        for (WireFrame frame : all) {
            if ("content_block_start".equals(frame.event())) {
                Map<String, Object> obj = CODEC.parseObject(frame.data());
                Map<String, Object> block = JsonMaps.getObject(obj, "content_block");
                if (block != null && "tool_use".equals(JsonMaps.getString(block, "type"))) {
                    startedIds.add(JsonMaps.getString(block, "id"));
                }
            } else if ("content_block_delta".equals(frame.event())) {
                Map<String, Object> obj = CODEC.parseObject(frame.data());
                Map<String, Object> delta = JsonMaps.getObject(obj, "delta");
                if (delta != null && "input_json_delta".equals(JsonMaps.getString(delta, "type"))) {
                    deltas.add(JsonMaps.getString(delta, "partial_json"));
                }
            }
        }
        assertEquals(List.of("call_a", "call_b"), startedIds);
        assertEquals(List.of("{\"a\":1}", "{\"b\":2}"), deltas);
    }

    /** Verifies blank-ID placeholder ToolCallStart never emits a duplicate empty-ID tool call. */
    @Test
    void allStreamSessionsDeferBlankIdToolCallStart() {
        AssistantMessage partial = new AssistantMessage(
                List.of(), "openai", "p", "gpt", "m1",
                Usage.ZERO, StopReason.STOP, null, T0, Duration.ZERO);
        for (ProtocolAdapter adapter : List.of(
                new AnthropicMessagesProtocolAdapter(CODEC),
                new OpenAiChatProtocolAdapter(CODEC),
                new AgUiProtocolAdapter(CODEC),
                new AiSdkProtocolAdapter(CODEC))) {
            WireSessionContext context = new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START);
            WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults()).open(context);
            List<WireFrame> all = new ArrayList<>();
            all.addAll(emit(session, new AssistantMessageEvent.ToolCallStart(0, "", "", partial), 1));
            all.addAll(emit(session, new AssistantMessageEvent.ToolCallDelta(0, "{\"x\":9}", partial), 2));
            all.addAll(emit(session, new AssistantMessageEvent.ToolCallEnd(
                    0, new ToolCall("real_1", "lookup", JsonMaps.of("x", 9), null), partial), 3));
            String joined = all.stream().map(WireFrame::data).reduce("", String::concat);
            assertTrue(joined.contains("real_1"), "Missing real_1 for " + adapter.protocolId());
            assertFalse(joined.contains("\"id\":\"\""), "Found blank id in " + adapter.protocolId());
            assertFalse(joined.contains("\"toolCallId\":\"\""), "Found blank toolCallId in " + adapter.protocolId());
        }
    }

    /** Verifies ProtocolMediaGuard enforces default checks and delegates custom rules to MediaUrlPolicy. */
    @Test
    void mediaGuardDelegatesCustomRulesToMediaUrlPolicy() {
        ProtocolMediaPolicy policy = new ProtocolMediaPolicy(true, 1024 * 1024);
        List<String> seen = new ArrayList<>();
        MediaUrlPolicy allowlist = url -> {
            seen.add(url.getHost());
            if (!"public.cdn.test".equals(url.getHost())) {
                throw JaException.invalidArgument("Disallowed host: " + url.getHost());
            }
        };
        // Built-in local/private checks reject before invoking custom MediaUrlPolicy.
        assertThrows(JaException.class, () -> ProtocolMediaGuard.validateRemoteMediaUrl(
                "http://127.0.0.1/a.png", policy, allowlist));
        assertThrows(JaException.class, () -> ProtocolMediaGuard.validateRemoteMediaUrl(
                "http://169.254.169.254/latest/meta-data", policy, allowlist));
        assertTrue(seen.isEmpty());

        assertThrows(JaException.class, () -> ProtocolMediaGuard.validateRemoteMediaUrl(
                "https://other.example.test/a.png", policy, allowlist));
        assertEquals("https://public.cdn.test/a.png", ProtocolMediaGuard.validateRemoteMediaUrl(
                "https://public.cdn.test/a.png", policy, allowlist).toString());
        assertEquals(List.of("other.example.test", "public.cdn.test"), seen);
    }

    /** Verifies empty DNS labels and IPv6 zone IDs are blocked by default. */
    @Test
    void mediaGuardBlocksEmptyLabelsAndZoneIds() {
        ProtocolMediaPolicy policy = new ProtocolMediaPolicy(true, 1024 * 1024);
        List<String> blockedUrls = List.of(
                "http://foo..bar/a.png",
                "http://.example.com/a.png",
                "http://[2606:2800:220:1::1%25lo]/a.png");
        for (String url : blockedUrls) {
            assertThrows(
                    JaException.class,
                    () -> ProtocolMediaGuard.validateRemoteMediaUrl(url, policy),
                    "Expected default media guard to block " + url);
        }
    }

    /** Verifies replayed model.call_ended restores rawStopReason so Anthropic emits stop_sequence. */
    @Test
    void replayedModelCallEndedRestoresRawStopReason() {
        ProtocolAdapter adapter = new AnthropicMessagesProtocolAdapter(CODEC);
        WireSessionContext context = new WireSessionContext(RUN_KEY, 1L, DeliveryCursor.START);
        WireTranslationSession session = adapter.streamTranslator(ProtocolStreamOptions.defaults()).open(context);

        JournalEvent callEnded = new JournalEvent(
                RUN_KEY,
                1L,
                "model.call_ended",
                null,
                JsonMaps.of("stopReason", "stop_sequence"),
                T0);
        JournalEvent completed = new JournalEvent(
                RUN_KEY, 2L, "run.completed", null, JsonMaps.empty(), T0);

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onReplayedJournal(callEnded, 1L));
        frames.addAll(session.onReplayedJournal(completed, 1L));

        String stopReason = null;
        for (WireFrame frame : frames) {
            if ("message_delta".equals(frame.event())) {
                Map<String, Object> delta = JsonMaps.getObject(CODEC.parseObject(frame.data()), "delta");
                if (delta != null) {
                    stopReason = JsonMaps.getString(delta, "stop_reason");
                }
            }
        }
        assertEquals("stop_sequence", stopReason);
    }

    private static List<WireFrame> emit(
            WireTranslationSession session, AssistantMessageEvent delta, long seq) {
        AgentEvent.MessageDelta event = new AgentEvent.MessageDelta(RUN_KEY, "e-" + seq, delta);
        return session.onLiveEvent(new LiveRunEvent(RUN_KEY, 1L, seq, null, event), 0L);
    }
}
