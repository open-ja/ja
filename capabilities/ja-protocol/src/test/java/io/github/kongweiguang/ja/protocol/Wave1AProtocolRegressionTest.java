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
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.agui.AgUiProtocolAdapter;
import io.github.kongweiguang.ja.protocol.aisdk.AiSdkProtocolAdapter;
import io.github.kongweiguang.ja.protocol.anthropic.AnthropicMessagesProtocolAdapter;
import io.github.kongweiguang.ja.protocol.openai.OpenAiChatProtocolAdapter;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for Wave 1A {@code ja-protocol} fixes: interleaved parallel tool calls in
 * Anthropic SSE, blank-ID tool call start deferral, and DNS-resolved SSRF blocking.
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
                0, new ToolCall("call_a", "tool_a", JsonObject.builder().put("a", 1).build(), null), partial), 5));
        all.addAll(emit(session, new AssistantMessageEvent.ToolCallEnd(
                1, new ToolCall("call_b", "tool_b", JsonObject.builder().put("b", 2).build(), null), partial), 6));

        List<String> startedIds = new ArrayList<>();
        List<String> deltas = new ArrayList<>();
        for (WireFrame frame : all) {
            if ("content_block_start".equals(frame.event())) {
                JsonObject obj = CODEC.parseObject(frame.data());
                JsonObject block = obj.getObject("content_block");
                if (block != null && "tool_use".equals(block.getString("type"))) {
                    startedIds.add(block.getString("id"));
                }
            } else if ("content_block_delta".equals(frame.event())) {
                JsonObject obj = CODEC.parseObject(frame.data());
                JsonObject delta = obj.getObject("delta");
                if (delta != null && "input_json_delta".equals(delta.getString("type"))) {
                    deltas.add(delta.getString("partial_json"));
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
                    0, new ToolCall("real_1", "lookup", JsonObject.builder().put("x", 9).build(), null), partial), 3));
            String joined = all.stream().map(WireFrame::data).reduce("", String::concat);
            assertTrue(joined.contains("real_1"), "Missing real_1 for " + adapter.protocolId());
            assertFalse(joined.contains("\"id\":\"\""), "Found blank id in " + adapter.protocolId());
            assertFalse(joined.contains("\"toolCallId\":\"\""), "Found blank toolCallId in " + adapter.protocolId());
        }
    }

    /** Verifies ProtocolMediaGuard rejects hostnames whose DNS resolution points to private/loopback IPs. */
    @Test
    void mediaGuardBlocksDnsResolvedPrivateAndLoopbackAddresses() {
        ProtocolMediaPolicy policy = new ProtocolMediaPolicy(true, 1024 * 1024);
        assertThrows(JaException.class, () -> ProtocolMediaGuard.validateRemoteMediaUrl(
                "https://rebind.evil.test/a.png",
                policy,
                host -> new InetAddress[] {InetAddress.getByAddress(new byte[] {127, 0, 0, 1})}));
        assertThrows(JaException.class, () -> ProtocolMediaGuard.validateRemoteMediaUrl(
                "https://meta.evil.test/a.png",
                policy,
                host -> new InetAddress[] {
                    InetAddress.getByAddress(new byte[] {(byte) 169, (byte) 254, (byte) 169, (byte) 254})
                }));
        assertTrue(ProtocolMediaGuard.isBlockedHost(
                "unresolvable.test",
                host -> {
                    throw new UnknownHostException(host);
                },
                true));
        assertEquals("https://public.cdn.test/a.png", ProtocolMediaGuard.validateRemoteMediaUrl(
                "https://public.cdn.test/a.png",
                policy,
                host -> new InetAddress[] {InetAddress.getByAddress(new byte[] {93, (byte) 184, (byte) 216, 34})})
                .toString());
    }

    /** Verifies empty DNS labels, IPv6 zone IDs, and 6to4/Teredo tunneling prefixes are blocked. */
    @Test
    void mediaGuardBlocksEmptyLabelsZoneIdsAndTunnelPrefixes() {
        ProtocolMediaPolicy policy = new ProtocolMediaPolicy(true, 1024 * 1024);
        List<String> blockedUrls = List.of(
                "http://foo..bar/a.png",
                "http://.example.com/a.png",
                "http://[2606:2800:220:1::1%25lo]/a.png",
                "http://[2002:7f00:0001::1]/a.png",
                "http://[2001:0000::1]/a.png");
        for (String url : blockedUrls) {
            assertThrows(
                    JaException.class,
                    () -> ProtocolMediaGuard.validateRemoteMediaUrl(
                            url,
                            policy,
                            host -> {
                                throw new UnknownHostException(host);
                            }),
                    "Expected SSRF guard to block " + url);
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
                JsonObject.builder().put("stopReason", "stop_sequence").build(),
                T0);
        JournalEvent completed = new JournalEvent(
                RUN_KEY, 2L, "run.completed", null, JsonObject.empty(), T0);

        List<WireFrame> frames = new ArrayList<>();
        frames.addAll(session.onReplayedJournal(callEnded, 1L));
        frames.addAll(session.onReplayedJournal(completed, 1L));

        String stopReason = null;
        for (WireFrame frame : frames) {
            if ("message_delta".equals(frame.event())) {
                JsonObject delta = CODEC.parseObject(frame.data()).getObject("delta");
                if (delta != null) {
                    stopReason = delta.getString("stop_reason");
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
