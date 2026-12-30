/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.web;

import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.MAPPER;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.dataOf;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.eventIdOf;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.eventNameOf;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.hasEventName;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.retryOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.kongweiguang.ja.agent.delivery.DefaultWireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.WireCompletionContext;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireTranslationSession;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.RecordingEmitter;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.RecordingJournal;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.StubRun;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.TestSseBridge;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter.DataWithMediaType;

/**
 * Verifies the thin {@link AgentSseBridge} delegates replay, dual-cursor handling, gap frames,
 * heartbeats, suspension completion, and disconnect isolation directly to core {@link EventDelivery}
 * (SP04, SP05, SP06, SP07).
 *
 * @author kongweiguang
 */
class AgentSseBridgeTest {
    private static final Instant NOW = Instant.parse("2026-12-22T07:00:00Z");
    private static final RunKey RUN_KEY = RunKey.of(new SessionKey("t1", "u1", "s1"), "run-1");
    private static final long STREAM_EPOCH = 42L;

    /** Replays milestones strictly after {@code Last-Event-ID} and delivers live terminal completion. */
    @Test
    void replaysFromJournalCursorAndStreamsLiveCompletion() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);

        journal.append(new JournalEvent(RUN_KEY, 1L, "run.started", "e1", JsonObject.empty(), NOW));
        journal.append(new JournalEvent(
                RUN_KEY, 2L, "turn.started", "e2", JsonObject.builder().put("turnIndex", 1).build(), NOW));

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            assertThat(bridge.delivery()).isSameAs(delivery);
            assertThat(bridge.streamEpoch()).isEqualTo(STREAM_EPOCH);
            RecordingEmitter emitter = bridge.emitter();
            bridge.bridge(RUN_KEY, "1:" + STREAM_EPOCH + ":0", Duration.ofSeconds(5L));
            emitter.awaitFrames(1);

            AgentResult<String> result = new AgentResult<>(
                    RUN_KEY, RunState.COMPLETED, null, "ok", Usage.ZERO,
                    RunAccounting.ZERO, 1, Duration.ofMillis(10L), null, "done");
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY, STREAM_EPOCH, 1L, null, new AgentEvent.RunCompleted(RUN_KEY, result)));

            emitter.awaitFrames(2);
            emitter.awaitCompletion();

            List<String> frames = emitter.frames();
            assertThat(eventNameOf(frames.get(0))).isEqualTo("turn.started");
            assertThat(eventIdOf(frames.get(0))).isEqualTo("2:" + STREAM_EPOCH + ":0");
            assertThat(eventNameOf(frames.get(1))).isEqualTo("run.completed");
            assertThat(eventIdOf(frames.get(1))).isEqualTo("2:" + STREAM_EPOCH + ":1");
            assertThat(bridge.activeConnectionCount()).isZero();
        }
    }

    /** Emits an explicit {@code stream.gap} frame when the client's stream epoch changed. */
    @Test
    void emitsGapFrameWhenStreamEpochChanges() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            assertThat(bridge.delivery()).isSameAs(delivery);
            assertThat(bridge.streamEpoch()).isEqualTo(STREAM_EPOCH);
            RecordingEmitter emitter = bridge.emitter();
            bridge.bridge(RUN_KEY, new DeliveryCursor(0L, 99L, 5L), Duration.ofSeconds(5L));
            emitter.awaitFrames(1);

            String frame = emitter.frames().get(0);
            assertThat(eventNameOf(frame)).isEqualTo("stream.gap");
            JsonNode payload = MAPPER.readTree(dataOf(frame));
            assertThat(payload.path("reason").asText()).isEqualTo("stream_epoch_changed");
        }
    }

    /** Emits keep-alive heartbeats while a stream remains idle. */
    @Test
    void emitsHeartbeatWhileIdle() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofMillis(40L))) {
            RecordingEmitter emitter = bridge.emitter();
            bridge.bridge(RUN_KEY, (String) null, Duration.ofSeconds(5L));
            emitter.awaitFrames(1);
            assertThat(eventNameOf(emitter.frames().get(0))).isEqualTo("heartbeat");
            assertThat(dataOf(emitter.frames().get(0))).isEqualTo("{}");
        }
    }

    /** Completes the HTTP connection cleanly when a {@code run.suspended} milestone is emitted (SP06). */
    @Test
    void completesEmitterOnRunSuspended() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            assertThat(bridge.delivery()).isSameAs(delivery);
            assertThat(bridge.streamEpoch()).isEqualTo(STREAM_EPOCH);
            RecordingEmitter emitter = bridge.emitter();
            bridge.bridge(RUN_KEY, (String) null, Duration.ofSeconds(5L));
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY, STREAM_EPOCH, 1L, null, new AgentEvent.RunSuspended(RUN_KEY, "batch-1", 1)));

            emitter.awaitFrames(1);
            emitter.awaitCompletion();
            assertThat(eventNameOf(emitter.frames().get(0))).isEqualTo("run.suspended");
            assertThat(bridge.activeConnectionCount()).isZero();
        }
    }

    /** Disconnect, timeout, error, and bridge close detach only the subscription without aborting runs. */
    @Test
    void disconnectTimeoutErrorAndCloseNeverAbortUnderlyingRun() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        StubRun run = new StubRun(RUN_KEY);

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            bridge.bridge(run, (String) null, Duration.ofSeconds(5L));
            assertThat(bridge.activeConnectionCount()).isEqualTo(1);
            bridge.emitter().fireCompletion();
            assertThat(bridge.activeConnectionCount()).isZero();
            assertThat(channel.subscriberCount(RUN_KEY)).isZero();
        }

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            bridge.bridge(run, (String) null, Duration.ofSeconds(5L));
            bridge.emitter().fireTimeout();
            bridge.emitter().awaitCompletion();
            assertThat(bridge.activeConnectionCount()).isZero();
            assertThat(channel.subscriberCount(RUN_KEY)).isZero();
        }

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            bridge.bridge(run, (String) null, Duration.ofSeconds(5L));
            bridge.emitter().fireError(new RuntimeException("boom"));
            assertThat(bridge.activeConnectionCount()).isZero();
            assertThat(channel.subscriberCount(RUN_KEY)).isZero();
        }

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            bridge.bridge(run, (String) null, Duration.ofSeconds(5L));
            assertThat(bridge.activeConnectionCount()).isEqualTo(1);
            bridge.close();
            assertThat(bridge.activeConnectionCount()).isZero();
            assertThat(channel.subscriberCount(RUN_KEY)).isZero();
        }

        assertThat(run.abortCalls()).isZero();
    }

    /**
     * Detaches quietly on client disconnect {@link java.io.IOException} without invoking
     * {@code onError}, attempting a second write on the broken pipe, or failing the channel.
     */
    @Test
    void brokenEmitterWriteDetachesWithoutFailingChannel() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        AtomicInteger onErrorCalls = new AtomicInteger();

        WireEventTranslator translator = context -> new WireTranslationSession() {
            @Override
            public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
                return List.of(WireFrame.data("{\"turn\":0}"));
            }

            @Override
            public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
                return List.of();
            }

            @Override
            public List<WireFrame> onGap(
                    RunKey runKey, long expectedCursor, long highWatermark, String reason) {
                return List.of();
            }

            @Override
            public List<WireFrame> onHeartbeat() {
                return List.of();
            }

            @Override
            public List<WireFrame> onError(Throwable error) {
                onErrorCalls.incrementAndGet();
                return List.of(WireFrame.data("{\"error\":\"should-not-write\"}"));
            }
        };

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            assertThat(bridge.delivery()).isSameAs(delivery);
            assertThat(bridge.streamEpoch()).isEqualTo(STREAM_EPOCH);
            RecordingEmitter emitter = bridge.emitter();
            emitter.failNextSends();
            bridge.bridge(RUN_KEY, DeliveryCursor.START, Duration.ofSeconds(5L), translator);

            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY,
                    STREAM_EPOCH,
                    1L,
                    null,
                    new AgentEvent.TurnStarted(RUN_KEY, 0, ModelRef.mock("m1"))));
            awaitCondition(
                    () -> bridge.activeConnectionCount() == 0
                            && channel.subscriberCount(RUN_KEY) == 0
                            && delivery.activeSubscriptionCount() == 0,
                    "broken emitter detached cleanly");

            assertThat(emitter.sendAttempts()).isEqualTo(1);
            assertThat(onErrorCalls.get()).isZero();
            assertThat(emitter.failure()).isNull();
            assertThat(bridge.activeConnectionCount()).isZero();

            // Subsequent live publishing on the channel remains unaffected.
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY,
                    STREAM_EPOCH,
                    2L,
                    null,
                    new AgentEvent.TurnStarted(RUN_KEY, 1, ModelRef.mock("m1"))));
            assertThat(emitter.sendAttempts()).isEqualTo(1);
        }
    }

    /** Clamps caller-requested SSE timeouts down to the bridge's configured {@code maxTimeout}. */
    @Test
    void clampsCallerTimeoutToConfiguredMaxTimeout() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);

        try (TestSseBridge bridge = new TestSseBridge(
                delivery, Duration.ofSeconds(15L), Duration.ofSeconds(2L))) {
            assertThat(bridge.maxTimeout()).isEqualTo(Duration.ofSeconds(2L));
            bridge.bridge(RUN_KEY, (String) null, Duration.ofMinutes(30L));
            assertThat(bridge.lastRequestedTimeout()).isEqualTo(Duration.ofSeconds(2L));
            bridge.emitter().fireCompletion();
        }
    }

    /** Emits all four {@link WireFrame.Kind} variants with accurate SSE framing and media types. */
    @Test
    void emitsAllFourWireFrameKindsWithoutCorruptingRawSentinels() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);

        WireEventTranslator translator = context -> new WireTranslationSession() {
            @Override
            public List<WireFrame> onOpen() {
                return List.of(
                        WireFrame.namedEvent("id-1", "custom.named", "{\"a\":1}", 2500L),
                        new WireFrame(WireFrame.Kind.DATA, "id-2", null, "{\"delta\":\"hi\"}", 1500L),
                        WireFrame.comment("keep-alive"));
            }

            @Override
            public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
                return List.of();
            }

            @Override
            public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
                return List.of();
            }

            @Override
            public List<WireFrame> onGap(
                    RunKey runKey, long expectedCursor, long highWatermark, String reason) {
                return List.of();
            }

            @Override
            public List<WireFrame> onHeartbeat() {
                return List.of(WireFrame.comment("ping"));
            }

            @Override
            public List<WireFrame> onComplete(WireCompletionContext completionContext) {
                return List.of(WireFrame.rawData("[DONE]"));
            }
        };

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            RecordingEmitter emitter = bridge.emitter();
            bridge.bridge(RUN_KEY, DeliveryCursor.START, Duration.ofSeconds(5L), translator);
            emitter.awaitFrames(3);

            AgentResult<String> result = new AgentResult<>(
                    RUN_KEY, RunState.COMPLETED, null, "ok", Usage.ZERO,
                    RunAccounting.ZERO, 1, Duration.ofMillis(10L), null, "done");
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY, STREAM_EPOCH, 1L, null, new AgentEvent.RunCompleted(RUN_KEY, result)));

            emitter.awaitFrames(4);
            emitter.awaitCompletion();

            List<String> frames = emitter.frames();
            List<List<DataWithMediaType>> items = emitter.frameItems();

            // 1. NAMED_EVENT (TEXT_PLAIN avoids double-quoting pre-serialized JSON)
            assertThat(eventNameOf(frames.get(0))).isEqualTo("custom.named");
            assertThat(eventIdOf(frames.get(0))).isEqualTo("id-1");
            assertThat(retryOf(frames.get(0))).isEqualTo("2500");
            assertThat(dataOf(frames.get(0))).isEqualTo("{\"a\":1}");
            assertThat(mediaTypeOfPayload(items.get(0), "{\"a\":1}"))
                    .isEqualTo(MediaType.TEXT_PLAIN);

            // 2. DATA (unnamed pre-serialized JSON sent as TEXT_PLAIN with id and retry)
            assertThat(hasEventName(frames.get(1))).isFalse();
            assertThat(eventIdOf(frames.get(1))).isEqualTo("id-2");
            assertThat(retryOf(frames.get(1))).isEqualTo("1500");
            assertThat(dataOf(frames.get(1))).isEqualTo("{\"delta\":\"hi\"}");
            assertThat(mediaTypeOfPayload(items.get(1), "{\"delta\":\"hi\"}"))
                    .isEqualTo(MediaType.TEXT_PLAIN);

            // 3. COMMENT (no event: and no data:)
            assertThat(hasEventName(frames.get(2))).isFalse();
            assertThat(frames.get(2)).doesNotContain("data:");
            assertThat(frames.get(2)).contains(":keep-alive");

            // 4. RAW_DATA ([DONE] sent as TEXT_PLAIN, never JSON-quoted, no event:)
            assertThat(hasEventName(frames.get(3))).isFalse();
            assertThat(dataOf(frames.get(3))).isEqualTo("[DONE]");
            assertThat(mediaTypeOfPayload(items.get(3), "[DONE]"))
                    .isEqualTo(MediaType.TEXT_PLAIN);
        }
    }

    /** Routes all custom-translator bridge overloads cleanly and rejects null translators eagerly. */
    @Test
    void routesCustomTranslatorOverloadsAndRejectsNullTranslator() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        StubRun run = new StubRun(RUN_KEY);

        WireEventTranslator translator = context -> new WireTranslationSession() {
            @Override
            public List<WireFrame> onOpen() {
                return List.of(WireFrame.data("{\"cursor\":" + context.initialCursor().journalCursor() + "}"));
            }

            @Override
            public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
                return List.of();
            }

            @Override
            public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
                return List.of();
            }

            @Override
            public List<WireFrame> onGap(
                    RunKey runKey, long expectedCursor, long highWatermark, String reason) {
                return List.of();
            }

            @Override
            public List<WireFrame> onHeartbeat() {
                return List.of();
            }
        };

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            assertThatThrownBy(() -> bridge.bridge(RUN_KEY, DeliveryCursor.START, Duration.ofSeconds(5L), null))
                    .isInstanceOf(NullPointerException.class);
            assertThat(bridge.activeConnectionCount()).isZero();

            bridge.bridge(RUN_KEY, "7:" + STREAM_EPOCH + ":0", Duration.ofSeconds(5L), translator);
            bridge.emitter().awaitFrames(1);
            assertThat(dataOf(bridge.emitter().frames().get(0))).isEqualTo("{\"cursor\":7}");
            bridge.emitter().fireCompletion();
        }

        try (TestSseBridge bridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            bridge.bridge(run, "9:" + STREAM_EPOCH + ":0", Duration.ofSeconds(5L), translator);
            bridge.emitter().awaitFrames(1);
            assertThat(dataOf(bridge.emitter().frames().get(0))).isEqualTo("{\"cursor\":9}");
            bridge.emitter().fireCompletion();
            assertThat(run.abortCalls()).isZero();
        }
    }

    /** Polls a condition until true or a 5-second timeout expires. */
    private static void awaitCondition(BooleanSupplier condition, String label)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10L);
        }
        assertThat(condition.getAsBoolean()).as(label).isTrue();
    }

    /** Finds the {@link MediaType} attached to the recorded payload fragment matching {@code payload}. */
    private static MediaType mediaTypeOfPayload(List<DataWithMediaType> items, String payload) {
        return items.stream()
                .filter(item -> payload.equals(item.getData()))
                .map(DataWithMediaType::getMediaType)
                .findFirst()
                .orElse(null);
    }

    /** Creates a test delivery engine pinned to {@link #STREAM_EPOCH} with default limits. */
    private static EventDelivery delivery(
            RecordingJournal journal, InMemoryLiveEventChannel channel) {
        return new EventDelivery(
                journal,
                null,
                channel,
                new DefaultWireEventTranslator(new AgentEventWireCodec(new JacksonJsonCodec())),
                EventDeliveryOptions.defaults(),
                STREAM_EPOCH);
    }
}
