/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunEventJournal;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying {@link WireFrame} kinds, continuous mid-stream {@code live_sequence_gap}
 * detection, stateful {@link WireEventTranslator} fan-out (0/1/N frames), opening/completion hooks,
 * and isolated error-frame delivery.
 *
 * @author kongweiguang
 */
class EventDeliveryTranslatorTest {
    private static final JsonCodec JSON_CODEC = new JacksonJsonCodec();
    private static final RunKey RUN_KEY = RunKey.of(new SessionKey("t", "u", "s-tr"), "run-tr");

    /** Validates {@link WireFrame.Kind} factories, blank-event normalization, and argument guards. */
    @Test
    void wireFrameKindsAndFactoriesValidateCorrectly() {
        WireFrame named = WireFrame.of("1:2:3", "message.delta", "{\"a\":1}");
        assertEquals(WireFrame.Kind.NAMED_EVENT, named.kind());
        assertEquals("1:2:3", named.id());
        assertEquals("message.delta", named.event());
        assertEquals("{\"a\":1}", named.data());
        assertEquals(0L, named.retryMs());

        WireFrame withRetry = WireFrame.namedEvent("id-1", "heartbeat", "{}", 1500L);
        assertEquals(WireFrame.Kind.NAMED_EVENT, withRetry.kind());
        assertEquals(1500L, withRetry.retryMs());

        WireFrame data = WireFrame.data("{\"choices\":[]}");
        assertEquals(WireFrame.Kind.DATA, data.kind());
        assertNull(data.id());
        assertNull(data.event());

        WireFrame idData = WireFrame.data("evt-9", "{\"ok\":true}");
        assertEquals(WireFrame.Kind.DATA, idData.kind());
        assertEquals("evt-9", idData.id());
        assertNull(idData.event());

        WireFrame done = WireFrame.rawData("[DONE]");
        assertEquals(WireFrame.Kind.RAW_DATA, done.kind());
        assertNull(done.event());
        assertEquals("[DONE]", done.data());

        WireFrame comment = WireFrame.comment("keep-alive");
        assertEquals(WireFrame.Kind.COMMENT, comment.kind());
        assertNull(comment.event());
        assertEquals("keep-alive", comment.data());

        // Blank event name on non-named frame normalizes to null.
        WireFrame normalized = new WireFrame(WireFrame.Kind.DATA, null, "   ", "{}", 0L);
        assertNull(normalized.event());

        // Named frames reject null or blank event names; negative retryMs and null data/kind fail.
        assertThrows(JaException.class, () -> WireFrame.of("   ", "{}"));
        assertThrows(JaException.class, () -> WireFrame.of(null, "{}"));
        assertThrows(JaException.class, () -> WireFrame.namedEvent(null, "e", "{}", -1L));
        assertThrows(NullPointerException.class, () -> new WireFrame(null, null, null, "{}", 0L));
        assertThrows(NullPointerException.class, () -> WireFrame.data(null));
    }

    /**
     * Verifies continuous mid-stream {@code live_sequence_gap} detection on every sequence jump
     * throughout a subscription's lifetime, both on fresh streams and after same-epoch reconnect.
     */
    @Test
    void continuousMidStreamLiveSequenceGapDetectionFiresOnEveryJump() throws Exception {
        long epoch = 88L;
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        WireEventTranslator translator =
                new DefaultWireEventTranslator(new AgentEventWireCodec(JSON_CODEC));
        EventDeliveryOptions options = new EventDeliveryOptions(
                32, 100, Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(10));

        // 1. Fresh stream: seq 1, 2 (contiguous), jump to 5 (gap #1), 6 (contiguous),
        //    jump to 9 (gap #2), duplicate 9 (ignored), 10 (completed).
        FakeJournal freshJournal = new FakeJournal(RunState.RUNNING);
        RecordingSink freshSink = new RecordingSink();
        try (EventDelivery delivery = new EventDelivery(
                freshJournal, stubRunStore(freshJournal), channel, translator, options, epoch);
                DeliverySubscription ignored = delivery.open(
                        RUN_KEY,
                        DeliveryCursor.START,
                        freshSink,
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(5))) {
            awaitUntil(() -> delivery.activeSubscriptionCount() == 1);

            channel.publish(RUN_KEY, deltaEvent(epoch, 1L, "a"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 2L, "b"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 5L, "c"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 6L, "d"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 9L, "e"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 9L, "dup"));
            freshJournal.setState(RunState.COMPLETED);
            channel.publish(RUN_KEY, completedEvent(epoch, 10L, 1L));

            assertTrue(freshSink.awaitComplete(Duration.ofSeconds(5)));
        }

        assertEquals(
                List.of(
                        "message.delta",
                        "message.delta",
                        "stream.gap",
                        "message.delta",
                        "message.delta",
                        "stream.gap",
                        "message.delta",
                        "run.completed"),
                freshSink.eventTypes());
        List<WireFrame> freshGaps = freshSink.frames.stream()
                .filter(frame -> "stream.gap".equals(frame.event()))
                .toList();
        assertEquals(2, freshGaps.size());
        assertTrue(freshGaps.get(0).data().contains("live_sequence_gap"));
        assertTrue(freshGaps.get(1).data().contains("live_sequence_gap"));

        // 2. Same-epoch reconnect at seq 3: seq 3 skipped, jump to 6 (gap #1),
        //    seq 7 (contiguous), jump to 11 (gap #2), seq 12 (completed).
        FakeJournal reconnectJournal = new FakeJournal(RunState.RUNNING);
        RecordingSink reconnectSink = new RecordingSink();
        try (EventDelivery delivery = new EventDelivery(
                reconnectJournal, stubRunStore(reconnectJournal), channel, translator, options, epoch);
                DeliverySubscription ignored = delivery.open(
                        RUN_KEY,
                        new DeliveryCursor(0L, epoch, 3L),
                        reconnectSink,
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(5))) {
            awaitUntil(() -> delivery.activeSubscriptionCount() == 1);

            channel.publish(RUN_KEY, deltaEvent(epoch, 3L, "already-seen"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 6L, "after-reconnect-gap"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 7L, "contiguous"));
            channel.publish(RUN_KEY, deltaEvent(epoch, 11L, "second-midstream-gap"));
            reconnectJournal.setState(RunState.COMPLETED);
            channel.publish(RUN_KEY, completedEvent(epoch, 12L, 1L));

            assertTrue(reconnectSink.awaitComplete(Duration.ofSeconds(5)));
        }

        assertEquals(
                List.of(
                        "stream.gap",
                        "message.delta",
                        "message.delta",
                        "stream.gap",
                        "message.delta",
                        "run.completed"),
                reconnectSink.eventTypes());
    }

    /**
     * Verifies a stateful {@link WireEventTranslator} emitting opening frames, filtering replayed
     * events (0 frames), fanning live deltas out to multiple frames (N frames), commenting on
     * heartbeats, and appending {@code [DONE]} in {@link WireTranslationSession#onComplete}.
     */
    @Test
    void statefulTranslatorSupportsOnOpenZeroOneManyFramesAndOnCompleteDoneSentinel()
            throws Exception {
        FakeJournal journal = new FakeJournal(RunState.RUNNING);
        journal.append(RUN_KEY, "run.started");
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        WireEventTranslator defaultTranslator =
                new DefaultWireEventTranslator(new AgentEventWireCodec(JSON_CODEC));
        EventDeliveryOptions options = new EventDeliveryOptions(
                32, 100, Duration.ofSeconds(5), Duration.ofMillis(40), Duration.ofSeconds(10));
        RecordingSink sink = new RecordingSink();
        AtomicReference<WireSessionContext> openedContext = new AtomicReference<>();
        AtomicReference<WireCompletionContext> completionContext = new AtomicReference<>();

        WireEventTranslator customTranslator = context -> {
            openedContext.set(context);
            return new WireTranslationSession() {
                private boolean textOpened;

                @Override
                public List<WireFrame> onOpen() {
                    return List.of(WireFrame.data("{\"type\":\"start\"}"));
                }

                @Override
                public List<WireFrame> onLiveEvent(
                        LiveRunEvent liveEvent, long effectiveJournalCursor) {
                    if (liveEvent.event() instanceof AgentEvent.MessageDelta delta
                            && delta.delta() instanceof AssistantMessageEvent.TextDelta text) {
                        if (!textOpened) {
                            textOpened = true;
                            return List.of(
                                    WireFrame.data("{\"type\":\"text-start\"}"),
                                    WireFrame.data("{\"type\":\"text-delta\",\"delta\":\""
                                            + text.delta() + "\"}"));
                        }
                        return List.of(WireFrame.data(
                                "{\"type\":\"text-delta\",\"delta\":\"" + text.delta() + "\"}"));
                    }
                    if (liveEvent.event() instanceof AgentEvent.RunCompleted) {
                        return List.of(WireFrame.data("{\"type\":\"finish\"}"));
                    }
                    return List.of();
                }

                @Override
                public List<WireFrame> onReplayedJournal(
                        JournalEvent journalEvent, long streamEpoch) {
                    // Suppress run.started (0 frames) to exercise 0-frame translation.
                    return List.of();
                }

                @Override
                public List<WireFrame> onGap(
                        RunKey runKey, long expectedCursor, long highWatermark, String reason) {
                    return List.of(WireFrame.data("{\"type\":\"gap\",\"reason\":\"" + reason + "\"}"));
                }

                @Override
                public List<WireFrame> onHeartbeat() {
                    return List.of(WireFrame.comment("keep-alive"));
                }

                @Override
                public List<WireFrame> onComplete(WireCompletionContext completion) {
                    completionContext.set(completion);
                    return List.of(WireFrame.rawData("[DONE]"));
                }
            };
        };

        try (EventDelivery delivery = new EventDelivery(
                journal, stubRunStore(journal), channel, defaultTranslator, options, 55L);
                DeliverySubscription ignored = delivery.open(
                        RUN_KEY,
                        DeliveryCursor.START,
                        sink,
                        Duration.ofSeconds(5),
                        customTranslator)) {
            awaitUntil(() -> sink.frames.stream()
                    .anyMatch(frame -> frame.kind() == WireFrame.Kind.COMMENT));

            channel.publish(RUN_KEY, deltaEvent(55L, 1L, "hel"));
            channel.publish(RUN_KEY, deltaEvent(55L, 2L, "lo"));
            journal.setState(RunState.COMPLETED);
            channel.publish(RUN_KEY, completedEvent(55L, 3L, 2L));

            assertTrue(sink.awaitComplete(Duration.ofSeconds(5)));
        }

        assertNotNull(openedContext.get());
        assertEquals(RUN_KEY, openedContext.get().runKey());
        assertEquals(55L, openedContext.get().streamEpoch());
        assertEquals(DeliveryCursor.START, openedContext.get().initialCursor());

        assertNotNull(completionContext.get());
        assertEquals(RunState.COMPLETED, completionContext.get().terminalOrWaitState());
        assertTrue(completionContext.get().completedCleanly());

        List<WireFrame> nonCommentFrames = sink.frames.stream()
                .filter(frame -> frame.kind() != WireFrame.Kind.COMMENT)
                .toList();
        assertEquals(6, nonCommentFrames.size());
        assertEquals(WireFrame.Kind.DATA, nonCommentFrames.get(0).kind());
        assertEquals("{\"type\":\"start\"}", nonCommentFrames.get(0).data());
        assertEquals("{\"type\":\"text-start\"}", nonCommentFrames.get(1).data());
        assertEquals("{\"type\":\"text-delta\",\"delta\":\"hel\"}", nonCommentFrames.get(2).data());
        assertEquals("{\"type\":\"text-delta\",\"delta\":\"lo\"}", nonCommentFrames.get(3).data());
        assertEquals("{\"type\":\"finish\"}", nonCommentFrames.get(4).data());
        assertEquals(WireFrame.Kind.RAW_DATA, nonCommentFrames.get(5).kind());
        assertEquals("[DONE]", nonCommentFrames.get(5).data());
    }

    /**
     * Verifies {@link WireTranslationSession#onError} emits protocol error frames before
     * {@link EventSink#fail} and safely isolates secondary exceptions thrown during error handling.
     */
    @Test
    void translatorOnErrorEmitsErrorFrameAndIsolatesSecondaryFailure() throws Exception {
        RuntimeException rootFailure = new IllegalStateException("journal unavailable");
        RunEventJournal failingJournal = new RunEventJournal() {
            @Override
            public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
                throw rootFailure;
            }

            @Override
            public long highWatermark(RunKey runKey) {
                throw rootFailure;
            }

            @Override
            public Optional<StoredRun> snapshot(RunKey runKey) {
                return Optional.empty();
            }
        };
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        WireEventTranslator defaultTranslator =
                new DefaultWireEventTranslator(new AgentEventWireCodec(JSON_CODEC));
        EventDeliveryOptions options = EventDeliveryOptions.defaults();

        // 1. Healthy onError produces a protocol error frame before sink.fail(rootFailure).
        RecordingSink errorFrameSink = new RecordingSink();
        WireEventTranslator errorEmittingTranslator = context -> new WireTranslationSession() {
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

            @Override
            public List<WireFrame> onError(Throwable error) {
                return List.of(WireFrame.data("{\"type\":\"error\",\"message\":\""
                        + error.getMessage() + "\"}"));
            }
        };
        try (EventDelivery delivery = new EventDelivery(
                failingJournal, null, channel, defaultTranslator, options, 1L);
                DeliverySubscription ignored = delivery.open(
                        RUN_KEY,
                        DeliveryCursor.START,
                        errorFrameSink,
                        Duration.ofSeconds(5),
                        errorEmittingTranslator)) {
            assertTrue(errorFrameSink.awaitSettled(Duration.ofSeconds(5)));
            assertEquals(0, delivery.activeSubscriptionCount());
        }
        assertSame(rootFailure, errorFrameSink.failure.get());
        assertEquals(1, errorFrameSink.frames.size());
        assertEquals(
                "{\"type\":\"error\",\"message\":\"journal unavailable\"}",
                errorFrameSink.frames.get(0).data());

        // 2. Secondary exception inside onError must not mask rootFailure or leak subscriptions.
        RecordingSink throwingOnErrorSink = new RecordingSink();
        AtomicBoolean onErrorCalled = new AtomicBoolean(false);
        WireEventTranslator crashingOnErrorTranslator = context -> new WireTranslationSession() {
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

            @Override
            public List<WireFrame> onError(Throwable error) {
                onErrorCalled.set(true);
                throw new IllegalArgumentException("secondary translator failure");
            }
        };
        try (EventDelivery delivery = new EventDelivery(
                failingJournal, null, channel, defaultTranslator, options, 1L);
                DeliverySubscription ignored = delivery.open(
                        RUN_KEY,
                        DeliveryCursor.START,
                        throwingOnErrorSink,
                        Duration.ofSeconds(5),
                        crashingOnErrorTranslator)) {
            assertTrue(throwingOnErrorSink.awaitSettled(Duration.ofSeconds(5)));
            assertEquals(0, delivery.activeSubscriptionCount());
        }
        assertTrue(onErrorCalled.get());
        assertSame(rootFailure, throwingOnErrorSink.failure.get());
    }

    /** Verifies {@code maxSubscriptionLifetime} expiry passes {@code completedCleanly == false}. */
    @Test
    void onCompleteSignalsUncleanExpiryWhenMaxSubscriptionLifetimeElapses() throws Exception {
        FakeJournal journal = new FakeJournal(RunState.RUNNING);
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        WireEventTranslator defaultTranslator =
                new DefaultWireEventTranslator(new AgentEventWireCodec(JSON_CODEC));
        EventDeliveryOptions options = new EventDeliveryOptions(
                16, 10, Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofMillis(80));
        RecordingSink sink = new RecordingSink();
        AtomicReference<WireCompletionContext> completionContext = new AtomicReference<>();

        WireEventTranslator observingTranslator = context -> new WireTranslationSession() {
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

            @Override
            public List<WireFrame> onComplete(WireCompletionContext completion) {
                completionContext.set(completion);
                return List.of(WireFrame.comment("expired"));
            }
        };

        try (EventDelivery delivery = new EventDelivery(
                journal, stubRunStore(journal), channel, defaultTranslator, options, 9L);
                DeliverySubscription ignored = delivery.open(
                        RUN_KEY,
                        DeliveryCursor.START,
                        sink,
                        Duration.ofMinutes(1),
                        observingTranslator)) {
            assertTrue(sink.awaitComplete(Duration.ofSeconds(3)));
            assertEquals(0, delivery.activeSubscriptionCount());
        }

        assertNotNull(completionContext.get());
        assertNull(completionContext.get().terminalOrWaitState());
        assertFalse(completionContext.get().completedCleanly());
        assertEquals(1, sink.frames.size());
        assertEquals(WireFrame.Kind.COMMENT, sink.frames.get(0).kind());
    }

    private static LiveRunEvent deltaEvent(long epoch, long sequence, String text) {
        AssistantMessage partial = new AssistantMessage(
                List.of(TextContent.of(text)),
                ModelApi.MOCK,
                "mock",
                "m",
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ZERO);
        return new LiveRunEvent(
                RUN_KEY,
                epoch,
                sequence,
                null,
                new AgentEvent.MessageDelta(
                        RUN_KEY, "att-1", new AssistantMessageEvent.TextDelta(0, text, partial)));
    }

    private static LiveRunEvent completedEvent(long epoch, long sequence, long journalCursor) {
        AgentResult<String> result = new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                null,
                "ok",
                Usage.ZERO,
                RunAccounting.ZERO,
                1,
                Duration.ZERO,
                null,
                null);
        return new LiveRunEvent(
                RUN_KEY,
                epoch,
                sequence,
                journalCursor,
                new AgentEvent.RunCompleted(RUN_KEY, result));
    }

    private static void awaitUntil(java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10L);
        }
        throw new AssertionError("Timed out waiting for condition");
    }

    private static RunExecutionStore stubRunStore(FakeJournal journal) {
        return (RunExecutionStore) Proxy.newProxyInstance(
                RunExecutionStore.class.getClassLoader(),
                new Class<?>[] {RunExecutionStore.class},
                (proxy, method, args) -> {
                    if ("findRunStatuses".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        Collection<RunKey> keys = (Collection<RunKey>) args[0];
                        return journal.findStatuses(keys);
                    }
                    if ("findRun".equals(method.getName())) {
                        return Optional.empty();
                    }
                    throw new UnsupportedOperationException("Unexpected call: " + method.getName());
                });
    }

    private static final class FakeJournal implements RunEventJournal {
        private final CopyOnWriteArrayList<JournalEvent> events = new CopyOnWriteArrayList<>();
        private final AtomicReference<RunState> state;

        private FakeJournal(RunState initialState) {
            this.state = new AtomicReference<>(initialState);
        }

        private void append(RunKey runKey, String eventType) {
            long cursor = events.size() + 1L;
            events.add(new JournalEvent(
                    runKey, cursor, eventType, null, JsonObject.empty(), Instant.now()));
        }

        private void setState(RunState nextState) {
            state.set(nextState);
        }

        private Map<RunKey, RunStatus> findStatuses(Collection<RunKey> keys) {
            Instant now = Instant.now();
            return keys.stream().collect(Collectors.toMap(
                    key -> key,
                    key -> new RunStatus(
                            key,
                            state.get(),
                            events.size(),
                            null,
                            null,
                            now,
                            state.get().isTerminal() ? now : null)));
        }

        @Override
        public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
            List<JournalEvent> page = new ArrayList<>();
            for (JournalEvent event : events) {
                if (event.run().equals(runKey) && event.cursor() > afterCursor) {
                    page.add(event);
                    if (page.size() >= limit) {
                        break;
                    }
                }
            }
            return page;
        }

        @Override
        public long highWatermark(RunKey runKey) {
            long max = 0L;
            for (JournalEvent event : events) {
                if (event.run().equals(runKey) && event.cursor() > max) {
                    max = event.cursor();
                }
            }
            return max;
        }

        @Override
        public Optional<StoredRun> snapshot(RunKey runKey) {
            return Optional.empty();
        }
    }

    private static final class RecordingSink implements EventSink {
        private final CopyOnWriteArrayList<WireFrame> frames = new CopyOnWriteArrayList<>();
        private final CountDownLatch settled = new CountDownLatch(1);
        private final AtomicReference<Throwable> failure = new AtomicReference<>();

        @Override
        public void send(WireFrame frame) {
            frames.add(frame);
        }

        @Override
        public void complete() {
            settled.countDown();
        }

        @Override
        public void fail(Throwable error) {
            failure.set(error);
            settled.countDown();
        }

        private boolean awaitComplete(Duration timeout) throws InterruptedException {
            boolean ok = settled.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (failure.get() != null) {
                throw new AssertionError("Sink failed unexpectedly", failure.get());
            }
            return ok;
        }

        private boolean awaitSettled(Duration timeout) throws InterruptedException {
            return settled.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        private List<String> eventTypes() {
            return frames.stream().map(WireFrame::event).toList();
        }
    }
}
