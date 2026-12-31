/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunEventJournal;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Framework-neutral dual-cursor streaming delivery engine shared by Spring Boot, Solon, and
 * pluggable wire protocol adapters.
 *
 * <p>Executes the subscribe-before-replay protocol with one isolated {@link WireTranslationSession}
 * per subscription:
 * <ol>
 *   <li>Subscribes to {@link LiveEventChannel} and {@link JournalCatchUpCoordinator} before
 *       replaying durable history so neither local live traffic nor cross-node commits are missed.</li>
 *   <li>Emits {@link WireTranslationSession#onOpen()} frames, replays durable milestones in bounded
 *       pages, and closes on wait milestones only when caught up to the journal high watermark and
 *       matching authoritative run state.</li>
 *   <li>Delegates O(1) cursor deduplication and continuous mid-stream {@code liveSequence} gap
 *       detection to {@link DeliverySequenceTracker}.</li>
 *   <li>Drains translated wire frames sequentially to {@link EventSink} with heartbeats, bounded
 *       subscription lifetime, and {@link WireTranslationSession#onComplete} / {@code onError} hooks.</li>
 * </ol>
 *
 * <p>Closing the returned {@link DeliverySubscription} detaches only this observer and interrupts
 * its writer virtual thread; it never cancels or mutates the underlying run.
 *
 * @author kongweiguang
 */
public final class EventDelivery implements AutoCloseable {
    /** Default bounded capacity for each subscriber's live event buffer. */
    public static final int DEFAULT_SUBSCRIBER_BUFFER_SIZE =
            EventDeliveryOptions.DEFAULT_SUBSCRIBER_BUFFER_SIZE;
    /** Default page size used when replaying milestones from {@link RunEventJournal}. */
    public static final int DEFAULT_REPLAY_PAGE_SIZE =
            EventDeliveryOptions.DEFAULT_REPLAY_PAGE_SIZE;

    private static final int MAX_TRACKED_LIVE_SEQUENCES = 4096;
    private static final int LIVE_PUBLISH_STRIPES = 64;

    private final RunEventJournal journal;
    private final RunExecutionStore runStore;
    private final LiveEventChannel liveChannel;
    private final WireEventTranslator defaultTranslator;
    private final EventDeliveryOptions options;
    private final long streamEpoch;
    private final JournalCatchUpCoordinator catchUpCoordinator;
    private final AtomicInteger activeSubscriptions = new AtomicInteger();
    // ReentrantLock avoids Java 21 virtual-thread carrier pinning when liveChannel.publish blocks on I/O.
    private final ReentrantLock[] livePublishStripes = createLockStripes(LIVE_PUBLISH_STRIPES);
    private final AtomicLong evictedSequenceHighWater = new AtomicLong();
    private final ConcurrentHashMap<RunKey, AtomicLong> liveSequencesByRunKey =
            new ConcurrentHashMap<>(256);
    private final AtomicBoolean evictionActive = new AtomicBoolean();

    /** Creates a delivery engine using default options and a positive wall-clock stream epoch. */
    public EventDelivery(
            RunEventJournal journal,
            LiveEventChannel liveChannel,
            WireEventTranslator defaultTranslator) {
        this(journal, journal instanceof RunExecutionStore store ? store : null,
                liveChannel, defaultTranslator, EventDeliveryOptions.defaults(),
                Math.max(1L, System.currentTimeMillis()));
    }

    /** Creates a delivery engine with explicit store, options, and a positive wall-clock epoch. */
    public EventDelivery(
            RunEventJournal journal,
            RunExecutionStore runStore,
            LiveEventChannel liveChannel,
            WireEventTranslator defaultTranslator,
            EventDeliveryOptions options) {
        this(journal, runStore, liveChannel, defaultTranslator, options,
                Math.max(1L, System.currentTimeMillis()));
    }

    /** Creates a delivery engine with explicit store, translator, limits, and stream epoch. */
    public EventDelivery(
            RunEventJournal journal,
            RunExecutionStore runStore,
            LiveEventChannel liveChannel,
            WireEventTranslator defaultTranslator,
            EventDeliveryOptions options,
            long streamEpoch) {
        this.journal = Objects.requireNonNull(journal, "journal");
        this.runStore = runStore;
        this.liveChannel = Objects.requireNonNull(liveChannel, "liveChannel");
        this.defaultTranslator = Objects.requireNonNull(defaultTranslator, "defaultTranslator");
        this.options = Objects.requireNonNull(options, "options");
        if (streamEpoch < 0L) {
            throw JaException.invalidArgument("streamEpoch cannot be negative");
        }
        this.streamEpoch = streamEpoch;
        this.catchUpCoordinator =
                new JournalCatchUpCoordinator(journal, options.journalPollInterval());
    }

    /**
     * Parses a {@code Last-Event-ID} header into a {@link DeliveryCursor}, degrading malformed or
     * negative inputs safely to {@link DeliveryCursor#START}.
     */
    public static DeliveryCursor parseCursor(String lastEventId) {
        return DeliverySequenceTracker.parseCursor(lastEventId);
    }

    /** Returns the authoritative stream epoch owned by this delivery instance. */
    public long streamEpoch() { return streamEpoch; }

    /** Returns the durable milestone journal backing replay and catch-up. */
    public RunEventJournal journal() { return journal; }

    /** Returns the optional authoritative execution store used for status checks. */
    public RunExecutionStore runStore() { return runStore; }

    /** Returns the transient live event channel backing real-time delivery. */
    public LiveEventChannel liveEventChannel() { return liveChannel; }

    /**
     * Returns the next strictly monotonic live sequence for {@code runKey}, preserving the evicted
     * high-water mark so hot-swapped runtimes never reset sequences behind reconnecting cursors.
     *
     * <p>Per-key {@link ConcurrentHashMap#compute} eliminates the JVM-wide lock while keeping
     * increment, release, and bounded eviction strictly atomic for each {@link RunKey}.
     */
    public long nextLiveSequence(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        long[] next = {0L};
        boolean[] inserted = {false};
        liveSequencesByRunKey.compute(runKey, (ignored, existing) -> {
            AtomicLong counter;
            if (existing != null) {
                counter = existing;
            } else {
                counter = new AtomicLong(evictedSequenceHighWater.get());
                inserted[0] = true;
            }
            next[0] = counter.incrementAndGet();
            return counter;
        });
        if (inserted[0] && liveSequencesByRunKey.size() > MAX_TRACKED_LIVE_SEQUENCES) {
            evictExcessSequences(runKey);
        }
        return next[0];
    }

    /** Releases a per-run sequence counter while keeping the evicted high-water mark monotonic. */
    public void releaseLiveSequence(RunKey runKey) {
        if (runKey == null) {
            return;
        }
        evictSequence(runKey);
    }

    /**
     * Allocates the next monotonic live sequence and publishes {@code event} atomically under a
     * per-run {@link ReentrantLock} stripe so concurrent publishers never reorder frames on the
     * same stream epoch without pinning virtual-thread carriers on blocking channel I/O.
     */
    public long publishLive(RunKey runKey, Long journalCursor, AgentEvent event) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(event, "event");
        ReentrantLock stripe = livePublishStripe(runKey);
        stripe.lock();
        try {
            long sequence = nextLiveSequence(runKey);
            liveChannel.publish(
                    runKey, new LiveRunEvent(runKey, streamEpoch, sequence, journalCursor, event));
            return sequence;
        } finally {
            stripe.unlock();
        }
    }

    /** Returns the number of currently active streaming subscriptions managed by this instance. */
    public int activeSubscriptionCount() {
        return activeSubscriptions.get();
    }

    /** Returns the validated options governing buffers, polling, heartbeats, and max lifetime. */
    public EventDeliveryOptions options() {
        return options;
    }

    /** Opens an isolated delivery stream using this engine's default {@link WireEventTranslator}. */
    public DeliverySubscription open(
            RunKey runKey,
            DeliveryCursor cursor,
            EventSink sink,
            Duration timeout,
            Duration heartbeatInterval) {
        return open(runKey, cursor, sink, timeout, heartbeatInterval, defaultTranslator);
    }

    /**
     * Opens an isolated delivery stream using a custom {@link WireEventTranslator} and the
     * heartbeat interval from {@link EventDeliveryOptions#heartbeatInterval()}.
     */
    public DeliverySubscription open(
            RunKey runKey,
            DeliveryCursor cursor,
            EventSink sink,
            Duration maxLifetime,
            WireEventTranslator translator) {
        return open(runKey, cursor, sink, maxLifetime, options.heartbeatInterval(), translator);
    }

    /**
     * Opens one isolated dual-cursor delivery stream with explicit heartbeat cadence and
     * {@link WireEventTranslator}.
     *
     * <p>The {@link WireTranslationSession} is created and subscribed synchronously before this
     * method returns; opening frames, replay, and live writes execute serially on a virtual thread.
     */
    public DeliverySubscription open(
            RunKey runKey,
            DeliveryCursor cursor,
            EventSink sink,
            Duration timeout,
            Duration heartbeatInterval,
            WireEventTranslator translator) {
        Objects.requireNonNull(runKey, "runKey");
        DeliveryCursor effectiveCursor = cursor != null ? cursor : DeliveryCursor.START;
        Objects.requireNonNull(sink, "sink");
        requirePositiveDuration(timeout, "timeout");
        requirePositiveDuration(heartbeatInterval, "heartbeatInterval");
        Objects.requireNonNull(translator, "translator");

        Duration maxLifetime = options.maxSubscriptionLifetime();
        Duration effectiveTimeout = timeout.compareTo(maxLifetime) > 0 ? maxLifetime : timeout;
        WireSessionContext sessionContext = new WireSessionContext(
                runKey, streamEpoch, effectiveCursor, Map.of(),
                StoreWireHistoryLookup.create(runKey, journal, runStore));
        WireTranslationSession session = Objects.requireNonNull(
                translator.open(sessionContext), "translator.open(context) must not return null");
        ActiveDelivery delivery = new ActiveDelivery(
                runKey, effectiveCursor, sink, effectiveTimeout, heartbeatInterval, session);
        delivery.start();
        return delivery;
    }

    /** Shuts down the shared {@link JournalCatchUpCoordinator} scheduler cleanly. */
    @Override
    public void close() {
        // Release per key instead of clear() so concurrent nextLiveSequence calls preserve monotonicity.
        for (RunKey key : liveSequencesByRunKey.keySet()) {
            evictSequence(key);
        }
        catchUpCoordinator.close();
    }

    /** Atomically raises the evicted high-water mark and removes {@code key} under its bin lock. */
    private boolean evictSequence(RunKey key) {
        boolean[] removed = {false};
        liveSequencesByRunKey.computeIfPresent(key, (ignored, counter) -> {
            evictedSequenceHighWater.accumulateAndGet(counter.get(), Math::max);
            removed[0] = true;
            return null;
        });
        return removed[0];
    }

    /** Trims tracked sequence counters back to {@link #MAX_TRACKED_LIVE_SEQUENCES} without blocking other keys. */
    private void evictExcessSequences(RunKey keepKey) {
        if (!evictionActive.compareAndSet(false, true)) {
            return;
        }
        try {
            int excess = liveSequencesByRunKey.size() - MAX_TRACKED_LIVE_SEQUENCES;
            if (excess <= 0) {
                return;
            }
            Iterator<RunKey> iterator = liveSequencesByRunKey.keySet().iterator();
            while (excess > 0 && iterator.hasNext()) {
                RunKey candidate = iterator.next();
                if (candidate.equals(keepKey)) {
                    continue;
                }
                if (evictSequence(candidate)) {
                    excess--;
                }
            }
        } finally {
            evictionActive.set(false);
        }
    }

    /** Allocates a fixed array of per-run lock stripes to serialize live publication. */
    private static ReentrantLock[] createLockStripes(int count) {
        ReentrantLock[] stripes = new ReentrantLock[count];
        for (int i = 0; i < count; i++) {
            stripes[i] = new ReentrantLock();
        }
        return stripes;
    }

    /** Maps a run key deterministically onto one delivery-owned live-publish lock stripe. */
    private ReentrantLock livePublishStripe(RunKey runKey) {
        return livePublishStripes[(runKey.hashCode() & 0x7fffffff) % livePublishStripes.length];
    }

    /** Rejects null, zero, or negative durations. */
    private static void requirePositiveDuration(Duration duration, String name) {
        Objects.requireNonNull(duration, name);
        if (duration.isZero() || duration.isNegative()) {
            throw JaException.invalidArgument(name + " must be positive");
        }
    }

    /** Safely converts a positive duration to nanoseconds without overflowing {@code long}. */
    private static long toNanosSaturating(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException ignored) {
            return Long.MAX_VALUE;
        }
    }

    /** Internal completion trigger carrying resolved state and clean-vs-expired distinction. */
    private record CompletionSignal(RunState state, boolean clean) {
        private static final CompletionSignal EXPIRED = new CompletionSignal(null, false);

        private static CompletionSignal settled(RunState state) {
            return new CompletionSignal(state, true);
        }

        private static CompletionSignal expired() {
            return EXPIRED;
        }
    }

    /** Per-connection delivery state isolated onto one dedicated virtual writer thread. */
    private final class ActiveDelivery implements DeliverySubscription {
        private final RunKey runKey;
        private final DeliveryCursor initialCursor;
        private final EventSink sink;
        private final Duration timeout;
        private final Duration heartbeatInterval;
        private final WireTranslationSession session;
        private final DeliverySequenceTracker tracker;
        private final ArrayBlockingQueue<LiveRunEvent> queue;
        private final AtomicBoolean active = new AtomicBoolean(true);
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicBoolean counted = new AtomicBoolean(false);
        private final Object releaseLock = new Object();
        private final AtomicBoolean gapPending = new AtomicBoolean(false);
        private final AtomicBoolean liveClosed = new AtomicBoolean(false);
        private final AtomicLong pendingCatchUpWatermark = new AtomicLong(-1L);
        private final AtomicLong overflowDroppedHighSequence = new AtomicLong(0L);
        private final AtomicReference<String> gapReason = new AtomicReference<>("live_buffer_overflow");
        private final AtomicReference<AutoCloseable> liveHandle = new AtomicReference<>();
        private final AtomicReference<AutoCloseable> catchUpHandle = new AtomicReference<>();
        private volatile Thread writerThread;
        private long deadlineNanos;

        private ActiveDelivery(
                RunKey runKey,
                DeliveryCursor initialCursor,
                EventSink sink,
                Duration timeout,
                Duration heartbeatInterval,
                WireTranslationSession session) {
            this.runKey = runKey;
            this.initialCursor = initialCursor;
            this.sink = sink;
            this.timeout = timeout;
            this.heartbeatInterval = heartbeatInterval;
            this.session = session;
            this.tracker = new DeliverySequenceTracker(initialCursor, streamEpoch);
            this.queue = new ArrayBlockingQueue<>(options.subscriberBufferSize());
        }

        /** Subscribes to live and catch-up channels first, then launches the serial virtual writer. */
        private void start() {
            AutoCloseable subHandle = liveChannel.subscribe(runKey, new LiveBufferSubscriber());
            liveHandle.set(subHandle);
            try {
                catchUpHandle.set(catchUpCoordinator.register(runKey, this::onJournalWatermark));
            } catch (RuntimeException error) {
                liveHandle.compareAndSet(subHandle, null);
                closeQuietly(subHandle);
                throw error;
            }
            if (closed.get()) {
                releaseResources();
                return;
            }
            if (counted.compareAndSet(false, true)) {
                activeSubscriptions.incrementAndGet();
            }
            boolean started = false;
            try {
                writerThread = Thread.startVirtualThread(this::runLoop);
                started = true;
            } finally {
                if (!started) {
                    releaseResources();
                }
            }
        }

        /** Detaches only this subscriber and interrupts its writer thread without touching the run. */
        @Override
        public void close() {
            closed.set(true);
            releaseResources();
            Thread thread = writerThread;
            if (thread != null) {
                thread.interrupt();
            }
        }

        /** Records a coalesced journal watermark advancement and wakes the writer thread. */
        private void onJournalWatermark(long watermark) {
            if (!active.get() || closed.get()) {
                return;
            }
            pendingCatchUpWatermark.accumulateAndGet(watermark, Math::max);
            signalWakeup();
        }

        /** Runs opening frames, replay, O(1) cursor-based live dedup, and sequential frame emission. */
        private void runLoop() {
            deadlineNanos = System.nanoTime() + toNanosSaturating(timeout);
            long heartbeatNanos = toNanosSaturating(heartbeatInterval);
            long nextHeartbeatNanos = System.nanoTime() + heartbeatNanos;

            try {
                sendFrames(session.onOpen());
                if (!isRunning()) {
                    return;
                }
                if (isDeadlineExpired()) {
                    completeIfActive(CompletionSignal.expired());
                    return;
                }

                long highWatermark = journal.highWatermark(runKey);
                if (tracker.currentJournalCursor() > highWatermark) {
                    sendFrames(session.onGap(
                            runKey,
                            initialCursor.journalCursor(),
                            highWatermark,
                            "cursor_ahead_of_journal"));
                    tracker.clampJournalCursorTo(highWatermark);
                } else if (tracker.currentJournalCursor() < highWatermark) {
                    CompletionSignal replaySignal = replayPages(highWatermark);
                    if (replaySignal != null) {
                        completeIfActive(replaySignal);
                        return;
                    }
                }
                if (!isRunning()) {
                    return;
                }
                if (isDeadlineExpired()) {
                    completeIfActive(CompletionSignal.expired());
                    return;
                }
                if (tracker.hasEpochMismatch()) {
                    sendFrames(session.onGap(
                            runKey, initialCursor.journalCursor(),
                            safeHighWatermark(tracker.currentJournalCursor()), "stream_epoch_changed"));
                }

                List<LiveRunEvent> buffered = new ArrayList<>();
                queue.drainTo(buffered);
                for (LiveRunEvent liveEvent : buffered) {
                    if (!isRunning()) {
                        return;
                    }
                    if (isDeadlineExpired()) {
                        completeIfActive(CompletionSignal.expired());
                        return;
                    }
                    CompletionSignal liveSignal = processLiveEvent(liveEvent);
                    if (liveSignal != null) {
                        completeIfActive(liveSignal);
                        return;
                    }
                }

                flushPendingGapIfAny();
                CompletionSignal catchUpSignal = catchUpIfAdvanced();
                if (catchUpSignal != null) {
                    completeIfActive(catchUpSignal);
                    return;
                }
                if (queue.isEmpty() && !hasTrailingJournalEvents()) {
                    // Re-verify queue and journal AFTER reading settled state to prevent TOCTOU
                    // drops when live events and terminal state commit concurrently.
                    Optional<RunState> settled = findSettledAuthoritativeState();
                    if (settled.isPresent() && queue.isEmpty() && !hasTrailingJournalEvents()) {
                        completeIfActive(CompletionSignal.settled(settled.get()));
                        return;
                    }
                }

                while (isRunning()) {
                    if (isDeadlineExpired()) {
                        completeIfActive(CompletionSignal.expired());
                        return;
                    }
                    flushPendingGapIfAny();
                    CompletionSignal polledCatchUp = catchUpIfAdvanced();
                    if (polledCatchUp != null) {
                        completeIfActive(polledCatchUp);
                        return;
                    }
                    if (isDeadlineExpired()) {
                        completeIfActive(CompletionSignal.expired());
                        return;
                    }

                    LiveRunEvent next = queue.poll();
                    if (next != null) {
                        CompletionSignal liveSignal = processLiveEvent(next);
                        if (liveSignal != null) {
                            completeIfActive(liveSignal);
                            return;
                        }
                        continue;
                    }

                    if (liveClosed.get() && queue.isEmpty()) {
                        long latestWatermark = safeHighWatermark(tracker.currentJournalCursor());
                        if (latestWatermark > tracker.currentJournalCursor()) {
                            CompletionSignal trailing = replayPages(latestWatermark);
                            if (trailing != null) {
                                completeIfActive(trailing);
                                return;
                            }
                        }
                        RunState finalState = findSettledAuthoritativeState().orElse(null);
                        completeIfActive(new CompletionSignal(finalState, true));
                        return;
                    }

                    long now = System.nanoTime();
                    long remainingTimeout = deadlineNanos - now;
                    if (remainingTimeout <= 0L) {
                        completeIfActive(CompletionSignal.expired());
                        return;
                    }
                    long remainingHeartbeat = nextHeartbeatNanos - now;
                    if (remainingHeartbeat <= 0L) {
                        sendFrames(session.onHeartbeat());
                        if (queue.isEmpty() && !hasTrailingJournalEvents()) {
                            Optional<RunState> settled = findSettledAuthoritativeState();
                            if (settled.isPresent()
                                    && queue.isEmpty()
                                    && !hasTrailingJournalEvents()) {
                                completeIfActive(CompletionSignal.settled(settled.get()));
                                return;
                            }
                        }
                        nextHeartbeatNanos = System.nanoTime() + heartbeatNanos;
                        continue;
                    }

                    LockSupport.parkNanos(Math.min(remainingTimeout, remainingHeartbeat));
                    if (Thread.interrupted()) {
                        return;
                    }
                }
            } catch (IOException | RuntimeException error) {
                if (active.get() && !closed.get()) {
                    failSafely(error);
                }
            } finally {
                releaseResources();
            }
        }

        /** Replays durable milestones strictly after the tracked cursor up to {@code initialTargetWatermark}. */
        private CompletionSignal replayPages(long initialTargetWatermark) throws IOException {
            int pageSize = options.replayPageSize();
            long targetWatermark = initialTargetWatermark;
            while (isRunning() && tracker.currentJournalCursor() < targetWatermark) {
                if (isDeadlineExpired()) {
                    return CompletionSignal.expired();
                }
                List<JournalEvent> page =
                        journal.readAfter(runKey, tracker.currentJournalCursor(), pageSize);
                if (page.isEmpty()) {
                    break;
                }
                for (JournalEvent event : page) {
                    if (!isRunning()) {
                        return null;
                    }
                    sendFrames(session.onReplayedJournal(event, streamEpoch));
                    tracker.advanceJournalCursor(event.cursor());
                    String eventType = event.eventType();
                    RunState terminalState =
                            DeliverySequenceTracker.terminalStateForEventType(eventType);
                    if (terminalState != null) {
                        return CompletionSignal.settled(terminalState);
                    }
                    RunState waitState = DeliverySequenceTracker.waitStateForEventType(eventType);
                    if (waitState != null && event.cursor() >= targetWatermark) {
                        long latestWatermark = safeHighWatermark(targetWatermark);
                        if (latestWatermark > event.cursor()) {
                            targetWatermark = latestWatermark;
                        } else if (isAuthoritativelyInState(waitState)) {
                            return CompletionSignal.settled(waitState);
                        }
                    }
                }
                if (page.size() < pageSize && tracker.currentJournalCursor() >= targetWatermark) {
                    break;
                }
            }
            return null;
        }

        /** Fills durable milestones strictly between the tracked cursor and an ahead-of-cursor live event. */
        private CompletionSignal replayMissingBefore(long exclusiveUpperBound) throws IOException {
            int pageSize = options.replayPageSize();
            while (isRunning() && tracker.currentJournalCursor() + 1L < exclusiveUpperBound) {
                if (isDeadlineExpired()) {
                    return CompletionSignal.expired();
                }
                List<JournalEvent> page =
                        journal.readAfter(runKey, tracker.currentJournalCursor(), pageSize);
                if (page.isEmpty()) {
                    break;
                }
                boolean reachedBound = false;
                for (JournalEvent event : page) {
                    if (!isRunning()) {
                        return null;
                    }
                    if (event.cursor() >= exclusiveUpperBound) {
                        reachedBound = true;
                        break;
                    }
                    sendFrames(session.onReplayedJournal(event, streamEpoch));
                    tracker.advanceJournalCursor(event.cursor());
                    RunState terminalState =
                            DeliverySequenceTracker.terminalStateForEventType(event.eventType());
                    if (terminalState != null) {
                        return CompletionSignal.settled(terminalState);
                    }
                }
                if (reachedBound || page.size() < pageSize) {
                    break;
                }
            }
            return null;
        }

        /** Pulls any durable milestones reported by {@link JournalCatchUpCoordinator}. */
        private CompletionSignal catchUpIfAdvanced() throws IOException {
            long signaled = pendingCatchUpWatermark.get();
            if (signaled <= tracker.currentJournalCursor()) {
                return null;
            }
            return replayPages(Math.max(signaled, safeHighWatermark(signaled)));
        }

        /** Processes one live event with O(1) cursor dedup, continuous gap checks, and closing. */
        private CompletionSignal processLiveEvent(LiveRunEvent liveEvent) throws IOException {
            if (tracker.isAlreadyObservedLiveSequence(liveEvent)) {
                return null;
            }
            Long liveJournalCursor = liveEvent.journalCursor();
            if (tracker.isAlreadyObservedJournalCursor(liveJournalCursor)) {
                tracker.advanceLiveSequence(liveEvent);
                return null;
            }
            if (tracker.detectLiveSequenceGap(liveEvent)) {
                long cursor = tracker.currentJournalCursor();
                sendFrames(session.onGap(
                        runKey, cursor, safeHighWatermark(cursor), "live_sequence_gap"));
            }
            if (tracker.hasMissingJournalEventsBefore(liveJournalCursor)) {
                CompletionSignal missingSignal = replayMissingBefore(liveJournalCursor);
                if (missingSignal != null) {
                    return missingSignal;
                }
            }
            long frameJournalCursor =
                    liveJournalCursor != null ? liveJournalCursor : tracker.currentJournalCursor();
            sendFrames(session.onLiveEvent(liveEvent, frameJournalCursor));
            tracker.recordObservedLiveEvent(liveEvent);
            return completionSignalForLiveEvent(liveEvent.event(), frameJournalCursor);
        }

        /** Resolves whether a live event terminates the stream against authoritative state. */
        private CompletionSignal completionSignalForLiveEvent(
                AgentEvent event, long frameJournalCursor) {
            String eventType = AgentEvent.eventType(event);
            RunState terminalState = DeliverySequenceTracker.terminalStateForEventType(eventType);
            if (terminalState != null) {
                return CompletionSignal.settled(terminalState);
            }
            RunState waitState = DeliverySequenceTracker.waitStateForEventType(eventType);
            if (waitState == null || safeHighWatermark(frameJournalCursor) > frameJournalCursor) {
                return null;
            }
            Optional<RunState> state = findAuthoritativeState();
            return state.isEmpty() || state.get() == waitState
                    ? CompletionSignal.settled(waitState)
                    : null;
        }

        /** Returns {@code true} only when the authoritative store confirms {@code expected}. */
        private boolean isAuthoritativelyInState(RunState expected) {
            Optional<RunState> state = findAuthoritativeState();
            return state.isPresent() && state.get() == expected;
        }

        /** Queries lightweight authoritative run status, falling back to journal snapshot if needed. */
        private Optional<RunState> findAuthoritativeState() {
            if (runStore != null) {
                Map<RunKey, RunStatus> statuses = runStore.findRunStatuses(List.of(runKey));
                RunStatus status = statuses != null ? statuses.get(runKey) : null;
                if (status != null) {
                    return Optional.of(status.state());
                }
                return runStore.findRun(runKey).map(StoredRun::state);
            }
            return journal.snapshot(runKey).map(StoredRun::state);
        }

        /** Returns authoritative state when already settled (terminal or waiting), or empty. */
        private Optional<RunState> findSettledAuthoritativeState() {
            return findAuthoritativeState().filter(DeliverySequenceTracker::isTerminalOrWaitingState);
        }

        /** Checks whether durable milestones exist strictly beyond the tracked journal cursor. */
        private boolean hasTrailingJournalEvents() {
            long cursor = tracker.currentJournalCursor();
            return safeHighWatermark(cursor) > cursor;
        }

        /** Emits a pending {@code stream.gap} notification and schedules catch-up for missed milestones. */
        private void flushPendingGapIfAny() throws IOException {
            if (gapPending.compareAndSet(true, false)) {
                String reason = gapReason.get();
                long cursor = tracker.currentJournalCursor();
                long highWatermark = safeHighWatermark(cursor);
                sendFrames(session.onGap(runKey, cursor, highWatermark, reason));
                if ("live_buffer_overflow".equals(reason)) {
                    tracker.resetLiveSequenceBaseline(overflowDroppedHighSequence.get());
                }
                if (highWatermark > cursor) {
                    pendingCatchUpWatermark.accumulateAndGet(highWatermark, Math::max);
                }
            }
        }

        /** Reads the latest journal watermark safely while checking catch-up or building gap frames. */
        private long safeHighWatermark(long fallback) {
            try {
                return journal.highWatermark(runKey);
            } catch (RuntimeException ignored) {
                return fallback;
            }
        }

        /** Wakes the writer thread without blocking producers or acquiring monitors. */
        private void signalWakeup() {
            Thread thread = writerThread;
            if (thread != null) {
                LockSupport.unpark(thread);
            }
        }

        /** Writes frames sequentially while active (normal) or until caller closes (terminal). */
        private void sendFrames(List<WireFrame> frames, boolean terminal) throws IOException {
            if (frames == null || frames.isEmpty()) {
                return;
            }
            for (WireFrame frame : frames) {
                if (terminal ? closed.get() : !isRunning()) {
                    return;
                }
                if (frame != null) {
                    sink.send(frame);
                }
            }
        }

        /** Writes zero, one, or more frames sequentially only while this subscription is active. */
        private void sendFrames(List<WireFrame> frames) throws IOException {
            sendFrames(frames, false);
        }

        /** Returns whether this writer loop should continue emitting frames. */
        private boolean isRunning() {
            return active.get() && !closed.get() && !Thread.currentThread().isInterrupted();
        }

        /** Returns whether the subscription lifetime deadline has been reached. */
        private boolean isDeadlineExpired() {
            return deadlineNanos - System.nanoTime() <= 0L;
        }

        /** Detaches handles, clears queued events, and decrements the active counter at most once. */
        private void releaseResources() {
            synchronized (releaseLock) {
                active.set(false);
                closeQuietly(catchUpHandle.getAndSet(null));
                closeQuietly(liveHandle.getAndSet(null));
                queue.clear();
                if (counted.compareAndSet(true, false)) {
                    activeSubscriptions.decrementAndGet();
                }
            }
        }

        /** Emits trailing {@code onComplete} frames, releases resources, and completes the sink once. */
        private void completeIfActive(CompletionSignal signal) {
            if (!active.compareAndSet(true, false)) {
                return;
            }
            try {
                if (!closed.get()) {
                    WireCompletionContext context = new WireCompletionContext(
                            runKey, streamEpoch, signal.state(), signal.clean());
                    sendFrames(session.onComplete(context), true);
                }
            } catch (IOException | RuntimeException error) {
                releaseResources();
                failSinkQuietly(error);
                return;
            }
            releaseResources();
            sink.complete();
        }

        /** Attempts protocol error frames safely, releases resources, and reports failure once. */
        private void failSafely(Throwable error) {
            if (!active.compareAndSet(true, false)) {
                return;
            }
            try {
                if (!closed.get()) {
                    sendFrames(session.onError(error), true);
                }
            } catch (IOException | RuntimeException ignored) {
                // Secondary error-frame failures must not mask the original error or cleanup.
            }
            releaseResources();
            failSinkQuietly(error);
        }

        /** Reports terminal delivery failure to the sink without masking cleanup in finally. */
        private void failSinkQuietly(Throwable error) {
            try {
                sink.fail(error);
            } catch (RuntimeException ignored) {
                // Closing a failed sink must not mask cleanup in finally.
            }
        }

        /** Closes a live-channel or coordinator handle safely during cleanup or disconnect. */
        private static void closeQuietly(AutoCloseable handle) {
            if (handle == null) {
                return;
            }
            try {
                handle.close();
            } catch (Exception ignored) {
                // Unsubscribe failures must never propagate to the caller or cancel the run.
            }
        }

        /** Non-blocking live subscriber isolating overflow and errors inside this connection only. */
        private final class LiveBufferSubscriber implements EventSubscriber<LiveRunEvent> {
            @Override
            public void onEvent(SequencedEvent<LiveRunEvent> envelope) {
                if (!active.get() || closed.get()) {
                    return;
                }
                LiveRunEvent liveEvent = envelope.event();
                if (!queue.offer(liveEvent)) {
                    if (liveEvent.streamEpoch() == streamEpoch && liveEvent.liveSequence() > 0L) {
                        overflowDroppedHighSequence.accumulateAndGet(liveEvent.liveSequence(), Math::max);
                    }
                    gapReason.set("live_buffer_overflow");
                    gapPending.set(true);
                }
                signalWakeup();
            }

            @Override
            public void onError(Throwable error) {
                if (!active.get() || closed.get()) {
                    return;
                }
                gapReason.set("live_channel_error");
                gapPending.set(true);
                signalWakeup();
            }

            @Override
            public void onComplete() {
                liveClosed.set(true);
                signalWakeup();
            }
        }
    }
}
