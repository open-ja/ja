/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.web;

import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.DeliverySubscription;
import io.github.kongweiguang.ja.agent.delivery.EventSink;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.noear.solon.web.sse.SseEmitter;
import org.noear.solon.web.sse.SseEvent;

/**
 * Thin Solon {@link SseEmitter} adapter backed by core {@link EventDelivery}.
 *
 * <p>All serialization, redaction, cursor parsing, journal replay, live deduplication, gap frames,
 * heartbeats, and virtual-thread draining are owned by {@link EventDelivery}. Disconnect, timeout,
 * error, and container shutdown close only the {@link DeliverySubscription} and never cancel the
 * underlying background run.
 *
 * @author kongweiguang
 */
public class AgentSseBridge implements AutoCloseable {
    /** Default keep-alive interval between SSE heartbeat frames. */
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(15L);
    /** Default maximum SSE subscription lifetime matching {@code RuntimeSettings} defaults. */
    public static final Duration DEFAULT_MAX_TIMEOUT = Duration.ofMinutes(10L);

    private final EventDelivery delivery;
    private final Duration heartbeatInterval;
    private final Duration maxTimeout;
    private final Set<SseEmitterEventSink> activeSinks = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates a bridge using the shared delivery engine, default heartbeat, and default max timeout. */
    public AgentSseBridge(EventDelivery delivery) {
        this(delivery, DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_MAX_TIMEOUT);
    }

    /** Creates a bridge with an explicit positive heartbeat interval. */
    public AgentSseBridge(EventDelivery delivery, Duration heartbeatInterval) {
        this(delivery, heartbeatInterval, DEFAULT_MAX_TIMEOUT);
    }

    /**
     * Creates a bridge enforcing both heartbeat cadence and an upper bound clamping every
     * caller-supplied subscription timeout.
     */
    public AgentSseBridge(EventDelivery delivery, Duration heartbeatInterval, Duration maxTimeout) {
        this.delivery = Objects.requireNonNull(delivery, "delivery");
        this.heartbeatInterval = requirePositive(heartbeatInterval, "heartbeatInterval");
        this.maxTimeout = requirePositive(maxTimeout, "maxTimeout");
    }

    /** Returns the core delivery engine backing every connection created by this bridge. */
    public EventDelivery delivery() {
        return delivery;
    }

    /** Returns the heartbeat interval passed to each opened delivery subscription. */
    public Duration heartbeatInterval() {
        return heartbeatInterval;
    }

    /** Returns the upper bound applied to every caller-requested stream timeout. */
    public Duration maxTimeout() {
        return maxTimeout;
    }

    /** Returns the live-channel stream epoch stamped by the underlying delivery engine. */
    public long streamEpoch() {
        return delivery.streamEpoch();
    }

    /** Bridges a run identified by {@code runKey} using a raw {@code Last-Event-ID} header. */
    public SseEmitter bridge(RunKey runKey, String lastEventId, Duration timeout) {
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout);
    }

    /**
     * Bridges a run identified by {@code runKey} using a custom {@link WireEventTranslator} and a
     * raw {@code Last-Event-ID} header.
     */
    public SseEmitter bridge(
            RunKey runKey, String lastEventId, Duration timeout, WireEventTranslator translator) {
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout, translator);
    }

    /** Bridges an active {@link AgentRun} using a raw {@code Last-Event-ID} header. */
    public SseEmitter bridge(AgentRun<?> run, String lastEventId, Duration timeout) {
        Objects.requireNonNull(run, "run");
        return bridge(run.runKey(), EventDelivery.parseCursor(lastEventId), timeout);
    }

    /**
     * Bridges an active {@link AgentRun} using a custom {@link WireEventTranslator} and a raw
     * {@code Last-Event-ID} header.
     */
    public SseEmitter bridge(
            AgentRun<?> run, String lastEventId, Duration timeout, WireEventTranslator translator) {
        Objects.requireNonNull(run, "run");
        return bridge(run.runKey(), EventDelivery.parseCursor(lastEventId), timeout, translator);
    }

    /**
     * Bridges a run identified by {@code runKey} from an explicit dual-channel
     * {@link DeliveryCursor} using the delivery engine's default wire translator.
     *
     * <p>The returned emitter owns only its subscription; client disconnect, timeout, or transport
     * error detaches the observer while leaving the run unaffected.
     */
    public SseEmitter bridge(RunKey runKey, DeliveryCursor cursor, Duration timeout) {
        return openBridge(runKey, cursor, timeout, null);
    }

    /**
     * Bridges a run identified by {@code runKey} from an explicit dual-channel
     * {@link DeliveryCursor} using a per-connection {@link WireEventTranslator}.
     *
     * <p>Validates {@code translator} eagerly before allocating an emitter so invalid calls never
     * leak subscriptions or container callbacks.
     */
    public SseEmitter bridge(
            RunKey runKey, DeliveryCursor cursor, Duration timeout, WireEventTranslator translator) {
        Objects.requireNonNull(translator, "translator");
        return openBridge(runKey, cursor, timeout, translator);
    }

    /**
     * Allocates a Solon {@link SseEmitter}, registers disconnect/timeout/error hooks, and opens a
     * core {@link EventDelivery} subscription with either the default or supplied translator.
     */
    private SseEmitter openBridge(
            RunKey runKey, DeliveryCursor cursor, Duration timeout, WireEventTranslator translator) {
        Objects.requireNonNull(runKey, "runKey");
        requirePositive(timeout, "timeout");
        if (closed.get()) {
            throw new IllegalStateException("AgentSseBridge is closed");
        }
        Duration effectiveTimeout = clampTimeout(timeout);
        SseEmitter emitter = createEmitter(effectiveTimeout);
        DeliveryCursor effectiveCursor = cursor != null ? cursor : DeliveryCursor.START;
        SseEmitterEventSink sink = new SseEmitterEventSink(emitter);
        activeSinks.add(sink);
        if (closed.get()) {
            sink.detach();
            throw new IllegalStateException("AgentSseBridge is closed");
        }
        emitter.onCompletion(sink::detach);
        emitter.onTimeout(() -> {
            sink.detach();
            emitter.complete();
        });
        emitter.onError(error -> sink.detach());

        try {
            DeliverySubscription subscription = translator == null
                    ? delivery.open(
                            runKey, effectiveCursor, sink, effectiveTimeout, heartbeatInterval)
                    : delivery.open(
                            runKey,
                            effectiveCursor,
                            sink,
                            effectiveTimeout,
                            heartbeatInterval,
                            translator);
            sink.attach(subscription);
        } catch (RuntimeException | Error error) {
            sink.detach();
            throw error;
        }
        if (closed.get()) {
            sink.detach();
            throw new IllegalStateException("AgentSseBridge is closed");
        }
        return emitter;
    }

    /** Clamps caller-requested SSE lifetimes down to {@link #maxTimeout}. */
    private Duration clampTimeout(Duration requested) {
        return requested.compareTo(maxTimeout) > 0 ? maxTimeout : requested;
    }

    /** Creates the Solon emitter; subclasses may substitute a recording emitter in tests. */
    protected SseEmitter createEmitter(Duration timeout) {
        return new SseEmitter(saturatedMillis(timeout));
    }

    /** Returns the number of currently tracked active delivery subscriptions. */
    int activeConnectionCount() {
        return activeSinks.size();
    }

    /** Detaches every active observer subscription without cancelling any background run. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // Detach sinks rather than closing subscriptions alone so in-flight terminal callbacks
        // can never fire on emitters after close() returns.
        activeSinks.forEach(SseEmitterEventSink::detach);
        activeSinks.clear();
    }

    /** Converts large durations without throwing arithmetic overflow. */
    private static long saturatedMillis(Duration value) {
        try {
            return value.toMillis();
        } catch (ArithmeticException ignored) {
            return Long.MAX_VALUE;
        }
    }

    /** Rejects null, zero, or negative durations. */
    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Adapts core {@link WireFrame} writes and terminal signals onto one Solon {@link SseEmitter}. */
    private final class SseEmitterEventSink implements EventSink {
        private final SseEmitter emitter;
        private final AtomicBoolean finished = new AtomicBoolean();
        private final AtomicReference<DeliverySubscription> subscriptionRef = new AtomicReference<>();

        /** Captures the emitter bound to this subscription sink. */
        private SseEmitterEventSink(SseEmitter emitter) {
            this.emitter = emitter;
        }

        /** Binds the subscription handle, closing it immediately if detached or closed concurrently. */
        private void attach(DeliverySubscription subscription) {
            if (!subscriptionRef.compareAndSet(null, subscription)
                    || finished.get()
                    || closed.get()) {
                subscription.close();
                detach();
            }
        }

        /**
         * Idempotently marks this sink finished, removes it from {@link #activeSinks}, and closes
         * only the observer subscription; never touches the underlying run.
         */
        private boolean detach() {
            boolean first = finished.compareAndSet(false, true);
            activeSinks.remove(this);
            DeliverySubscription subscription = subscriptionRef.getAndSet(null);
            if (subscription != null) {
                subscription.close();
            }
            return first;
        }

        /**
         * Translates a single serialized wire frame into a Solon {@link SseEvent} while preserving
         * every {@link WireFrame.Kind} framing variant without double-quoting raw payloads.
         */
        @Override
        public void send(WireFrame frame) throws IOException {
            if (finished.get()) {
                return;
            }
            SseEvent event = new SseEvent();
            switch (frame.kind()) {
                case NAMED_EVENT -> {
                    event.name(frame.event()).data(frame.data());
                    appendMetadata(event, frame);
                }
                case DATA, RAW_DATA -> {
                    // Solon SseEvent.data(Object) writes raw text without JSON-quoting sentinels like [DONE].
                    event.data(frame.data());
                    appendMetadata(event, frame);
                }
                case COMMENT -> event.comment(frame.data());
                default -> throw new IllegalStateException(
                        "Unsupported WireFrame.Kind: " + frame.kind());
            }
            try {
                emitter.send(event);
            } catch (IOException error) {
                detach();
                throw error;
            } catch (IllegalStateException error) {
                detach();
                throw new IOException("SSE emitter is already completed", error);
            } catch (RuntimeException error) {
                detach();
                throw error;
            }
        }

        /** Appends optional {@code id:} and {@code retry:} fields shared by data-bearing frames. */
        private static void appendMetadata(SseEvent event, WireFrame frame) {
            if (frame.id() != null && !frame.id().isBlank()) {
                event.id(frame.id());
            }
            if (frame.retryMs() > 0L) {
                event.retry(frame.retryMs());
            }
        }

        /** Completes the emitter and removes its subscription at most once. */
        @Override
        public void complete() {
            if (detach()) {
                emitter.complete();
            }
        }

        /** Reports transport failure and completes the emitter at most once. */
        @Override
        public void fail(Throwable error) {
            if (detach()) {
                emitter.error(error);
                if (!emitter.isCompleted()) {
                    emitter.complete();
                }
            }
        }
    }
}
