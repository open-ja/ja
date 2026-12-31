/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.web;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.DeliverySubscription;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventSink;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.run.RunKey;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Framework-neutral subscription lifecycle and shutdown coordinator shared by Spring MVC and Solon
 * {@code AgentSseBridge} implementations.
 *
 * <p>Declared {@code final} so constructor validation never triggers finalizer-attack findings.
 * {@link #close()} strictly detaches active observer sinks without cancelling runs and without
 * calling {@code emitter.complete()}, preventing in-flight terminal callbacks from racing with
 * bridge shutdown.
 *
 * @param <E> container-specific SSE emitter type
 * @author kongweiguang
 */
public final class AgentSseBridgeSupport<E> implements AutoCloseable {
    /** Default keep-alive heartbeat interval matching {@code RuntimeSettings} defaults. */
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(15L);
    /** Default maximum SSE subscription lifetime matching {@code RuntimeSettings} defaults. */
    public static final Duration DEFAULT_MAX_TIMEOUT = Duration.ofMinutes(10L);

    private final EventDelivery eventDelivery;
    private final Duration heartbeatInterval;
    private final Duration maxTimeout;
    private final EmitterAdapter<E> adapter;
    private final Set<ManagedSink> activeSinks = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates a coordinator backed by {@code eventDelivery} and {@code adapter}. */
    public AgentSseBridgeSupport(
            EventDelivery eventDelivery,
            String deliveryParamName,
            Duration heartbeatInterval,
            Duration maxTimeout,
            EmitterAdapter<E> adapter) {
        this.eventDelivery = Objects.requireNonNull(eventDelivery, deliveryParamName);
        this.heartbeatInterval = requirePositive(heartbeatInterval, "heartbeatInterval");
        this.maxTimeout = requirePositive(maxTimeout, "maxTimeout");
        this.adapter = Objects.requireNonNull(adapter, "adapter");
    }

    /** Returns the core delivery engine backing every connection created by this bridge. */
    public EventDelivery delivery() {
        return eventDelivery;
    }

    /** Returns the configured heartbeat interval passed to every subscription. */
    public Duration heartbeatInterval() {
        return heartbeatInterval;
    }

    /** Returns the upper bound applied to every caller-requested stream timeout. */
    public Duration maxTimeout() {
        return maxTimeout;
    }

    /** Returns the live-channel stream epoch stamped by the underlying delivery engine. */
    public long streamEpoch() {
        return eventDelivery.streamEpoch();
    }

    /** Returns the number of active transport subscriptions currently tracked by this bridge. */
    public int activeConnectionCount() {
        return activeSinks.size();
    }

    /**
     * Opens an isolated {@link EventDelivery} subscription backed by a framework emitter created
     * through {@code emitterFactory}.
     *
     * <p>Disconnect, timeout, and error callbacks are registered before opening delivery so a race
     * with an immediate container disconnect still closes the subscription cleanly without touching
     * the run.
     */
    public E openBridge(
            RunKey runKey,
            DeliveryCursor cursor,
            Duration timeout,
            WireEventTranslator translator,
            Function<Duration, E> emitterFactory) {
        Objects.requireNonNull(runKey, "runKey");
        requirePositive(timeout, "timeout");
        if (closed.get()) {
            throw new IllegalStateException("AgentSseBridge is closed");
        }
        Duration effectiveTimeout = clampTimeout(timeout);
        E emitter = emitterFactory.apply(effectiveTimeout);
        DeliveryCursor effectiveCursor = cursor == null ? DeliveryCursor.START : cursor;
        ManagedSink sink = new ManagedSink(emitter);
        activeSinks.add(sink);
        if (closed.get()) {
            sink.detach();
            throw new IllegalStateException("AgentSseBridge is closed");
        }
        adapter.registerCallbacks(
                emitter,
                sink::detach,
                () -> {
                    if (sink.detach()) {
                        adapter.complete(emitter);
                    }
                },
                error -> sink.detach());

        try {
            DeliverySubscription subscription = translator == null
                    ? eventDelivery.open(
                            runKey, effectiveCursor, sink, effectiveTimeout, heartbeatInterval)
                    : eventDelivery.open(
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

    /**
     * Detaches every active subscription cleanly without cancelling any background run and without
     * invoking {@code emitter.complete()}.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // Detach sinks rather than closing subscriptions alone or completing emitters directly so
        // in-flight terminal callbacks cannot fire on emitters after close() returns.
        activeSinks.forEach(ManagedSink::detach);
        activeSinks.clear();
    }

    /** Clamps caller-requested SSE lifetimes down to {@link #maxTimeout}. */
    private Duration clampTimeout(Duration requested) {
        return requested.compareTo(maxTimeout) > 0 ? maxTimeout : requested;
    }

    /** Rejects null, zero, or negative durations before delegating to {@link EventDelivery}. */
    public static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Converts very large durations without overflowing container millisecond timeouts. */
    public static long saturatedMillis(Duration value) {
        try {
            return value.toMillis();
        } catch (ArithmeticException ignored) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Container-specific hooks adapting a concrete SSE emitter onto {@link AgentSseBridgeSupport}.
     *
     * @param <E> container-specific SSE emitter type
     * @author kongweiguang
     */
    public interface EmitterAdapter<E> {
        /** Registers container completion, timeout, and error callbacks on {@code emitter}. */
        void registerCallbacks(
                E emitter,
                Runnable onCompletion,
                Runnable onTimeout,
                Consumer<Throwable> onError);

        /** Writes a single pre-serialized {@link WireFrame} onto {@code emitter}. */
        void send(E emitter, WireFrame frame) throws IOException;

        /** Completes {@code emitter} normally. */
        void complete(E emitter);

        /** Terminates {@code emitter} with {@code error}. */
        void fail(E emitter, Throwable error);
    }

    /** Adapts one sequential {@link EventDelivery} subscription onto one emitter instance. */
    private final class ManagedSink implements EventSink {
        private final E emitter;
        private final AtomicBoolean detached = new AtomicBoolean();
        private final AtomicReference<DeliverySubscription> subscription = new AtomicReference<>();

        private ManagedSink(E emitter) {
            this.emitter = emitter;
        }

        /** Binds the created subscription, immediately closing it if disconnect won the race. */
        private void attach(DeliverySubscription created) {
            if (!subscription.compareAndSet(null, created) || detached.get() || closed.get()) {
                created.close();
                detach();
            }
        }

        /** Writes one frame if still attached, detaching immediately on transport failures. */
        @Override
        public void send(WireFrame frame) throws IOException {
            if (detached.get()) {
                return;
            }
            try {
                adapter.send(emitter, frame);
            } catch (IOException | RuntimeException error) {
                detach();
                if (error instanceof IOException ioError) {
                    throw ioError;
                }
                if (error instanceof IllegalStateException illegalState) {
                    throw new IOException("SSE emitter is already completed", illegalState);
                }
                throw error;
            }
        }

        /** Completes the emitter at most once and releases only the local subscription. */
        @Override
        public void complete() {
            if (detach()) {
                adapter.complete(emitter);
            }
        }

        /** Terminates the emitter with {@code error} at most once and releases only the local subscription. */
        @Override
        public void fail(Throwable error) {
            if (detach()) {
                adapter.fail(emitter, error);
            }
        }

        /** Idempotently unsubscribes from {@link EventDelivery} without cancelling the run. */
        private boolean detach() {
            boolean first = detached.compareAndSet(false, true);
            activeSinks.remove(this);
            DeliverySubscription active = subscription.getAndSet(null);
            if (active != null) {
                active.close();
            }
            return first;
        }
    }
}
