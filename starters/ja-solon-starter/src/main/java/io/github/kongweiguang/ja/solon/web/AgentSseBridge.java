/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.web;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.starter.common.web.AgentSseBridgeSupport;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;
import org.noear.solon.web.sse.SseEmitter;
import org.noear.solon.web.sse.SseEvent;

/**
 * Thin Solon {@link SseEmitter} adapter delegating subscription lifecycle management to
 * {@link AgentSseBridgeSupport}.
 *
 * @author kongweiguang
 */
public class AgentSseBridge implements AutoCloseable {
    /** Default keep-alive interval between SSE heartbeat frames. */
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL =
            AgentSseBridgeSupport.DEFAULT_HEARTBEAT_INTERVAL;
    /** Default maximum SSE subscription lifetime matching {@code RuntimeSettings} defaults. */
    public static final Duration DEFAULT_MAX_TIMEOUT = AgentSseBridgeSupport.DEFAULT_MAX_TIMEOUT;

    private static final AgentSseBridgeSupport.EmitterAdapter<SseEmitter> ADAPTER =
            new SolonEmitterAdapter();

    private final AgentSseBridgeSupport<SseEmitter> support;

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
        this.support = new AgentSseBridgeSupport<>(
                delivery, "delivery", heartbeatInterval, maxTimeout, ADAPTER);
    }

    /** Returns the core delivery engine backing every connection created by this bridge. */
    public EventDelivery delivery() {
        return support.delivery();
    }

    /** Returns the heartbeat interval passed to each opened delivery subscription. */
    public Duration heartbeatInterval() {
        return support.heartbeatInterval();
    }

    /** Returns the upper bound applied to every caller-requested stream timeout. */
    public Duration maxTimeout() {
        return support.maxTimeout();
    }

    /** Returns the live-channel stream epoch stamped by the underlying delivery engine. */
    public long streamEpoch() {
        return support.streamEpoch();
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
     */
    public SseEmitter bridge(RunKey runKey, DeliveryCursor cursor, Duration timeout) {
        return support.openBridge(runKey, cursor, timeout, null, this::createEmitter);
    }

    /**
     * Bridges a run identified by {@code runKey} from an explicit dual-channel
     * {@link DeliveryCursor} using a per-connection {@link WireEventTranslator}.
     */
    public SseEmitter bridge(
            RunKey runKey, DeliveryCursor cursor, Duration timeout, WireEventTranslator translator) {
        Objects.requireNonNull(translator, "translator");
        return support.openBridge(runKey, cursor, timeout, translator, this::createEmitter);
    }

    /** Creates the Solon emitter; subclasses may substitute a recording emitter in tests. */
    protected SseEmitter createEmitter(Duration timeout) {
        return new SseEmitter(AgentSseBridgeSupport.saturatedMillis(timeout));
    }

    /** Returns the number of currently tracked active delivery subscriptions. */
    public int activeConnectionCount() {
        return support.activeConnectionCount();
    }

    /** Detaches every active observer subscription without cancelling any background run. */
    @Override
    public void close() {
        support.close();
    }

    /** Maps {@link AgentSseBridgeSupport} lifecycle hooks onto Solon {@link SseEmitter}. */
    private static final class SolonEmitterAdapter
            implements AgentSseBridgeSupport.EmitterAdapter<SseEmitter> {
        @Override
        public void registerCallbacks(
                SseEmitter emitter,
                Runnable onCompletion,
                Runnable onTimeout,
                Consumer<Throwable> onError) {
            emitter.onCompletion(onCompletion);
            emitter.onTimeout(onTimeout);
            emitter.onError(onError);
        }

        @Override
        public void send(SseEmitter emitter, WireFrame frame) throws IOException {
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
            emitter.send(event);
        }

        @Override
        public void complete(SseEmitter emitter) {
            emitter.complete();
        }

        @Override
        public void fail(SseEmitter emitter, Throwable error) {
            emitter.error(error);
            if (!emitter.isCompleted()) {
                emitter.complete();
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
    }
}
