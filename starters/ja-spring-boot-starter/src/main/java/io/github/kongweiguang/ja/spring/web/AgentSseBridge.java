/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.web;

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
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Thin Spring MVC {@link SseEmitter} adapter delegating subscription lifecycle management to
 * {@link AgentSseBridgeSupport}.
 *
 * @author kongweiguang
 */
public class AgentSseBridge implements AutoCloseable {
    /** Default keep-alive heartbeat interval matching {@code RuntimeSettings} defaults. */
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL =
            AgentSseBridgeSupport.DEFAULT_HEARTBEAT_INTERVAL;
    /** Default maximum SSE subscription lifetime matching {@code RuntimeSettings} defaults. */
    public static final Duration DEFAULT_MAX_TIMEOUT = AgentSseBridgeSupport.DEFAULT_MAX_TIMEOUT;

    private static final AgentSseBridgeSupport.EmitterAdapter<SseEmitter> ADAPTER =
            new SpringEmitterAdapter();

    private final AgentSseBridgeSupport<SseEmitter> support;

    /** Creates a bridge using the shared delivery engine and default heartbeat and max timeout. */
    public AgentSseBridge(EventDelivery eventDelivery) {
        this(eventDelivery, DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_MAX_TIMEOUT);
    }

    /** Creates a bridge using the shared delivery engine and an explicit heartbeat interval. */
    public AgentSseBridge(EventDelivery eventDelivery, Duration heartbeatInterval) {
        this(eventDelivery, heartbeatInterval, DEFAULT_MAX_TIMEOUT);
    }

    /**
     * Creates a bridge enforcing both heartbeat cadence and an upper bound clamping every
     * caller-supplied subscription timeout.
     */
    public AgentSseBridge(
            EventDelivery eventDelivery, Duration heartbeatInterval, Duration maxTimeout) {
        this.support = new AgentSseBridgeSupport<>(
                eventDelivery, "eventDelivery", heartbeatInterval, maxTimeout, ADAPTER);
    }

    /** Returns the core delivery engine backing every connection created by this bridge. */
    public EventDelivery delivery() {
        return support.delivery();
    }

    /** Returns the configured heartbeat interval passed to every subscription. */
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

    /**
     * Bridges a run identified by {@code runKey}, parsing {@code Last-Event-ID} via
     * {@link EventDelivery#parseCursor(String)}.
     */
    public SseEmitter bridge(RunKey runKey, String lastEventId, Duration timeout) {
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout);
    }

    /**
     * Bridges a run identified by {@code runKey} using a custom {@link WireEventTranslator},
     * parsing {@code Last-Event-ID} via {@link EventDelivery#parseCursor(String)}.
     */
    public SseEmitter bridge(
            RunKey runKey, String lastEventId, Duration timeout, WireEventTranslator translator) {
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout, translator);
    }

    /**
     * Bridges an {@link AgentRun}, parsing {@code Last-Event-ID} via
     * {@link EventDelivery#parseCursor(String)}.
     */
    public SseEmitter bridge(AgentRun<?> run, String lastEventId, Duration timeout) {
        Objects.requireNonNull(run, "run");
        return bridge(run.runKey(), EventDelivery.parseCursor(lastEventId), timeout);
    }

    /**
     * Bridges an {@link AgentRun} using a custom {@link WireEventTranslator}, parsing
     * {@code Last-Event-ID} via {@link EventDelivery#parseCursor(String)}.
     */
    public SseEmitter bridge(
            AgentRun<?> run, String lastEventId, Duration timeout, WireEventTranslator translator) {
        Objects.requireNonNull(run, "run");
        return bridge(run.runKey(), EventDelivery.parseCursor(lastEventId), timeout, translator);
    }

    /**
     * Opens an isolated {@link EventDelivery} subscription backed by a Spring MVC
     * {@link SseEmitter} using the delivery engine's default wire translator.
     */
    public SseEmitter bridge(RunKey runKey, DeliveryCursor cursor, Duration timeout) {
        return support.openBridge(runKey, cursor, timeout, null, this::createEmitter);
    }

    /**
     * Opens an isolated {@link EventDelivery} subscription backed by a Spring MVC
     * {@link SseEmitter} using an explicit per-connection {@link WireEventTranslator}.
     */
    public SseEmitter bridge(
            RunKey runKey, DeliveryCursor cursor, Duration timeout, WireEventTranslator translator) {
        Objects.requireNonNull(translator, "translator");
        return support.openBridge(runKey, cursor, timeout, translator, this::createEmitter);
    }

    /** Creates the underlying emitter; subclasses may substitute a recording emitter in tests. */
    protected SseEmitter createEmitter(Duration timeout) {
        return new SseEmitter(AgentSseBridgeSupport.saturatedMillis(timeout));
    }

    /** Returns the number of active transport subscriptions currently tracked by this bridge. */
    public int activeConnectionCount() {
        return support.activeConnectionCount();
    }

    /** Detaches every active subscription cleanly without cancelling any background run. */
    @Override
    public void close() {
        support.close();
    }

    /** Maps {@link AgentSseBridgeSupport} lifecycle hooks onto Spring MVC {@link SseEmitter}. */
    private static final class SpringEmitterAdapter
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
            SseEmitter.SseEventBuilder builder = SseEmitter.event();
            switch (frame.kind()) {
                case NAMED_EVENT -> {
                    appendFrameMetadata(builder, frame);
                    // Always emit pre-serialized wire payloads with TEXT_PLAIN so a host app's
                    // MappingJackson2HttpMessageConverter never double-quotes JSON strings.
                    builder.name(frame.event()).data(frame.data(), MediaType.TEXT_PLAIN);
                }
                case DATA, RAW_DATA -> {
                    appendFrameMetadata(builder, frame);
                    // Use TEXT_PLAIN for both pre-serialized JSON and raw sentinels like [DONE]
                    // so Spring writes the wire text verbatim without JSON-quoting.
                    builder.data(frame.data(), MediaType.TEXT_PLAIN);
                }
                case COMMENT -> builder.comment(frame.data());
                default -> throw new IllegalStateException(
                        "Unsupported WireFrame.Kind: " + frame.kind());
            }
            emitter.send(builder);
        }

        @Override
        public void complete(SseEmitter emitter) {
            emitter.complete();
        }

        @Override
        public void fail(SseEmitter emitter, Throwable error) {
            emitter.completeWithError(error);
        }

        /** Appends optional {@code id:} and {@code retry:} headers shared by data-bearing frames. */
        private static void appendFrameMetadata(SseEmitter.SseEventBuilder builder, WireFrame frame) {
            if (frame.id() != null && !frame.id().isBlank()) {
                builder.id(frame.id());
            }
            if (frame.retryMs() > 0L) {
                builder.reconnectTime(frame.retryMs());
            }
        }
    }
}
