/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.web;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.starter.common.web.ProtocolSseBridgeSupport;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.http.HttpHeaders;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Thin Spring MVC bridge composing {@link AgentSseBridge} with {@link ProtocolAdapterRegistry}
 * and default {@link ProtocolStreamOptions}.
 *
 * @author kongweiguang
 */
public final class ProtocolSseBridge {
    private final Supplier<AgentSseBridge> sseBridge;
    private final ProtocolAdapterRegistry registry;
    private final ProtocolStreamOptions defaultStreamOptions;

    /** Creates a protocol SSE bridge using {@link ProtocolStreamOptions#defaults()}. */
    public ProtocolSseBridge(AgentSseBridge sseBridge, ProtocolAdapterRegistry registry) {
        this(sseBridge, registry, ProtocolStreamOptions.defaults());
    }

    /**
     * Creates a protocol SSE bridge backed by {@code sseBridge}, {@code registry}, and fallback
     * {@code defaultStreamOptions} applied whenever a caller passes {@code null} options.
     */
    public ProtocolSseBridge(
            AgentSseBridge sseBridge,
            ProtocolAdapterRegistry registry,
            ProtocolStreamOptions defaultStreamOptions) {
        this.sseBridge = bindBridge(sseBridge);
        this.registry = Objects.requireNonNull(registry, "registry");
        this.defaultStreamOptions =
                Objects.requireNonNull(defaultStreamOptions, "defaultStreamOptions");
    }

    /** Returns the immutable registry of available wire protocol adapters. */
    public ProtocolAdapterRegistry registry() {
        return registry;
    }

    /** Returns the default stream options used when callers omit explicit per-stream options. */
    public ProtocolStreamOptions defaultStreamOptions() {
        return defaultStreamOptions;
    }

    /** Bridges {@code runKey} using an explicit {@link ProtocolAdapter} and optional stream options. */
    public SseEmitter bridge(
            RunKey runKey,
            DeliveryCursor cursor,
            Duration timeout,
            ProtocolAdapter adapter,
            ProtocolStreamOptions options) {
        WireEventTranslator translator =
                ProtocolSseBridgeSupport.resolveTranslator(adapter, options, defaultStreamOptions);
        return sseBridge.get().bridge(runKey, cursor, timeout, translator);
    }

    /** Bridges {@code runKey} using an explicit {@link ProtocolAdapter} and default stream options. */
    public SseEmitter bridge(
            RunKey runKey, DeliveryCursor cursor, Duration timeout, ProtocolAdapter adapter) {
        return bridge(runKey, cursor, timeout, adapter, defaultStreamOptions);
    }

    /** Bridges {@code runKey} using an explicit {@link ProtocolAdapter} and a {@code Last-Event-ID} cursor. */
    public SseEmitter bridge(
            RunKey runKey,
            String lastEventId,
            Duration timeout,
            ProtocolAdapter adapter,
            ProtocolStreamOptions options) {
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout, adapter, options);
    }

    /** Bridges {@code runKey} by {@code protocolId} and {@code lastEventId}. */
    public SseEmitter bridge(
            RunKey runKey,
            String lastEventId,
            Duration timeout,
            String protocolId,
            ProtocolStreamOptions options) {
        return bridge(
                runKey,
                EventDelivery.parseCursor(lastEventId),
                timeout,
                registry.require(protocolId),
                options);
    }

    /** Bridges {@code runKey} by {@code protocolId} using {@link #defaultStreamOptions()}. */
    public SseEmitter bridge(
            RunKey runKey, String lastEventId, Duration timeout, String protocolId) {
        return bridge(runKey, lastEventId, timeout, protocolId, defaultStreamOptions);
    }

    /** Bridges {@code runKey} by {@code protocolId} from an already-parsed {@link DeliveryCursor}. */
    public SseEmitter bridge(
            RunKey runKey,
            DeliveryCursor cursor,
            Duration timeout,
            String protocolId,
            ProtocolStreamOptions options) {
        return bridge(runKey, cursor, timeout, registry.require(protocolId), options);
    }

    /** Bridges an {@link AgentRun} by {@code protocolId} using {@code lastEventId} and options. */
    public SseEmitter bridge(
            AgentRun<?> run,
            String lastEventId,
            Duration timeout,
            String protocolId,
            ProtocolStreamOptions options) {
        Objects.requireNonNull(run, "run");
        return bridge(run.runKey(), lastEventId, timeout, protocolId, options);
    }

    /** Builds Spring {@link HttpHeaders} containing {@code Content-Type} and protocol headers. */
    public HttpHeaders responseHeaders(ProtocolAdapter adapter, boolean streaming) {
        HttpHeaders headers = new HttpHeaders();
        ProtocolSseBridgeSupport.responseHeaders(adapter, streaming).forEach(headers::set);
        return headers;
    }

    /** Resolves {@code protocolId} via {@link #registry()} and returns its Spring response headers. */
    public HttpHeaders responseHeaders(String protocolId, boolean streaming) {
        return responseHeaders(registry.require(protocolId), streaming);
    }

    /** Validates the shared {@link AgentSseBridge} eagerly and binds it behind a supplier. */
    private static Supplier<AgentSseBridge> bindBridge(AgentSseBridge bridge) {
        AgentSseBridge required = Objects.requireNonNull(bridge, "sseBridge");
        return () -> required;
    }
}
