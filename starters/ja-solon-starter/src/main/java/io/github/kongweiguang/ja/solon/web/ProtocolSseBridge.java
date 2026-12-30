/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.web;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import org.noear.solon.web.sse.SseEmitter;

/**
 * Thin Solon bridge composing {@link AgentSseBridge} with {@link ProtocolAdapterRegistry} and
 * default {@link ProtocolStreamOptions}.
 *
 * <p>Keeps protocol framing, SSE delivery, and HTTP routing strictly decoupled: host controllers
 * retain full control over routes and authentication while delegating streaming translation and
 * protocol-required HTTP response headers (such as {@code x-vercel-ai-ui-message-stream: v1}) to
 * this helper. Mirrors Spring Boot's {@code ProtocolSseBridge} 1:1.
 *
 * @author kongweiguang
 */
public final class ProtocolSseBridge {
    private static final String CONTENT_TYPE_HEADER = "Content-Type";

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

    /**
     * Bridges {@code runKey} using an explicit {@link ProtocolAdapter} and optional stream options.
     *
     * <p>When {@code options} is {@code null}, {@link #defaultStreamOptions()} is passed to the
     * adapter so starter-configured defaults apply consistently.
     */
    public SseEmitter bridge(
            RunKey runKey,
            DeliveryCursor cursor,
            Duration timeout,
            ProtocolAdapter adapter,
            ProtocolStreamOptions options) {
        Objects.requireNonNull(adapter, "adapter");
        ProtocolStreamOptions effectiveOptions = options == null ? defaultStreamOptions : options;
        WireEventTranslator translator = Objects.requireNonNull(
                adapter.streamTranslator(effectiveOptions),
                "adapter.streamTranslator(options) must not return null");
        return sseBridge.get().bridge(runKey, cursor, timeout, translator);
    }

    /** Bridges {@code runKey} using an explicit {@link ProtocolAdapter} and default stream options. */
    public SseEmitter bridge(
            RunKey runKey, DeliveryCursor cursor, Duration timeout, ProtocolAdapter adapter) {
        return bridge(runKey, cursor, timeout, adapter, defaultStreamOptions);
    }

    /**
     * Bridges {@code runKey} using an explicit {@link ProtocolAdapter} and a {@code Last-Event-ID}
     * reconnection cursor.
     */
    public SseEmitter bridge(
            RunKey runKey,
            String lastEventId,
            Duration timeout,
            ProtocolAdapter adapter,
            ProtocolStreamOptions options) {
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout, adapter, options);
    }

    /**
     * Bridges {@code runKey} by resolving {@code protocolId} from {@link #registry()} and parsing
     * {@code lastEventId} via {@link EventDelivery#parseCursor(String)}.
     */
    public SseEmitter bridge(
            RunKey runKey,
            String lastEventId,
            Duration timeout,
            String protocolId,
            ProtocolStreamOptions options) {
        ProtocolAdapter adapter = registry.require(protocolId);
        return bridge(runKey, EventDelivery.parseCursor(lastEventId), timeout, adapter, options);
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
        ProtocolAdapter adapter = registry.require(protocolId);
        return bridge(runKey, cursor, timeout, adapter, options);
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

    /**
     * Builds an immutable header map containing {@code Content-Type} and every protocol-specific
     * response header declared by {@code adapter} for streaming or non-streaming responses.
     *
     * <p>Deduplicates header names case-insensitively while preserving the canonical casing of the
     * first occurrence so adapter headers such as {@code content-type} update {@code Content-Type}
     * instead of producing duplicate HTTP headers.
     */
    public Map<String, String> responseHeaders(ProtocolAdapter adapter, boolean streaming) {
        Objects.requireNonNull(adapter, "adapter");
        Map<String, String> headers = new LinkedHashMap<>();
        Map<String, String> canonicalNames = new HashMap<>();
        String contentType = adapter.contentType(streaming);
        if (contentType != null && !contentType.isBlank()) {
            putHeader(headers, canonicalNames, CONTENT_TYPE_HEADER, contentType);
        }
        Map<String, String> protocolHeaders = adapter.responseHeaders(streaming);
        if (protocolHeaders != null) {
            protocolHeaders.forEach((name, value) -> {
                if (name != null && !name.isBlank() && value != null) {
                    putHeader(headers, canonicalNames, name, value);
                }
            });
        }
        return Collections.unmodifiableMap(headers);
    }

    /** Inserts or replaces a header case-insensitively while preserving its first canonical name. */
    private static void putHeader(
            Map<String, String> headers,
            Map<String, String> canonicalNames,
            String name,
            String value) {
        String normalized = name.toLowerCase(Locale.ROOT);
        String canonicalName = canonicalNames.computeIfAbsent(normalized, ignored -> name);
        headers.put(canonicalName, value);
    }

    /** Resolves {@code protocolId} via {@link #registry()} and returns its HTTP response headers. */
    public Map<String, String> responseHeaders(String protocolId, boolean streaming) {
        return responseHeaders(registry.require(protocolId), streaming);
    }

    /** Validates the shared {@link AgentSseBridge} eagerly and binds it behind a supplier. */
    private static Supplier<AgentSseBridge> bindBridge(AgentSseBridge bridge) {
        AgentSseBridge required = Objects.requireNonNull(bridge, "sseBridge");
        return () -> required;
    }
}
