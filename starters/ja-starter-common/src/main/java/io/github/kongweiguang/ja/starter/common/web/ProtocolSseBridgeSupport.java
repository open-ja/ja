/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.web;

import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Shared translator resolution and case-insensitive HTTP response header assembly used by Spring
 * MVC and Solon {@code ProtocolSseBridge} adapters.
 *
 * @author kongweiguang
 */
public final class ProtocolSseBridgeSupport {
    /** Canonical HTTP Content-Type header name. */
    public static final String CONTENT_TYPE_HEADER = "Content-Type";

    private ProtocolSseBridgeSupport() {
    }

    /** Resolves a non-null {@link WireEventTranslator} using {@code defaultOptions} when null. */
    public static WireEventTranslator resolveTranslator(
            ProtocolAdapter adapter,
            ProtocolStreamOptions options,
            ProtocolStreamOptions defaultOptions) {
        Objects.requireNonNull(adapter, "adapter");
        ProtocolStreamOptions effectiveOptions = options == null ? defaultOptions : options;
        return Objects.requireNonNull(
                adapter.streamTranslator(effectiveOptions),
                "adapter.streamTranslator(options) must not return null");
    }

    /** Resolves {@code protocolId} from {@code registry} and builds its deduplicated header map. */
    public static Map<String, String> responseHeaders(
            ProtocolAdapterRegistry registry, String protocolId, boolean streaming) {
        return responseHeaders(registry.require(protocolId), streaming);
    }

    /**
     * Builds an immutable header map containing {@code Content-Type} and every protocol-specific
     * response header declared by {@code adapter} for streaming or non-streaming responses.
     *
     * <p>Deduplicates header names case-insensitively while preserving the canonical casing of the
     * first occurrence so adapter headers such as {@code content-type} update {@code Content-Type}
     * instead of producing duplicate HTTP headers.
     */
    public static Map<String, String> responseHeaders(ProtocolAdapter adapter, boolean streaming) {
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
}
