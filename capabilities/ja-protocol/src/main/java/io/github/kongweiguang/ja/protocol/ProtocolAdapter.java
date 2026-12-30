/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import java.util.Map;

/**
 * Pluggable wire protocol adapter translating Ja runs to and from an external client protocol.
 *
 * <p>Implementations stay strictly framework-neutral (no Servlet, Spring, or Solon types) so the
 * same adapter serves streaming SSE bridges, synchronous HTTP endpoints, and tests uniformly.
 *
 * @author kongweiguang
 */
public interface ProtocolAdapter {
    /**
     * Returns the stable, lowercase protocol identifier used for registry lookup.
     *
     * @return non-blank protocol identifier (for example {@code "openai-chat"})
     */
    String protocolId();

    /**
     * Returns the HTTP {@code Content-Type} header value for streaming or non-streaming responses.
     *
     * @param streaming {@code true} for SSE/chunked streaming, {@code false} for a single JSON body
     * @return non-blank media type header value
     */
    String contentType(boolean streaming);

    /**
     * Returns additional protocol-required HTTP response headers beyond {@code Content-Type}.
     *
     * @param streaming {@code true} for streaming responses, {@code false} for non-streaming bodies
     * @return immutable header map; defaults to empty
     */
    default Map<String, String> responseHeaders(boolean streaming) {
        return Map.of();
    }

    /**
     * Returns whether this protocol supports synchronous single-body JSON responses via
     * {@link #encodeResponse(AgentResult, ProtocolResponseOptions)}.
     *
     * @return {@code true} when non-streaming JSON encoding is supported; defaults to {@code true}
     */
    default boolean supportsNonStreaming() {
        return true;
    }

    /**
     * Creates a {@link WireEventTranslator} producing isolated per-connection streaming sessions.
     *
     * @param options streaming rendering options; {@code null} falls back to defaults
     * @return non-null translator pluggable directly into {@code EventDelivery}
     */
    WireEventTranslator streamTranslator(ProtocolStreamOptions options);

    /**
     * Encodes a finalized {@link AgentResult} into a single non-streaming protocol JSON body.
     *
     * @param result finalized run result
     * @param options response rendering options; {@code null} falls back to defaults
     * @return serialized protocol response JSON
     */
    String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options);

    /**
     * Encodes a failure into this protocol's redacted JSON error envelope.
     *
     * @param error failure raised during admission, execution, or delivery
     * @return serialized redacted protocol error JSON
     */
    String encodeError(Throwable error);
}
