/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.agui;

import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Clock;
import java.util.Map;
import java.util.Objects;

/**
 * AG-UI 1.0 {@link ProtocolAdapter} bridging Ja agent runs onto standard AG-UI SSE event streams.
 *
 * <p>AG-UI is strictly an event-stream protocol, so {@link #supportsNonStreaming()} returns
 * {@code false} and {@link #encodeResponse} fails fast with an invalid-argument error rather than
 * inventing a non-standard batch envelope.
 *
 * @author kongweiguang
 */
public final class AgUiProtocolAdapter implements ProtocolAdapter {
    /** Stable protocol registry identifier for AG-UI 1.0. */
    public static final String PROTOCOL_ID = "ag-ui";

    private static final String SSE_CONTENT_TYPE = "text/event-stream; charset=utf-8";
    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final Map<String, String> STREAMING_HEADERS = Map.of(
            "Cache-Control", "no-cache",
            "X-Accel-Buffering", "no");

    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates an AG-UI adapter with default Jackson JSON codec and fail-closed media policy. */
    public AgUiProtocolAdapter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /** Creates an AG-UI adapter using the supplied JSON codec and default media policy. */
    public AgUiProtocolAdapter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates an AG-UI adapter with explicit JSON codec and media policy.
     *
     * @param codec non-null JSON codec
     * @param mediaPolicy non-null inbound media validation policy
     */
    public AgUiProtocolAdapter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /** Returns {@code "ag-ui"}. */
    @Override
    public String protocolId() {
        return PROTOCOL_ID;
    }

    /** Returns SSE content type when streaming and JSON content type for error responses. */
    @Override
    public String contentType(boolean streaming) {
        return streaming ? SSE_CONTENT_TYPE : JSON_CONTENT_TYPE;
    }

    /** Returns {@code Cache-Control: no-cache} for streaming responses and an empty map otherwise. */
    @Override
    public Map<String, String> responseHeaders(boolean streaming) {
        return streaming ? STREAMING_HEADERS : Map.of();
    }

    /** Returns {@code false} because AG-UI 1.0 is an event-stream-only protocol. */
    @Override
    public boolean supportsNonStreaming() {
        return false;
    }

    /** Returns an inbound request converter sharing this adapter's codec and media policy. */
    public AgUiRequestConverter requestConverter() {
        return new AgUiRequestConverter(codec, mediaPolicy);
    }

    /** Creates a stateful per-connection {@code AgUiStreamSession} factory. */
    @Override
    public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
        ProtocolStreamOptions effective =
                options == null ? ProtocolStreamOptions.defaults() : options;
        return context -> new AgUiStreamSession(context, effective, codec, Clock.systemUTC());
    }

    /** Rejects non-streaming response encoding because AG-UI requires SSE event delivery. */
    @Override
    public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
        throw JaException.invalidArgument("AG-UI protocol requires streaming mode");
    }

    /**
     * Encodes an error into a spec-compliant AG-UI {@code RUN_ERROR} event carrying {@code message}
     * and {@code code} fields.
     */
    @Override
    public String encodeError(Throwable error) {
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        Map<String, Object> root = JsonMaps.builder()
                .put("type", "RUN_ERROR")
                .put("message", payload.message())
                .put("code", payload.errorCode())
                .put("timestamp", System.currentTimeMillis())
                .build();
        return codec.toJson(root);
    }
}
