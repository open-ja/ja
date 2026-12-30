/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.Objects;

/**
 * Framework-neutral serialized event frame emitted to transport sinks such as SSE or WebSockets.
 *
 * <p>Supports both named Ja wire events ({@link Kind#NAMED_EVENT}) and protocol-adapter frames
 * such as unnamed JSON chunks ({@link Kind#DATA}), non-JSON stream sentinels like {@code [DONE]}
 * ({@link Kind#RAW_DATA}), and SSE comment keep-alives ({@link Kind#COMMENT}).
 *
 * @author kongweiguang
 * @param kind wire framing kind controlling how transport sinks serialize this frame
 * @param id optional wire event identifier used for client reconnection tracking
 * @param event required non-blank event type name when {@code kind == Kind.NAMED_EVENT}; optional
 *     (blank normalized to {@code null}) for other frame kinds
 * @param data required serialized event payload or comment text
 * @param retryMs optional client reconnect backoff hint in milliseconds, zero to omit
 */
public record WireFrame(Kind kind, String id, String event, String data, long retryMs) {
    /**
     * Wire framing category telling transport bridges whether to write an {@code event:} field,
     * unnamed JSON {@code data:}, raw non-JSON {@code data:}, or an SSE comment line.
     *
     * @author kongweiguang
     */
    public enum Kind {
        /** Named SSE event carrying both an {@code event:} header and a JSON {@code data:} body. */
        NAMED_EVENT,
        /** Unnamed SSE JSON payload carrying only {@code data:} (and optional {@code id:}). */
        DATA,
        /** Unnamed SSE raw non-JSON payload such as OpenAI or AI SDK {@code [DONE]} sentinels. */
        RAW_DATA,
        /** SSE comment line such as {@code : keep-alive} carrying no event dispatch. */
        COMMENT
    }

    /** Validates framing invariants, normalizing blank event names on non-named frames to {@code null}. */
    public WireFrame {
        Objects.requireNonNull(kind, "kind");
        if (kind == Kind.NAMED_EVENT) {
            if (event == null || event.isBlank()) {
                throw JaException.invalidArgument("event cannot be blank");
            }
        } else if (event != null && event.isBlank()) {
            event = null;
        }
        Objects.requireNonNull(data, "data");
        if (retryMs < 0L) {
            throw JaException.invalidArgument("retryMs cannot be negative");
        }
    }

    /** Creates a {@link Kind#NAMED_EVENT} frame with explicit identifier and retry backoff hint. */
    public static WireFrame namedEvent(String id, String event, String data, long retryMs) {
        return new WireFrame(Kind.NAMED_EVENT, id, event, data, retryMs);
    }

    /** Creates a {@link Kind#NAMED_EVENT} frame without an event identifier or retry hint. */
    public static WireFrame of(String event, String data) {
        return new WireFrame(Kind.NAMED_EVENT, null, event, data, 0L);
    }

    /** Creates a {@link Kind#NAMED_EVENT} frame with an event identifier and no retry hint. */
    public static WireFrame of(String id, String event, String data) {
        return new WireFrame(Kind.NAMED_EVENT, id, event, data, 0L);
    }

    /** Creates an unnamed {@link Kind#DATA} JSON frame without an identifier. */
    public static WireFrame data(String json) {
        return new WireFrame(Kind.DATA, null, null, json, 0L);
    }

    /** Creates an unnamed {@link Kind#DATA} JSON frame carrying a reconnect identifier. */
    public static WireFrame data(String id, String json) {
        return new WireFrame(Kind.DATA, id, null, json, 0L);
    }

    /** Creates an unnamed {@link Kind#RAW_DATA} frame for non-JSON sentinels such as {@code [DONE]}. */
    public static WireFrame rawData(String data) {
        return new WireFrame(Kind.RAW_DATA, null, null, data, 0L);
    }

    /** Creates an SSE {@link Kind#COMMENT} keep-alive or diagnostic frame. */
    public static WireFrame comment(String comment) {
        return new WireFrame(Kind.COMMENT, null, null, comment, 0L);
    }
}
