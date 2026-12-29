/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.middleware;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable evaluation context passed to {@link InputGuardrail} before user content enters a run.
 *
 * <p>All correlation metadata travels explicitly on this record rather than thread-local state so
 * guardrails remain deterministic across virtual threads and replayed inputs.
 *
 * @author kongweiguang
 * @param sessionKey owning session partition identity
 * @param runId non-blank owning run identifier
 * @param source non-blank entry source such as {@code "start"}, {@code "steer"}, or {@code "follow_up"}
 * @param metadata immutable auxiliary metadata map
 */
public record InputGuardContext(
        SessionKey sessionKey,
        String runId,
        String source,
        Map<String, String> metadata) {

    /** Source label for the initial prompt starting a run. */
    public static final String SOURCE_START = "start";
    /** Source label for a mid-run steering message. */
    public static final String SOURCE_STEER = "steer";
    /** Source label for a queued follow-up message. */
    public static final String SOURCE_FOLLOW_UP = "follow_up";

    /** Validates required identifiers and freezes metadata directly with {@link Map#copyOf(Map)}. */
    public InputGuardContext {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(runId, "runId");
        if (runId.isBlank()) {
            throw new IllegalArgumentException("runId cannot be blank");
        }
        Objects.requireNonNull(source, "source");
        if (source.isBlank()) {
            throw new IllegalArgumentException("source cannot be blank");
        }
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    /** Creates a context with empty metadata. */
    public InputGuardContext(SessionKey sessionKey, String runId, String source) {
        this(sessionKey, runId, source, Map.of());
    }
}
