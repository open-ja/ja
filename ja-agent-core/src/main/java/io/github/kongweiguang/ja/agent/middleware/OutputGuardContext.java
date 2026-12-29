/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.middleware;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable evaluation context passed to {@link OutputGuardrail} before assistant output commits.
 *
 * @author kongweiguang
 * @param sessionKey owning session partition identity
 * @param runId non-blank owning run identifier
 * @param turnIndex zero-based turn index within the run
 * @param attemptIndex zero-based model attempt index within the turn
 * @param metadata immutable auxiliary metadata map
 */
public record OutputGuardContext(
        SessionKey sessionKey,
        String runId,
        int turnIndex,
        int attemptIndex,
        Map<String, String> metadata) {

    /** Validates identifiers and non-negative indices while freezing metadata defensively. */
    public OutputGuardContext {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(runId, "runId");
        if (runId.isBlank()) {
            throw new IllegalArgumentException("runId cannot be blank");
        }
        if (turnIndex < 0) {
            throw new IllegalArgumentException("turnIndex cannot be negative");
        }
        if (attemptIndex < 0) {
            throw new IllegalArgumentException("attemptIndex cannot be negative");
        }
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    /** Creates a context with empty metadata. */
    public OutputGuardContext(SessionKey sessionKey, String runId, int turnIndex, int attemptIndex) {
        this(sessionKey, runId, turnIndex, attemptIndex, Map.of());
    }
}
