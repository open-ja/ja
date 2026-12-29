/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.middleware;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.model.Message;
import java.util.Objects;

/**
 * Sealed decision returned by {@link InputGuardrail} and {@link OutputGuardrail} evaluations.
 *
 * <p>Unlike {@link GuardrailDecision} which governs tool-call preflight and human suspension,
 * content guard decisions operate directly on user and assistant messages so callers can allow,
 * rewrite, reject, or request a bounded corrective retry.
 *
 * @author kongweiguang
 */
public sealed interface ContentGuardDecision permits
        ContentGuardDecision.Allow,
        ContentGuardDecision.Transform,
        ContentGuardDecision.Reject,
        ContentGuardDecision.Retry {

    /** Shared stateless allow decision to avoid unnecessary allocations on clean messages. */
    ContentGuardDecision ALLOW = new Allow();

    /** Returns the shared allow decision. */
    static ContentGuardDecision allow() {
        return ALLOW;
    }

    /** Permits the message to proceed unchanged. */
    record Allow() implements ContentGuardDecision {
    }

    /**
     * Replaces the evaluated message with a sanitized or bounded copy while preserving metadata.
     *
     * @param transformed non-null replacement message
     * @param reason non-null normalized explanation; blank values normalize to {@code ""}
     */
    record Transform(Message transformed, String reason) implements ContentGuardDecision {
        /** Rejects a missing replacement message and normalizes optional explanation text. */
        public Transform {
            Objects.requireNonNull(transformed, "transformed");
            reason = reason == null || reason.isBlank() ? "" : reason.strip();
        }
    }

    /**
     * Blocks the message from continuing and supplies a stable error code and user-safe text.
     *
     * @param errorCode non-null stable error code for audit and transport mapping
     * @param safeMessage non-blank message safe to surface to callers
     * @param reason non-null normalized internal explanation; blank values normalize to {@code ""}
     */
    record Reject(JaErrorCode errorCode, String safeMessage, String reason)
            implements ContentGuardDecision {
        /** Validates error metadata so blocked messages always carry actionable safe diagnostics. */
        public Reject {
            Objects.requireNonNull(errorCode, "errorCode");
            Objects.requireNonNull(safeMessage, "safeMessage");
            if (safeMessage.isBlank()) {
                throw new IllegalArgumentException("safeMessage cannot be blank");
            }
            reason = reason == null || reason.isBlank() ? "" : reason.strip();
        }
    }

    /**
     * Requests a bounded model retry carrying corrective guidance.
     *
     * <p>Intended for {@link OutputGuardrail}; callers must enforce a finite retry ceiling so a
     * guardrail can never trap a run in an unbounded regeneration loop.
     *
     * @param correctiveFeedback non-blank feedback guiding the retry
     * @param reason non-null normalized explanation; blank values normalize to {@code ""}
     */
    record Retry(String correctiveFeedback, String reason) implements ContentGuardDecision {
        /** Validates corrective feedback and normalizes optional explanation text. */
        public Retry {
            Objects.requireNonNull(correctiveFeedback, "correctiveFeedback");
            if (correctiveFeedback.isBlank()) {
                throw new IllegalArgumentException("correctiveFeedback cannot be blank");
            }
            reason = reason == null || reason.isBlank() ? "" : reason.strip();
        }
    }
}
