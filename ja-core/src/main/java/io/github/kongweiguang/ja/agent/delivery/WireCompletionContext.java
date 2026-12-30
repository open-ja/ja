/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.Objects;

/**
 * Immutable stream-completion metadata supplied to {@link WireTranslationSession#onComplete}.
 *
 * <p>Lets stateful protocol translators distinguish authoritative run settlement (terminal or wait
 * states) from bounded subscription expiry so trailing sentinels such as {@code [DONE]} or
 * {@code message_stop} are emitted accurately.
 *
 * @author kongweiguang
 * @param runKey tenant-scoped run observed by this subscription
 * @param streamEpoch non-negative authoritative epoch owned by the delivery engine
 * @param terminalOrWaitState authoritative terminal or wait state reached when known, or {@code null}
 * @param completedCleanly {@code true} when delivery completed normally rather than expiring mid-run
 */
public record WireCompletionContext(
        RunKey runKey,
        long streamEpoch,
        RunState terminalOrWaitState,
        boolean completedCleanly) {

    /** Validates run identity and non-negative stream epoch. */
    public WireCompletionContext {
        Objects.requireNonNull(runKey, "runKey");
        if (streamEpoch < 0L) {
            throw JaException.invalidArgument("streamEpoch cannot be negative");
        }
    }
}
