/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store;

import io.github.kongweiguang.ja.agent.run.RunState;
import java.util.Objects;

/**
 * Result returned by {@link RunExecutionStore#enqueueCommand(RunCommand)} reporting whether the
 * command was newly persisted or replayed idempotently along with the run's current state.
 *
 * @author kongweiguang
 * @param command persisted command snapshot (original row when {@code duplicate} is {@code true})
 * @param duplicate {@code true} when {@code (runKey, operationKey)} already existed with an
 *     equivalent command
 * @param currentState authoritative {@link RunState} observed inside the enqueue transaction
 */
public record RunCommandAck(RunCommand command, boolean duplicate, RunState currentState) {
    /** Rejects null command snapshots or lifecycle states. */
    public RunCommandAck {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(currentState, "currentState");
    }
}
