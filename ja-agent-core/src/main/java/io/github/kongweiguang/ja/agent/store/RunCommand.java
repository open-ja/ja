/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Instant;
import java.util.Objects;

/**
 * Durable per-run command persisted in {@link RunExecutionStore} so steering, follow-up, pause,
 * and resume requests survive JVM restarts and cross-node routing without relying on in-memory
 * queues alone.
 *
 * @author kongweiguang
 * @param commandId unique command identifier scoped to the owning run
 * @param runKey tenant-scoped run identity targeted by this command
 * @param kind command category
 * @param operationKey idempotency key unique within {@code runKey}
 * @param payload optional user message payload (used by {@link RunCommandKind#STEER} and
 *     {@link RunCommandKind#FOLLOW_UP})
 * @param actor optional actor identifier submitting the command
 * @param reason optional safe diagnostic reason (used by pause/resume or audit)
 * @param createdAt creation timestamp truncated to millisecond precision by stores
 * @param consumedAt timestamp when a fenced worker marked the command consumed, or {@code null}
 */
public record RunCommand(
        String commandId,
        RunKey runKey,
        RunCommandKind kind,
        String operationKey,
        UserMessage payload,
        String actor,
        String reason,
        Instant createdAt,
        Instant consumedAt) {

    /** Validates required identifiers, kind, and creation timestamp. */
    public RunCommand {
        commandId = requireNonBlank(commandId, "commandId");
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(kind, "kind");
        operationKey = requireNonBlank(operationKey, "operationKey");
        Objects.requireNonNull(createdAt, "createdAt");
    }

    /** Returns whether this command has already been marked consumed by an executing worker. */
    public boolean isConsumed() {
        return consumedAt != null;
    }

    /** Returns a copy of this command stamped with {@code timestamp} as {@link #consumedAt()}. */
    public RunCommand withConsumedAt(Instant timestamp) {
        Objects.requireNonNull(timestamp, "timestamp");
        return new RunCommand(
                commandId, runKey, kind, operationKey, payload, actor, reason, createdAt, timestamp);
    }

    /** Rejects null or blank command identity fields consistently. */
    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw JaException.invalidArgument(name + " cannot be blank");
        }
        return value;
    }
}
