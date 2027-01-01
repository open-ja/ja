/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Manages durable per-run control commands ({@code STEER}, {@code FOLLOW_UP}, {@code PAUSE},
 * {@code RESUME}), idempotency keys, and consumption timestamps for one {@link SessionState}.
 *
 * <p>Extracted from {@link SessionRunState} to keep both collaborators concise and readable. Not
 * thread-safe on its own; callers must hold the owning {@link SessionState} monitor.
 *
 * @author kongweiguang
 */
final class SessionCommandState {
    private final Map<String, List<RunCommand>> commands = new LinkedHashMap<>();
    private final Map<RunCommandOpKey, String> commandOperations = new HashMap<>();

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    RunCommandAck enqueueCommand(SessionSnapshot snapshot, StoredRun run, RunCommand command) {
        Objects.requireNonNull(command, "command");
        RunKey runKey = command.runKey();
        if (run == null || !run.key().equals(runKey)) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Unknown run: " + runKey.runId());
        }
        RunCommandOpKey opKey = new RunCommandOpKey(runKey.runId(), command.operationKey());
        String existingCommandId = commandOperations.get(opKey);
        if (existingCommandId != null) {
            RunCommand existing = findCommand(runKey.runId(), existingCommandId);
            if (existing != null
                    && existing.kind() == command.kind()
                    && Objects.equals(existing.payload(), command.payload())
                    && Objects.equals(existing.actor(), command.actor())
                    && Objects.equals(existing.reason(), command.reason())) {
                return new RunCommandAck(existing, true, run.state());
            }
            throw new SessionConflictException(
                    snapshot.sessionId(),
                    "Command operation key '" + command.operationKey()
                            + "' was already bound with a different command payload");
        }
        if (command.kind() == RunCommandKind.STEER || command.kind() == RunCommandKind.FOLLOW_UP) {
            if (run.state().isTerminal()
                    || run.isCancelRequested()
                    || run.state() == RunState.SUSPENDED
                    || run.state() == RunState.OUTCOME_UNKNOWN) {
                throw new SessionConflictException(
                        snapshot.sessionId(),
                        "Run '" + runKey.runId() + "' is no longer accepting steering or follow-up messages");
            }
        }
        RunCommand stored = new RunCommand(
                command.commandId(),
                command.runKey(),
                command.kind(),
                command.operationKey(),
                command.payload(),
                command.actor(),
                command.reason(),
                command.createdAt().truncatedTo(ChronoUnit.MILLIS),
                null);
        List<RunCommand> runCommands =
                commands.computeIfAbsent(runKey.runId(), ignored -> new ArrayList<>());
        runCommands.add(stored);
        commandOperations.put(opKey, stored.commandId());
        return new RunCommandAck(stored, false, run.state());
    }

    /** Returns unconsumed commands ordered by creation timestamp then command identifier. */
    List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<RunCommand> runCommands = commands.get(runKey.runId());
        if (runCommands == null || runCommands.isEmpty()) {
            return List.of();
        }
        return runCommands.stream()
                .filter(command -> !command.isConsumed())
                .filter(command -> kind == null || command.kind() == kind)
                .sorted(Comparator.comparing(RunCommand::createdAt)
                        .thenComparing(RunCommand::commandId))
                .limit(limit)
                .toList();
    }

    /** Returns whether {@code runId} currently has at least one unconsumed command of {@code kind}. */
    boolean hasPendingCommand(String runId, RunCommandKind kind) {
        List<RunCommand> runCommands = commands.get(runId);
        if (runCommands == null || runCommands.isEmpty()) {
            return false;
        }
        for (RunCommand command : runCommands) {
            if (!command.isConsumed() && command.kind() == kind) {
                return true;
            }
        }
        return false;
    }

    /** Returns whether {@code runId} has any unconsumed {@code STEER} or {@code FOLLOW_UP} command. */
    boolean hasPendingSteerOrFollowUp(String runId) {
        return hasPendingCommand(runId, RunCommandKind.STEER)
                || hasPendingCommand(runId, RunCommandKind.FOLLOW_UP);
    }

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    List<RunCommand> markCommandsConsumed(
            SessionSnapshot snapshot,
            StoredRun run,
            RunKey runKey,
            ExecutionFence fence,
            List<String> commandIds,
            Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(commandIds, "commandIds");
        Objects.requireNonNull(now, "now");
        if (commandIds.isEmpty()) {
            return List.of();
        }
        if (run == null || !run.key().equals(runKey)) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Unknown run: " + runKey.runId());
        }
        RunTransitionRules.verifyActiveFence(snapshot, run, fence, now);
        return markConsumedUnchecked(runKey.runId(), commandIds, now);
    }

    /** Marks matching unconsumed commands consumed when the caller has already verified ownership. */
    List<RunCommand> markConsumedUnchecked(String runId, List<String> commandIds, Instant now) {
        if (commandIds == null || commandIds.isEmpty()) {
            return List.of();
        }
        List<RunCommand> runCommands = commands.get(runId);
        if (runCommands == null || runCommands.isEmpty()) {
            return List.of();
        }
        Instant consumedAt = now.truncatedTo(ChronoUnit.MILLIS);
        Set<String> targetIds = Set.copyOf(commandIds);
        List<RunCommand> updated = new ArrayList<>();
        for (int index = 0; index < runCommands.size(); index++) {
            RunCommand current = runCommands.get(index);
            if (!current.isConsumed() && targetIds.contains(current.commandId())) {
                RunCommand stamped = current.withConsumedAt(consumedAt);
                runCommands.set(index, stamped);
                updated.add(stamped);
            }
        }
        return List.copyOf(updated);
    }

    /** Replays one {@code run-command} record from JSONL. */
    void replayRunCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        List<RunCommand> runCommands =
                commands.computeIfAbsent(command.runKey().runId(), ignored -> new ArrayList<>());
        RunCommandOpKey opKey = new RunCommandOpKey(
                command.runKey().runId(), command.operationKey());
        commandOperations.put(opKey, command.commandId());
        for (int index = 0; index < runCommands.size(); index++) {
            if (runCommands.get(index).commandId().equals(command.commandId())) {
                runCommands.set(index, command);
                return;
            }
        }
        runCommands.add(command);
    }

    /** Returns all tracked commands across all runs in insertion order for WAL compaction. */
    List<RunCommand> allCommands() {
        if (commands.isEmpty()) {
            return List.of();
        }
        List<RunCommand> result = new ArrayList<>();
        for (List<RunCommand> runCommands : commands.values()) {
            result.addAll(runCommands);
        }
        return List.copyOf(result);
    }

    /** Replaces command state atomically from a compacted {@code state-checkpoint} WAL line. */
    void replayStateCheckpoint(List<RunCommand> restoredCommands) {
        commands.clear();
        commandOperations.clear();
        for (RunCommand command : restoredCommands) {
            replayRunCommand(command);
        }
    }

    /** Replays one {@code run-command-consumed} record from JSONL. */
    void replayCommandsConsumed(String runId, List<String> commandIds, Instant consumedAt) {
        List<RunCommand> runCommands = commands.get(runId);
        if (runCommands == null || runCommands.isEmpty() || commandIds.isEmpty()) {
            return;
        }
        Set<String> targetIds = Set.copyOf(commandIds);
        for (int index = 0; index < runCommands.size(); index++) {
            RunCommand current = runCommands.get(index);
            if (!current.isConsumed() && targetIds.contains(current.commandId())) {
                runCommands.set(index, current.withConsumedAt(consumedAt));
            }
        }
    }

    private RunCommand findCommand(String runId, String commandId) {
        List<RunCommand> runCommands = commands.get(runId);
        if (runCommands == null) {
            return null;
        }
        for (RunCommand candidate : runCommands) {
            if (candidate.commandId().equals(commandId)) {
                return candidate;
            }
        }
        return null;
    }

    /** Composite key scoping command idempotency per run inside one session. */
    private record RunCommandOpKey(String runId, String operationKey) {
    }
}
