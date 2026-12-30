/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.testkit;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Assertions;

/**
 * Conformance assertions for durable {@link RunCommand} queues (FIFO ordering, idempotency,
 * conflict rejection, fenced consumption, and persistence across store reopen).
 *
 * <p>Kept separate from {@link StoreContract} so the base suite stays readable while memory,
 * local JSONL, and JDBC contract subclasses inherit every assertion automatically.
 *
 * @author kongweiguang
 */
final class RunCommandStoreContract {
    private static final ModelRef TEST_MODEL = ModelRef.mock("run-command-contract-model");

    private RunCommandStoreContract() {
    }

    /**
     * Verifies durable {@link RunCommand} FIFO ordering per kind, idempotent duplicate
     * {@code operationKey}, conflict detection, fenced consumption rejecting stale fences and wrong
     * runs, and survival across store reopen.
     */
    static void verifyRunCommandPersistence(
            AgentStore initialStore, UnaryOperator<AgentStore> reopen) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        ExecutionFence fence = new ExecutionFence("owner-1", 1L, now.plusSeconds(300L));
        SessionKey sessionA = new SessionKey("cmd-t", "u-1", "s-cmd-a");
        RunKey runA = new RunKey(sessionA, "r-cmd-a");
        CommitResult startedA = startRunningRun(initialStore, runA, fence, "op-cmd-start-a", now);

        SessionKey sessionB = new SessionKey("cmd-t", "u-1", "s-cmd-b");
        RunKey runB = new RunKey(sessionB, "r-cmd-b");
        startRunningRun(initialStore, runB, fence, "op-cmd-start-b", now);

        UserMessage steer1Payload = new UserMessage(List.of(TextContent.of("steer-1")), now);
        UserMessage steer2Payload = new UserMessage(List.of(TextContent.of("steer-2")), now);
        UserMessage followPayload = new UserMessage(List.of(TextContent.of("follow-1")), now);

        RunCommand steer1 = new RunCommand(
                "cmd-s1", runA, RunCommandKind.STEER, "op-s1", steer1Payload, "alice", null, now, null);
        RunCommand steer2 = new RunCommand(
                "cmd-s2", runA, RunCommandKind.STEER, "op-s2", steer2Payload, "alice", null, now.plusMillis(10L), null);
        RunCommand follow1 = new RunCommand(
                "cmd-f1", runA, RunCommandKind.FOLLOW_UP, "op-f1", followPayload, "alice", null, now.plusMillis(5L), null);
        RunCommand pause1 = new RunCommand(
                "cmd-p1", runA, RunCommandKind.PAUSE, "op-p1", null, "ops", "maintenance", now.plusMillis(20L), null);
        RunCommand resume1 = new RunCommand(
                "cmd-r1", runA, RunCommandKind.RESUME, "op-r1", null, "ops", "continue", now.plusMillis(30L), null);

        RunCommandAck ack1 = initialStore.enqueueCommand(steer1);
        Assertions.assertFalse(ack1.duplicate());
        Assertions.assertEquals(RunState.RUNNING, ack1.currentState());
        Assertions.assertEquals(startedA.run().state(), ack1.currentState());

        // Idempotent duplicate operationKey returns duplicate=true with original command ID.
        RunCommand duplicateSteer1 = new RunCommand(
                "cmd-s1-dup", runA, RunCommandKind.STEER, "op-s1", steer1Payload, "alice", null, now.plusSeconds(5L), null);
        RunCommandAck dupAck = initialStore.enqueueCommand(duplicateSteer1);
        Assertions.assertTrue(dupAck.duplicate());
        Assertions.assertEquals("cmd-s1", dupAck.command().commandId());

        // Conflicting payload under the same operationKey must be rejected.
        RunCommand conflictingSteer1 = new RunCommand(
                "cmd-s1-bad", runA, RunCommandKind.STEER, "op-s1", steer2Payload, "alice", null, now, null);
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> initialStore.enqueueCommand(conflictingSteer1));

        initialStore.enqueueCommand(steer2);
        initialStore.enqueueCommand(follow1);
        initialStore.enqueueCommand(pause1);
        initialStore.enqueueCommand(resume1);

        // Reopen store (true disk reload on JSONL) before verifying FIFO ordering and consumption.
        AgentStore store = reopen.apply(initialStore);
        Assertions.assertEquals(
                List.of("cmd-s1", "cmd-s2"),
                store.pollPendingCommands(runA, RunCommandKind.STEER, 10).stream()
                        .map(RunCommand::commandId)
                        .toList());
        Assertions.assertEquals(
                List.of("cmd-f1"),
                store.pollPendingCommands(runA, RunCommandKind.FOLLOW_UP, 10).stream()
                        .map(RunCommand::commandId)
                        .toList());
        Assertions.assertEquals(
                List.of("cmd-p1"),
                store.pollPendingCommands(runA, RunCommandKind.PAUSE, 10).stream()
                        .map(RunCommand::commandId)
                        .toList());
        Assertions.assertEquals(
                List.of("cmd-r1"),
                store.pollPendingCommands(runA, RunCommandKind.RESUME, 10).stream()
                        .map(RunCommand::commandId)
                        .toList());
        Assertions.assertEquals(
                List.of("cmd-s1", "cmd-f1", "cmd-s2", "cmd-p1", "cmd-r1"),
                store.pollPendingCommands(runA, null, 10).stream()
                        .map(RunCommand::commandId)
                        .toList());
        Assertions.assertEquals(1, store.pollPendingCommands(runA, RunCommandKind.STEER, 1).size());
        Assertions.assertTrue(store.pollPendingCommands(runA, null, 0).isEmpty());
        Assertions.assertTrue(store.pollPendingCommands(runB, null, 10).isEmpty());

        // Stale fence, wrong owner, and wrong run must all be rejected without consuming commands.
        ExecutionFence staleGen = new ExecutionFence("owner-1", 0L, now.plusSeconds(300L));
        ExecutionFence wrongOwner = new ExecutionFence("owner-2", 1L, now.plusSeconds(300L));
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> store.markCommandsConsumed(runA, staleGen, List.of("cmd-s1"), now));
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> store.markCommandsConsumed(runA, wrongOwner, List.of("cmd-s1"), now));
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> store.markCommandsConsumed(
                        new RunKey(sessionA, "unknown-run"), fence, List.of("cmd-s1"), now));
        Assertions.assertEquals(2, store.pollPendingCommands(runA, RunCommandKind.STEER, 10).size());

        // Consuming under active fence removes cmd-s1 cleanly and persists across reopen.
        store.markCommandsConsumed(runA, fence, List.of("cmd-s1"), now.plusSeconds(1L));
        AgentStore reopenedAfterConsume = reopen.apply(store);
        Assertions.assertEquals(
                List.of("cmd-s2"),
                reopenedAfterConsume.pollPendingCommands(runA, RunCommandKind.STEER, 10).stream()
                        .map(RunCommand::commandId)
                        .toList());
        // Idempotent replay of an already-consumed operationKey still reports duplicate=true.
        RunCommandAck afterConsumeDup = reopenedAfterConsume.enqueueCommand(duplicateSteer1);
        Assertions.assertTrue(afterConsumeDup.duplicate());
        Assertions.assertTrue(afterConsumeDup.command().isConsumed());

        // FinishRun(COMPLETED) must fail with conflict while pending STEER/FOLLOW_UP commands exist.
        StoredRun runABeforeFinish = reopenedAfterConsume.findRun(runA).orElseThrow();
        StoredRun completedA = new StoredRun(
                runA,
                RunState.COMPLETED,
                ExecutionPhase.FINALIZE_RUN,
                runABeforeFinish.revision(),
                null,
                runABeforeFinish.firstEntryId(),
                runABeforeFinish.finalEntryId(),
                runABeforeFinish.profile(),
                runABeforeFinish.accounting(),
                null,
                null,
                null,
                null,
                0,
                null,
                null,
                null,
                runABeforeFinish.createdAt(),
                now.plusSeconds(2L),
                now.plusSeconds(2L));
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> reopenedAfterConsume.commit(new RunCommit.FinishRun(
                        runA,
                        runABeforeFinish.revision(),
                        runABeforeFinish.firstEntryId(),
                        fence,
                        EntryBatch.of(List.of()),
                        completedA,
                        null,
                        null,
                        null,
                        List.of())));

        // Once pending STEER/FOLLOW_UP commands are consumed, FinishRun(COMPLETED) succeeds.
        reopenedAfterConsume.markCommandsConsumed(
                runA, fence, List.of("cmd-s2", "cmd-f1"), now.plusSeconds(2L));
        reopenedAfterConsume.commit(new RunCommit.FinishRun(
                runA,
                runABeforeFinish.revision(),
                runABeforeFinish.firstEntryId(),
                fence,
                EntryBatch.of(List.of()),
                completedA,
                null,
                null,
                null,
                List.of()));

        // STEER/FOLLOW_UP against a terminal run must reject without inserting orphan rows.
        RunCommand postTerminalSteer = new RunCommand(
                "cmd-s-terminal",
                runA,
                RunCommandKind.STEER,
                "op-s-terminal",
                steer1Payload,
                "alice",
                null,
                now.plusSeconds(3L),
                null);
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> reopenedAfterConsume.enqueueCommand(postTerminalSteer));
        Assertions.assertTrue(
                reopenedAfterConsume.pollPendingCommands(runA, RunCommandKind.STEER, 10).isEmpty());

        // STEER/FOLLOW_UP against a cancel-requested run must reject without inserting orphan rows.
        reopenedAfterConsume.requestCancel(
                new io.github.kongweiguang.ja.agent.store.CancelRequest(
                        runB, "op-cancel-b", "alice", "stop"));
        RunCommand postCancelFollowUp = new RunCommand(
                "cmd-f-cancelled",
                runB,
                RunCommandKind.FOLLOW_UP,
                "op-f-cancelled",
                followPayload,
                "alice",
                null,
                now.plusSeconds(3L),
                null);
        Assertions.assertThrows(
                SessionConflictException.class,
                () -> reopenedAfterConsume.enqueueCommand(postCancelFollowUp));
        Assertions.assertTrue(
                reopenedAfterConsume.pollPendingCommands(runB, RunCommandKind.FOLLOW_UP, 10).isEmpty());
    }

    /** Starts a run in {@link RunState#RUNNING} / {@link ExecutionPhase#CALL_MODEL}. */
    static CommitResult startRunningRun(
            AgentStore store, RunKey runKey, ExecutionFence fence, String opKey, Instant now) {
        SessionKey sessionKey = runKey.sessionKey();
        store.create(sessionKey, sessionKey.sessionId(), Map.of());
        SessionEntry entry = SessionEntry.message(
                "e-1",
                sessionKey.sessionId(),
                null,
                1L,
                new UserMessage(List.of(TextContent.of("start")), now),
                now);
        RunProfileSnapshot profile = RunProfileSnapshot.fromProfile(
                RunProfile.defaults("contract-profile", TEST_MODEL), "1.0", "contract-fp", sessionKey);
        StoredRun run = new StoredRun(
                runKey,
                RunState.ACCEPTED,
                ExecutionPhase.PREPARE_TURN,
                0L,
                fence,
                entry.id(),
                null,
                profile,
                RunAccounting.ZERO,
                null,
                null,
                null,
                null,
                0,
                null,
                null,
                null,
                now,
                now,
                null);
        CommitResult started = store.start(new StartRunCommand(
                sessionKey,
                0L,
                null,
                EntryBatch.single(entry),
                run,
                checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, entry.id(), null, profile),
                opKey,
                "fp-" + opKey,
                fence,
                List.of()));
        return store.commit(new RunCommit.AdvancePhase(
                runKey,
                started.run().revision(),
                entry.id(),
                fence,
                ExecutionPhase.CALL_MODEL,
                RunState.RUNNING,
                checkpoint(runKey, 1L, ExecutionPhase.CALL_MODEL, entry.id(), null, profile),
                List.of(), List.of()));
    }

    /** Creates one minimal valid {@link RunCheckpoint}. */
    static RunCheckpoint checkpoint(
            RunKey runKey,
            long revision,
            ExecutionPhase phase,
            String tipEntryId,
            String batchId,
            RunProfileSnapshot profile) {
        return new RunCheckpoint(
                runKey,
                revision,
                phase,
                0,
                tipEntryId,
                null,
                batchId,
                profile,
                TurnSnapshot.initial(0),
                RunAccounting.ZERO,
                OutputProgress.none(),
                PendingQueues.empty(),
                List.of());
    }
}
