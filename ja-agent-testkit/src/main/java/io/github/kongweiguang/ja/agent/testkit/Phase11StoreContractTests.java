/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.testkit;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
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
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Assertions;

/**
 * Companion conformance assertions for Phase 11 enterprise runtime storage ports:
 * {@code findOpenByKind}, durable {@link RunCommand} queues, {@code EXTERNAL_CALL} suspensions,
 * and {@link RunState#PAUSED} claim/recovery/summary semantics.
 *
 * <p>Kept separate from {@link StoreContract} so the base suite stays readable while Memory,
 * JSONL, and JDBC contract subclasses inherit every assertion automatically.
 *
 * @author kongweiguang
 */
final class Phase11StoreContractTests {
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final ModelRef TEST_MODEL = ModelRef.mock("phase11-contract-model");

    private Phase11StoreContractTests() {
    }

    /**
     * Verifies {@code findOpenByKind} paginates deterministically with composite cursors, isolates
     * tenants sharing colliding local IDs, filters strictly by {@link SuspensionKind}, and ignores
     * answered, cancelled, ready, and consumed suspension batches.
     */
    static void verifyFindOpenByKind(AgentStore store) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant future = now.plusSeconds(300L);
        ExecutionFence live = new ExecutionFence("owner-1", 1L, future);

        // Colliding local IDs across distinct tenants for CHILD_WAIT (including null deadline).
        List<RunKey> expectedChildWaits = List.of(
                new RunKey(new SessionKey("p11-t-a", "u-1", "s-cw"), "same-run"),
                new RunKey(new SessionKey("p11-t-a", "u-2", "s-cw"), "same-run"),
                new RunKey(new SessionKey("p11-t-b", "u-1", "s-cw"), "same-run"));
        for (int index = 0; index < expectedChildWaits.size(); index++) {
            RunKey rk = expectedChildWaits.get(index);
            Instant waitUntil = index == 0 ? null : future.plusSeconds(index * 10L);
            ChildWaitRequest req = new ChildWaitRequest(
                    List.of(new RunKey(rk.sessionKey(), "child-" + index)), true, waitUntil);
            SuspensionItem item = pendingItem("same-item", 0, null, req, waitUntil);
            openSuspension(store, rk, "same-batch", List.of(), List.of(item), live, "op-cw-" + index);
        }

        // Open EXTERNAL_CALL batches across two tenants.
        RunKey extRunA = new RunKey(new SessionKey("p11-t-a", "u-1", "s-ext-a"), "r-ext-a");
        ToolIntent extIntentA = preparedIntent(extRunA, "b-ext-a", 0, "tc-ea", "ek-ea", live);
        SuspensionItem extItemA = pendingItem(
                "ext-item-1",
                0,
                extIntentA.intentId(),
                externalRequest("tc-ea", "ext_fetch", "ek-ea", future),
                future);
        openSuspension(store, extRunA, "b-ext-a", List.of(extIntentA), List.of(extItemA), live, "op-ext-a");

        // Partially answered OPEN batch: answered sibling excluded, pending sibling still returned.
        RunKey extPartialRun = new RunKey(new SessionKey("p11-t-b", "u-1", "s-ext-partial"), "r-ext-p");
        ToolIntent extP0 = preparedIntent(extPartialRun, "b-ext-p", 0, "tc-ep0", "ek-ep0", live);
        ToolIntent extP1 = preparedIntent(extPartialRun, "b-ext-p", 1, "tc-ep1", "ek-ep1", live);
        openSuspension(
                store,
                extPartialRun,
                "b-ext-p",
                List.of(extP0, extP1),
                List.of(
                        pendingItem(
                                "ext-item-0",
                                0,
                                extP0.intentId(),
                                externalRequest("tc-ep0", "ext_a", "ek-ep0", null),
                                null),
                        pendingItem(
                                "ext-item-2",
                                1,
                                extP1.intentId(),
                                externalRequest("tc-ep1", "ext_b", "ek-ep1", future),
                                future)),
                live,
                "op-ext-p");
        SuspensionSubmitResult partialSubmit = store.submit(
                extPartialRun,
                "b-ext-p",
                new SuspensionSubmission(
                        "ext-item-0",
                        0L,
                        "op-ext-p-ans",
                        "worker-a",
                        new ExternalCallAnswer(ToolResult.text("done-0"))),
                now);
        Assertions.assertEquals(SuspensionState.OPEN, partialSubmit.batch().state());
        Assertions.assertEquals(ItemState.ANSWERED, partialSubmit.item().state());

        // READY-only EXTERNAL_CALL batch must be excluded.
        RunKey extReadyRun = new RunKey(new SessionKey("p11-t-a", "u-1", "s-ext-ready"), "r-ext-r");
        ToolIntent extReadyIntent = preparedIntent(extReadyRun, "b-ext-r", 0, "tc-er", "ek-er", live);
        openSuspension(
                store,
                extReadyRun,
                "b-ext-r",
                List.of(extReadyIntent),
                List.of(pendingItem(
                        "ext-ready-item",
                        0,
                        extReadyIntent.intentId(),
                        externalRequest("tc-er", "ext_r", "ek-er", future),
                        future)),
                live,
                "op-ext-r");
        SuspensionSubmitResult readyRes = store.submit(
                extReadyRun,
                "b-ext-r",
                new SuspensionSubmission(
                        "ext-ready-item",
                        0L,
                        "op-ext-r-ans",
                        "worker-a",
                        new ExternalCallAnswer(ToolResult.text("ready"))),
                now);
        Assertions.assertEquals(SuspensionState.READY, readyRes.batch().state());

        // CANCELLED CHILD_WAIT batch must be excluded.
        RunKey cancelledCwRun = new RunKey(new SessionKey("p11-t-c", "u-1", "s-cw-cancel"), "r-cw-c");
        openSuspension(
                store,
                cancelledCwRun,
                "b-cw-c",
                List.of(),
                List.of(pendingItem(
                        "cw-cancelled",
                        0,
                        null,
                        new ChildWaitRequest(List.of(new RunKey(cancelledCwRun.sessionKey(), "c-0")), false, future),
                        future)),
                live,
                "op-cw-c");
        Assertions.assertEquals(
                SuspensionState.CANCELLED,
                store.cancelOpen(cancelledCwRun, "ops", "cancel", now).orElseThrow().state());

        // CONSUMED batch (replaced by a follow-up APPROVAL batch) must be excluded.
        RunKey consumedRun = new RunKey(new SessionKey("p11-t-a", "u-1", "s-ext-consumed"), "r-ext-cons");
        ToolIntent consumedIntent = preparedIntent(consumedRun, "b-cons", 0, "tc-cons", "ek-cons", live);
        CommitResult consumedSusp = openSuspension(
                store,
                consumedRun,
                "b-cons",
                List.of(consumedIntent),
                List.of(pendingItem(
                        "ext-consumed-item",
                        0,
                        consumedIntent.intentId(),
                        externalRequest("tc-cons", "ext_c", "ek-cons", future),
                        future)),
                live,
                "op-cons");
        store.submit(
                consumedRun,
                "b-cons",
                new SuspensionSubmission(
                        "ext-consumed-item",
                        0L,
                        "op-cons-ans",
                        "worker-a",
                        new ExternalCallAnswer(ToolResult.text("replaced"))),
                now);
        ExecutionFence resumedConsumed = store.claim(consumedRun, "owner-2", now, future.plusSeconds(60L))
                .orElseThrow();
        SuspensionBatch replacement = new SuspensionBatch(
                "b-cons-next",
                consumedRun,
                0L,
                SuspensionState.OPEN,
                List.of(pendingItem(
                        "approval-next",
                        0,
                        consumedIntent.intentId(),
                        new ApprovalRequest("tc-cons", "ext_c", JsonObject.empty(), "follow-up"),
                        future)),
                now,
                null);
        store.commit(new RunCommit.ReplaceSuspension(
                consumedRun,
                consumedSusp.run().revision(),
                consumedSusp.session().tipEntryId(),
                resumedConsumed,
                "b-cons",
                replacement,
                checkpoint(
                        consumedRun,
                        consumedSusp.run().revision() + 1L,
                        ExecutionPhase.PREPARE_TOOLS,
                        consumedSusp.session().tipEntryId(),
                        "b-cons",
                        consumedSusp.run().profile()),
                List.of()));

        // Unrelated APPROVAL and USER_INPUT batches must not leak into CHILD_WAIT or EXTERNAL_CALL.
        RunKey inputRun = new RunKey(new SessionKey("p11-t-a", "u-1", "s-input"), "r-input");
        openSuspension(
                store,
                inputRun,
                "b-input",
                List.of(),
                List.of(pendingItem("input-1", 0, null, new InputRequest("name", null, JsonObject.empty()), future)),
                live,
                "op-input");

        Assertions.assertTrue(store.findOpenByKind(SuspensionKind.CHILD_WAIT, 0, null).isEmpty());
        Assertions.assertTrue(store.findOpenByKind(SuspensionKind.EXTERNAL_CALL, 0, null).isEmpty());

        List<DueSuspension> childPages = scanOpenByKind(store, SuspensionKind.CHILD_WAIT, 1);
        Assertions.assertEquals(
                expectedChildWaits,
                childPages.stream().map(DueSuspension::runKey).toList());
        Assertions.assertTrue(childPages.stream().allMatch(due -> due.item().kind() == SuspensionKind.CHILD_WAIT));
        Assertions.assertEquals(
                List.of("p11-t-a", "p11-t-a", "p11-t-b"),
                childPages.stream().map(due -> due.runKey().sessionKey().tenantId()).toList());

        List<DueSuspension> externalPages = scanOpenByKind(store, SuspensionKind.EXTERNAL_CALL, 1);
        Assertions.assertEquals(
                List.of("ext-item-1", "ext-item-2"),
                externalPages.stream().map(DueSuspension::itemId).toList());
        Assertions.assertEquals(
                List.of(extRunA, extPartialRun),
                externalPages.stream().map(DueSuspension::runKey).toList());
        Assertions.assertTrue(externalPages.stream().allMatch(due -> due.item().state() == ItemState.PENDING));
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
        SessionKey sessionA = new SessionKey("p11-cmd", "u-1", "s-cmd-a");
        RunKey runA = new RunKey(sessionA, "r-cmd-a");
        CommitResult startedA = startRunningRun(initialStore, runA, fence, "op-cmd-start-a", now);

        SessionKey sessionB = new SessionKey("p11-cmd", "u-1", "s-cmd-b");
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
    }

    /**
     * Verifies {@code EXTERNAL_CALL} answer submission (revision CAS, idempotency, cancelOpen),
     * {@link RunCommit.PauseRun} fence release, {@link RunState#PAUSED} exclusion from
     * {@code findRecoverable} until an unconsumed {@code RESUME} command exists, {@code claim()}
     * transitioning {@code PAUSED -> RUNNING}, and {@code summarizeRunStates()} counting
     * {@code PAUSED} as {@code waitingRuns}.
     */
    static void verifyExternalCallAndPausedLifecycle(
            AgentStore initialStore, UnaryOperator<AgentStore> reopen) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant future = now.plusSeconds(300L);
        ExecutionFence live = new ExecutionFence("owner-1", 1L, future);

        // 1. EXTERNAL_CALL submit with revision CAS & duplicate idempotency.
        RunKey extRun = new RunKey(new SessionKey("p11-life", "u-1", "s-ext"), "r-ext");
        ToolIntent ext0 = preparedIntent(extRun, "b-ext", 0, "tc-0", "ek-0", live);
        ToolIntent ext1 = preparedIntent(extRun, "b-ext", 1, "tc-1", "ek-1", live);
        openSuspension(
                initialStore,
                extRun,
                "b-ext",
                List.of(ext0, ext1),
                List.of(
                        pendingItem(
                                "ext-0", 0, ext0.intentId(), externalRequest("tc-0", "ext_call", "ek-0", future), future),
                        pendingItem(
                                "ext-1", 1, ext1.intentId(), externalRequest("tc-1", "ext_call", "ek-1", future), future)),
                live,
                "op-ext-life");

        SuspensionSubmission wrongKind = new SuspensionSubmission(
                "ext-0", 0L, "op-wrong-kind", "worker-1", new ApprovalAnswer(true, "bad"));
        Assertions.assertThrows(
                JaException.class,
                () -> initialStore.submit(extRun, "b-ext", wrongKind, now));

        SuspensionSubmission answer0 = new SuspensionSubmission(
                "ext-0",
                0L,
                "op-ext-ans-0",
                "worker-1",
                new ExternalCallAnswer(ToolResult.text("external-ok")));
        SuspensionSubmitResult firstAns = initialStore.submit(extRun, "b-ext", answer0, now);
        Assertions.assertEquals(SuspensionState.OPEN, firstAns.batch().state());
        Assertions.assertEquals(ItemState.ANSWERED, firstAns.item().state());
        Assertions.assertFalse(firstAns.becameReady());

        // Duplicate idempotent replay succeeds even after batch revision advanced.
        SuspensionSubmitResult replayAns = initialStore.submit(extRun, "b-ext", answer0, now.plusSeconds(1L));
        Assertions.assertTrue(replayAns.idempotentReplay());

        // Stale revision for a distinct submission must fail.
        Assertions.assertThrows(
                JaException.class,
                () -> initialStore.submit(
                        extRun,
                        "b-ext",
                        new SuspensionSubmission(
                                "ext-1",
                                0L,
                                "op-ext-ans-stale",
                                "worker-1",
                                new ExternalCallAnswer(ToolResult.text("stale"))),
                        now.plusSeconds(1L)));

        // Cancel remaining open EXTERNAL_CALL item while preserving the already-answered item.
        SuspensionBatch cancelled = initialStore.cancelOpen(extRun, "ops", "abort-ext", now.plusSeconds(2L))
                .orElseThrow();
        Assertions.assertEquals(SuspensionState.CANCELLED, cancelled.state());
        Assertions.assertEquals(ItemState.ANSWERED, cancelled.items().get(0).state());
        Assertions.assertEquals(ItemState.CANCELLED, cancelled.items().get(1).state());
        Assertions.assertTrue(initialStore.findOpen(extRun).isEmpty());

        // 2. PauseRun -> PAUSED lifecycle, recovery gate, RESUME claim, and RunStateSummary counting.
        RunKey pauseRun = new RunKey(new SessionKey("p11-life", "u-1", "s-pause"), "r-pause");
        CommitResult running = startRunningRun(initialStore, pauseRun, live, "op-pause-start", now);
        RunCommand pauseCmd = new RunCommand(
                "cmd-pause-1", pauseRun, RunCommandKind.PAUSE, "op-pause-cmd", null, "ops", "hold", now, null);
        initialStore.enqueueCommand(pauseCmd);

        RunStateSummary beforePause = initialStore.summarizeRunStates();
        Assertions.assertEquals(1, beforePause.activeRuns());
        Assertions.assertEquals(1, beforePause.waitingRuns());

        RunCheckpoint pausedCp = checkpoint(
                pauseRun,
                running.run().revision() + 1L,
                ExecutionPhase.CALL_MODEL,
                running.session().tipEntryId(),
                null,
                running.run().profile());
        CommitResult paused = initialStore.commit(new RunCommit.PauseRun(
                pauseRun,
                running.run().revision(),
                running.session().tipEntryId(),
                live,
                List.of("cmd-pause-1"),
                pausedCp,
                List.of()));
        Assertions.assertEquals(RunState.PAUSED, paused.run().state());
        Assertions.assertNull(paused.run().fence());

        AgentStore store = reopen.apply(initialStore);
        Assertions.assertTrue(store.pollPendingCommands(pauseRun, RunCommandKind.PAUSE, 10).isEmpty());
        // PAUSED run must be excluded from findRecoverable and unclaimable without RESUME command.
        Assertions.assertTrue(
                store.findRecoverable(future.plusSeconds(60L), 10, null).stream()
                        .noneMatch(candidate -> candidate.key().equals(pauseRun)));
        Assertions.assertTrue(
                store.claim(pauseRun, "owner-2", now.plusSeconds(5L), future.plusSeconds(60L)).isEmpty());

        // summarizeRunStates counts PAUSED as waitingRuns (alongside SUSPENDED extRun).
        RunStateSummary whilePaused = store.summarizeRunStates();
        Assertions.assertEquals(0, whilePaused.activeRuns());
        Assertions.assertEquals(2, whilePaused.waitingRuns());

        // Enqueue explicit RESUME command -> run becomes recoverable and claim transitions PAUSED -> RUNNING.
        store.enqueueCommand(new RunCommand(
                "cmd-resume-1",
                pauseRun,
                RunCommandKind.RESUME,
                "op-resume-cmd",
                null,
                "ops",
                "resume",
                now.plusSeconds(6L),
                null));
        List<StoredRun> recoverable = store.findRecoverable(now.plusSeconds(7L), 10, null);
        Assertions.assertTrue(recoverable.stream().anyMatch(candidate -> candidate.key().equals(pauseRun)));

        ExecutionFence resumedFence = store.claim(
                        pauseRun, "owner-2", now.plusSeconds(7L), future.plusSeconds(60L))
                .orElseThrow();
        Assertions.assertEquals("owner-2", resumedFence.ownerId());
        Assertions.assertTrue(resumedFence.generation() > live.generation());
        Assertions.assertEquals(RunState.RUNNING, store.findRun(pauseRun).orElseThrow().state());

        store.markCommandsConsumed(pauseRun, resumedFence, List.of("cmd-resume-1"), now.plusSeconds(8L));
        Assertions.assertTrue(store.pollPendingCommands(pauseRun, RunCommandKind.RESUME, 10).isEmpty());

        RunStateSummary afterResume = store.summarizeRunStates();
        Assertions.assertEquals(1, afterResume.activeRuns());
        Assertions.assertEquals(1, afterResume.waitingRuns());
    }

    /** Pages through {@code findOpenByKind} until exhausted using composite cursors. */
    private static List<DueSuspension> scanOpenByKind(
            AgentStore store, SuspensionKind kind, int pageSize) {
        List<DueSuspension> collected = new ArrayList<>();
        DueSuspensionCursor cursor = null;
        while (true) {
            List<DueSuspension> page = store.findOpenByKind(kind, pageSize, cursor);
            if (page.isEmpty()) {
                break;
            }
            Assertions.assertTrue(page.size() <= pageSize);
            collected.addAll(page);
            cursor = DueSuspensionCursor.of(page.getLast());
        }
        return collected;
    }

    /** Starts a run in {@link RunState#RUNNING} / {@link ExecutionPhase#CALL_MODEL}. */
    private static CommitResult startRunningRun(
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
                RunProfile.defaults("phase11-profile", TEST_MODEL), "1.0", "p11-fp", sessionKey);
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
                List.of()));
    }

    /** Opens a suspension batch with optional frozen tool intents inside a fresh session. */
    private static CommitResult openSuspension(
            AgentStore store,
            RunKey runKey,
            String batchId,
            List<ToolIntent> intents,
            List<SuspensionItem> items,
            ExecutionFence fence,
            String opKey) {
        CommitResult running = startRunningRun(store, runKey, fence, opKey, T0);
        SuspensionBatch batch = new SuspensionBatch(
                batchId, runKey, 0L, SuspensionState.OPEN, items, T0, null);
        return store.commit(new RunCommit.PrepareToolBatch(
                runKey,
                running.run().revision(),
                running.session().tipEntryId(),
                fence,
                EntryBatch.of(List.of()),
                intents,
                batch,
                RunState.SUSPENDED,
                ExecutionPhase.PREPARE_TOOLS,
                checkpoint(
                        runKey,
                        running.run().revision() + 1L,
                        ExecutionPhase.PREPARE_TOOLS,
                        running.session().tipEntryId(),
                        batchId,
                        running.run().profile()),
                List.of()));
    }

    /** Creates one frozen {@link ToolIntent} in {@link ToolIntentState#PREPARED}. */
    private static ToolIntent preparedIntent(
            RunKey runKey,
            String batchId,
            int callIndex,
            String toolCallId,
            String executionKey,
            ExecutionFence fence) {
        return new ToolIntent(
                runKey,
                batchId,
                callIndex,
                toolCallId,
                "ext_tool",
                JsonObject.empty(),
                "fp-" + executionKey,
                ReplayPolicy.NEVER,
                executionKey,
                ToolIntentState.PREPARED,
                0,
                fence.generation(),
                null,
                null,
                null,
                T0);
    }

    /** Creates one {@link ExternalCallRequest} fixture. */
    private static ExternalCallRequest externalRequest(
            String toolCallId, String toolName, String executionKey, Instant expiresAt) {
        return new ExternalCallRequest(
                toolCallId, toolName, JsonObject.empty(), "remote", executionKey, expiresAt);
    }

    /** Creates one pending {@link SuspensionItem} fixture. */
    private static SuspensionItem pendingItem(
            String itemId,
            int ordinal,
            String intentId,
            io.github.kongweiguang.ja.agent.suspension.SuspensionRequest request,
            Instant expiresAt) {
        return new SuspensionItem(
                itemId, ordinal, intentId, request, expiresAt, ItemState.PENDING, null, null, null, null);
    }

    /** Creates one minimal valid {@link RunCheckpoint}. */
    private static RunCheckpoint checkpoint(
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
                PendingQueues.empty());
    }
}
