/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.testkit;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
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
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Assertions;

/**
 * Conformance assertions for {@code findOpenByKind}, {@code EXTERNAL_CALL} suspensions, and
 * {@link RunState#PAUSED} claim/recovery/summary semantics.
 *
 * <p>Kept separate from {@link StoreContract} so the base suite stays readable while memory,
 * local JSONL, and JDBC contract subclasses inherit every assertion automatically.
 *
 * @author kongweiguang
 */
final class ExternalSuspensionStoreContract {
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private ExternalSuspensionStoreContract() {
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
                new RunKey(new SessionKey("ext-t-a", "u-1", "s-cw"), "same-run"),
                new RunKey(new SessionKey("ext-t-a", "u-2", "s-cw"), "same-run"),
                new RunKey(new SessionKey("ext-t-b", "u-1", "s-cw"), "same-run"));
        for (int index = 0; index < expectedChildWaits.size(); index++) {
            RunKey rk = expectedChildWaits.get(index);
            Instant waitUntil = index == 0 ? null : future.plusSeconds(index * 10L);
            ChildWaitRequest req = new ChildWaitRequest(
                    List.of(new RunKey(rk.sessionKey(), "child-" + index)), true, waitUntil);
            SuspensionItem item = pendingItem("same-item", 0, null, req, waitUntil);
            openSuspension(store, rk, "same-batch", List.of(), List.of(item), live, "op-cw-" + index);
        }

        // Open EXTERNAL_CALL batches across two tenants.
        RunKey extRunA = new RunKey(new SessionKey("ext-t-a", "u-1", "s-ext-a"), "r-ext-a");
        ToolIntent extIntentA = preparedIntent(extRunA, "b-ext-a", 0, "tc-ea", "ek-ea", live);
        SuspensionItem extItemA = pendingItem(
                "ext-item-1",
                0,
                extIntentA.intentId(),
                externalRequest("tc-ea", "ext_fetch", "ek-ea", future),
                future);
        openSuspension(store, extRunA, "b-ext-a", List.of(extIntentA), List.of(extItemA), live, "op-ext-a");

        // Partially answered OPEN batch: answered sibling excluded, pending sibling still returned.
        RunKey extPartialRun = new RunKey(new SessionKey("ext-t-b", "u-1", "s-ext-partial"), "r-ext-p");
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
        RunKey extReadyRun = new RunKey(new SessionKey("ext-t-a", "u-1", "s-ext-ready"), "r-ext-r");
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
        RunKey cancelledCwRun = new RunKey(new SessionKey("ext-t-c", "u-1", "s-cw-cancel"), "r-cw-c");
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
        RunKey consumedRun = new RunKey(new SessionKey("ext-t-a", "u-1", "s-ext-consumed"), "r-ext-cons");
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
                RunCommandStoreContract.checkpoint(
                        consumedRun,
                        consumedSusp.run().revision() + 1L,
                        ExecutionPhase.PREPARE_TOOLS,
                        consumedSusp.session().tipEntryId(),
                        "b-cons",
                        consumedSusp.run().profile()),
                List.of()));

        // Unrelated APPROVAL and USER_INPUT batches must not leak into CHILD_WAIT or EXTERNAL_CALL.
        RunKey inputRun = new RunKey(new SessionKey("ext-t-a", "u-1", "s-input"), "r-input");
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
                List.of("ext-t-a", "ext-t-a", "ext-t-b"),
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
        RunKey extRun = new RunKey(new SessionKey("ext-life", "u-1", "s-ext"), "r-ext");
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
        RunKey pauseRun = new RunKey(new SessionKey("ext-life", "u-1", "s-pause"), "r-pause");
        CommitResult running = RunCommandStoreContract.startRunningRun(
                initialStore, pauseRun, live, "op-pause-start", now);
        RunCommand pauseCmd = new RunCommand(
                "cmd-pause-1", pauseRun, RunCommandKind.PAUSE, "op-pause-cmd", null, "ops", "hold", now, null);
        initialStore.enqueueCommand(pauseCmd);

        RunStateSummary beforePause = initialStore.summarizeRunStates();
        Assertions.assertEquals(1, beforePause.activeRuns());
        Assertions.assertEquals(1, beforePause.waitingRuns());

        var pausedCp = RunCommandStoreContract.checkpoint(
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

    /** Opens a suspension batch with optional frozen tool intents inside a fresh session. */
    private static CommitResult openSuspension(
            AgentStore store,
            RunKey runKey,
            String batchId,
            List<ToolIntent> intents,
            List<SuspensionItem> items,
            ExecutionFence fence,
            String opKey) {
        CommitResult running = RunCommandStoreContract.startRunningRun(store, runKey, fence, opKey, T0);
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
                RunCommandStoreContract.checkpoint(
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
                T0, ToolOrigin.local(), null);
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
            SuspensionRequest request,
            Instant expiresAt) {
        return new SuspensionItem(
                itemId, ordinal, intentId, request, expiresAt, ItemState.PENDING, null, null, null, null);
    }
}
