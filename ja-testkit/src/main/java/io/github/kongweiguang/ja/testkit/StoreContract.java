/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.testkit;

import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.LeaseStatus;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RetentionBatchResult;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.SYSTEM_EXPIRY_ACTOR;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.T0;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.TEST_MODEL;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.advance;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.approvalItem;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.buildStartCommand;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.checkpoint;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.commitIntentResult;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.copyIntent;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.createAndStart;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.draft;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.finishRun;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.liveFence;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.openBatch;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.pendingItem;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.prepareBatch;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.prepareChildAdmission;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.preparedIntent;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.profileSnapshot;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.recordRunning;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.resolution;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.scanPages;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.startRun;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.startRunning;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.storedRun;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.toolResultEntry;
import static io.github.kongweiguang.ja.testkit.StoreContractFixtures.userEntry;

/**
 * Reusable JUnit 5 conformance test suite verifying that any {@link AgentStore} adapter satisfies
 * all five Ja 1.0 storage port contracts ({@code SessionStore}, {@code RunExecutionStore},
 * {@code SuspensionStore}, {@code RunEventJournal}, and {@code SessionMaintenanceStore}).
 *
 * <p>Adapters extend this class, implement {@link #createStore()}, and optionally override
 * {@link #closeStore(AgentStore)} to release external resources such as JDBC pools or temp dirs.
 *
 * @author kongweiguang
 */
public abstract class StoreContract {
    private AgentStore store;

    /** Supplies a fresh isolated {@link AgentStore} instance for each contract test method. */
    protected abstract AgentStore createStore();

    /** Optional cleanup hook invoked after each contract test method completes. */
    protected void closeStore(AgentStore target) {
        // Default no-op for in-memory adapters.
    }

    /**
     * Optional reopen hook allowing durable adapters (such as JSONL or JDBC) to verify persisted
     * state survives a fresh store instance without relying on in-process caches.
     */
    protected AgentStore reopenStore(AgentStore current) {
        return current;
    }

    @BeforeEach
    void setUpContractStore() {
        store = createStore();
        Assertions.assertNotNull(store, "createStore() must return a non-null AgentStore");
    }

    @AfterEach
    void tearDownContractStore() {
        if (store != null) {
            closeStore(store);
            store = null;
        }
    }

    /** Returns the store under test for subclasses adding adapter-specific checks. */
    protected final AgentStore store() {
        return store;
    }

    /** Verifies session creation, lookup, duplicate rejection, and CAS metadata updates. */
    @Test
    void sessionCreateFindUpdateMetadataAndDuplicateRejection() {
        SessionKey key = new SessionKey("tenant-a", "user-1", "s-meta");
        Assertions.assertTrue(store.find(key).isEmpty());

        SessionSnapshot created = store.create(key, "Initial", Map.of("env", "test"));
        Assertions.assertEquals(key, created.key());
        Assertions.assertEquals(0L, created.version());
        Assertions.assertEquals("Initial", created.title());
        Assertions.assertEquals("test", created.metadata().get("env"));
        Assertions.assertTrue(store.find(key).isPresent());
        Assertions.assertThrows(SessionConflictException.class, () -> store.create(key, "Dup", Map.of()));

        SessionSnapshot updated = store.updateMetadata(key, created.version(), "Renamed", Map.of("env", "staging"));
        Assertions.assertEquals(created.version() + 1L, updated.version());
        Assertions.assertEquals("Renamed", updated.title());
        Assertions.assertEquals("staging", updated.metadata().get("env"));
        Assertions.assertThrows(SessionConflictException.class,
                () -> store.updateMetadata(key, created.version(), "Stale", Map.of()));
    }

    /** Verifies branching moves only tip and {@code readActive} slices at compaction boundaries. */
    @Test
    void sessionBranchMovesTipAndReadActiveRespectsCompactionBoundary() {
        SessionKey key = SessionKey.of("s-branch");
        RunKey runKey = RunKey.of(key, "run-branch");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult started = createAndStart(store, key, "Branching", runKey, "e-1", "first", fence, "op-branch");

        SessionEntry e2 = userEntry("e-2", key, "e-1", 2L, "second");
        CommitResult afterE2 = store.commit(new RunCommit.CommitModelResponse(
                runKey, started.run().revision(), "e-1", fence, EntryBatch.single(e2),
                RunState.RUNNING, ExecutionPhase.CALL_MODEL,
                checkpoint(runKey, 1L, ExecutionPhase.CALL_MODEL, "e-2", started.run().profile()),
                RunAccounting.ZERO, List.of(draft("message.end", "e-2"))));

        CompactionPayload payload = new CompactionPayload("e-2", "summary-1", 120L, 40L, null);
        SessionEntry compaction = SessionEntry.compaction("e-cmp", key.sessionId(), "e-2", 3L, payload, T0.plusSeconds(2L));
        CommitResult afterCmp = store.commit(new RunCommit.CommitCompaction(
                runKey, afterE2.run().revision(), "e-2", fence, EntryBatch.single(compaction),
                checkpoint(runKey, 2L, ExecutionPhase.CALL_MODEL, "e-cmp", started.run().profile()),
                RunAccounting.ZERO, List.of(draft("context.compaction_ended", "e-cmp"))));

        SessionEntry e3 = userEntry("e-3", key, "e-cmp", 4L, "after-compact");
        finishRun(store, afterCmp, fence, EntryBatch.single(e3), "e-3", RunState.COMPLETED);

        SessionReadView active = store.readActive(key);
        Assertions.assertNotNull(active.boundary());
        Assertions.assertEquals("summary-1", active.boundary().summary());
        Assertions.assertEquals(List.of("e-2", "e-3"), active.activeEntries().stream().map(SessionEntry::id).toList());
        Assertions.assertEquals(4, store.readTree(key).allEntries().size());

        SessionSnapshot branched = store.branch(key, active.session().version(), "e-1");
        Assertions.assertEquals("e-1", branched.tipEntryId());
        SessionReadView afterBranch = store.readActive(key);
        Assertions.assertNull(afterBranch.boundary());
        Assertions.assertEquals(List.of("e-1"), afterBranch.activeEntries().stream().map(SessionEntry::id).toList());
        Assertions.assertEquals(4, store.readTree(key).allEntries().size());
    }

    /** Verifies run start idempotency replays matching payloads and rejects conflicting reuse. */
    @Test
    void runStartIdempotentReplayAndConflictingOperationKey() {
        SessionKey key = SessionKey.of("s-idem");
        store.create(key, "Idempotency", Map.of());
        RunKey runKey = RunKey.of(key, "run-idem");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        StartRunCommand command = buildStartCommand(
                key, 0L, null, userEntry("e-1", key, null, 1L, "hello"), runKey, fence, "op-same", "fp-alpha");

        CommitResult first = store.start(command);
        Assertions.assertFalse(first.idempotentReplay());
        Assertions.assertEquals(runKey, first.run().key());
        Assertions.assertEquals(1L, first.journalHighWatermark());

        CommitResult replay = store.start(command);
        Assertions.assertTrue(replay.idempotentReplay());
        Assertions.assertEquals(runKey, replay.run().key());

        StartRunCommand conflicting = buildStartCommand(
                key, first.session().version(), first.session().tipEntryId(),
                userEntry("e-2", key, "e-1", 2L, "different"),
                RunKey.of(key, "run-idem-2"), fence, "op-same", "fp-beta");
        Assertions.assertThrows(SessionConflictException.class, () -> store.start(conflicting));
    }

    /** Verifies lease claim, generation fencing, renew checks, and stale revision/tip rejection. */
    @Test
    void runClaimRenewFencingAndStaleOwnerRejection() {
        SessionKey key = SessionKey.of("s-fence");
        RunKey runKey = RunKey.of(key, "run-fence");
        ExecutionFence initialFence = liveFence("owner-1", 1L, 30L);
        CommitResult started = createAndStart(store, key, "Fencing", runKey, "e-1", "hi", initialFence, "op-1");

        Instant now = Instant.now();
        Assertions.assertTrue(store.claim(runKey, "owner-2", now.minusSeconds(5L), now.plusSeconds(60L)).isEmpty());

        RenewResult renewed = store.renew(runKey, initialFence, now.plusSeconds(120L));
        Assertions.assertTrue(renewed.isOwned());
        Assertions.assertEquals(LeaseStatus.RENEWED, renewed.status());
        Assertions.assertEquals(LeaseStatus.FENCE_LOST,
                store.renew(runKey, new ExecutionFence("owner-2", 1L, now.plusSeconds(20L)), now.plusSeconds(180L)).status());
        Assertions.assertEquals(LeaseStatus.FENCE_LOST,
                store.renew(runKey, new ExecutionFence("owner-1", 0L, now.plusSeconds(20L)), now.plusSeconds(180L)).status());

        ExecutionFence claimed = store.claim(runKey, "owner-2", now.plusSeconds(125L), now.plusSeconds(240L)).orElseThrow();
        Assertions.assertEquals("owner-2", claimed.ownerId());
        Assertions.assertTrue(claimed.generation() > initialFence.generation());

        RunCheckpoint cp = checkpoint(runKey, 1L, ExecutionPhase.CALL_MODEL, "e-1", started.run().profile());
        Assertions.assertThrows(SessionConflictException.class, () -> store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), "e-1", initialFence, ExecutionPhase.CALL_MODEL, RunState.RUNNING, cp, List.of(), List.of())));
        Assertions.assertThrows(SessionConflictException.class, () -> store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision() + 5L, "e-1", claimed, ExecutionPhase.CALL_MODEL, RunState.RUNNING, cp, List.of(), List.of())));
        Assertions.assertThrows(SessionConflictException.class, () -> store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), null, claimed, ExecutionPhase.CALL_MODEL, RunState.RUNNING, cp, List.of(), List.of())));

        CommitResult advanced = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), "e-1", claimed,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cp, List.of(draft("turn.started", "e-1")), List.of()));
        Assertions.assertEquals(RunState.RUNNING, advanced.run().state());
        Assertions.assertEquals(ExecutionPhase.CALL_MODEL, advanced.run().phase());
    }

    /** Verifies finishing a run clears its checkpoint and releases the session write slot. */
    @Test
    void runFinishClearsCheckpointAndReleasesSessionSlot() {
        SessionKey key = SessionKey.of("s-finish");
        RunKey runKey = RunKey.of(key, "run-finish");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult started = createAndStart(store, key, "Finish", runKey, "e-1", "go", fence, "op-finish");
        Assertions.assertEquals(runKey.runId(), started.session().activeRunId());
        Assertions.assertTrue(store.findCheckpoint(runKey).isPresent());

        CommitResult running = advance(store, started, fence, ExecutionPhase.FINALIZE_RUN, RunState.RUNNING);
        CommitResult finished = finishRun(store, running, fence, EntryBatch.of(List.of()), "e-1", RunState.COMPLETED);
        Assertions.assertEquals(RunState.COMPLETED, finished.run().state());
        Assertions.assertNull(finished.session().activeRunId());
        Assertions.assertTrue(store.findCheckpoint(runKey).isEmpty());
        Assertions.assertEquals(1, store.listRuns(key).size());
    }

    /** Verifies tool-intent freezing, unknown-outcome blocking, and idempotent manual resolution. */
    @Test
    void toolIntentLifecycleAndUnknownOutcomeResolution() {
        SessionKey key = SessionKey.of("s-intent");
        RunKey runKey = RunKey.of(key, "run-intent");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult callModel = startRunning(store, key, "Intents", runKey, "e-1", "refund", fence, "op-i1");
        CommitResult running = advance(store, callModel, fence, ExecutionPhase.PREPARE_TOOLS, RunState.RUNNING);

        String batchId = "batch-1";
        ToolIntent prepared = preparedIntent(
                runKey, batchId, 0, "call-1", "refund_order",
                JsonMaps.builder().put("orderId", "O-1").build(), "fp-tool-1",
                ReplayPolicy.NEVER, "exec-key-1", fence.generation(), ToolOrigin.local());
        SuspensionBatch batch = openBatch(batchId, runKey,
                List.of(approvalItem("item-1", 0, prepared.intentId(), "call-1", T0.plusSeconds(60L))));
        CommitResult suspended = prepareBatch(store, running, fence, List.of(prepared), batch,
                RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, batchId, List.of(draft("suspension.opened", "e-1")));
        Assertions.assertEquals(1, store.findIntents(runKey, batchId).size());
        Assertions.assertEquals(1, store.findAllIntents(runKey).size());

        store.submit(runKey, batchId,
                new SuspensionSubmission("item-1", 0L, "op-approve", "alice", new ApprovalAnswer(true, "ok")),
                T0.plusSeconds(1L));
        ExecutionFence resumedFence = store.claim(runKey, "owner-1", T0.plusSeconds(2L), Instant.now().plusSeconds(300L)).orElseThrow();

        CommitResult intentRunning = recordRunning(store, suspended, resumedFence, batchId, 0, 1,
                List.of(draft("tool.execution_start", "e-1")));
        Assertions.assertEquals(ToolIntentState.RUNNING, store.findIntents(runKey, batchId).getFirst().state());

        CommitResult unknown = commitIntentResult(store, intentRunning, resumedFence, batchId, 0,
                ToolIntentState.OUTCOME_UNKNOWN, null, List.of(draft("tool.outcome_unknown", "e-1")), null);
        Assertions.assertEquals(ToolIntentState.OUTCOME_UNKNOWN, store.findIntents(runKey, batchId).getFirst().state());
        CommitResult unknownRun = advance(store, unknown, resumedFence, ExecutionPhase.EXECUTE_TOOLS,
                RunState.OUTCOME_UNKNOWN, batchId, List.of(draft("run.outcome_unknown", "e-1")));

        ToolResult confirmedResult = ToolResult.text("refunded:O-1");
        ToolIntent resolvedIntent = copyIntent(prepared, ToolIntentState.SUCCEEDED, 1, resumedFence.generation(),
                confirmedResult, "auditor", "verified ledger", T0.plusSeconds(5L), ToolOrigin.local());
        OutcomeResolutionRequest req = resolution(runKey, batchId, 0, unknownRun.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "auditor", "verified ledger", "op-resolve-1", confirmedResult);
        CommitResult resolved = store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unknownRun.run().revision(), "e-1", resumedFence, req, resolvedIntent,
                RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS,
                checkpoint(runKey, unknownRun.run().revision() + 1L, ExecutionPhase.EXECUTE_TOOLS, "e-1", batchId, unknownRun.run().profile()),
                List.of(draft("tool.outcome_resolved", "e-1"))));
        Assertions.assertFalse(resolved.idempotentReplay());
        Assertions.assertEquals(ToolIntentState.SUCCEEDED, store.findIntents(runKey, batchId).getFirst().state());
    }

    /** Verifies multi-item suspension CAS, idempotency, {@code findDue}, and expiry semantics. */
    @Test
    void suspensionSubmitRevisionCasIdempotencyAndDueExpiry() {
        SessionKey key = SessionKey.of("s-suspend");
        RunKey runKey = RunKey.of(key, "run-suspend");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult susCall = startRunning(store, key, "Suspension", runKey, "e-1", "ask", fence, "op-s1");
        String batchId = "sus-1";
        Instant deadline = T0.plusSeconds(30L);
        ToolIntent si0 = preparedIntent(runKey, batchId, 0, "c-1", "refund_order", "fp-t", ReplayPolicy.NEVER, "ek-sus-0", fence.generation());
        ToolIntent si1 = preparedIntent(runKey, batchId, 1, "c-2", "refund_order", "fp-t", ReplayPolicy.NEVER, "ek-sus-1", fence.generation());
        prepareBatch(store, susCall, fence, List.of(si0, si1),
                openBatch(batchId, runKey, List.of(
                        approvalItem("i-1", 0, si0.intentId(), "c-1", deadline),
                        approvalItem("i-2", 1, si1.intentId(), "c-2", deadline))),
                RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, batchId, List.of(draft("suspension.opened", "e-1")));

        Assertions.assertTrue(store.findOpen(runKey).isPresent());
        Assertions.assertTrue(store.findBatch(runKey, batchId).isPresent());

        SuspensionSubmission approveFirst = new SuspensionSubmission(
                "i-1", 0L, "op-app-1", "alice", new ApprovalAnswer(true, "looks good"));
        SuspensionSubmitResult first = store.submit(runKey, batchId, approveFirst, T0.plusSeconds(5L));
        Assertions.assertEquals(SuspensionState.OPEN, first.batch().state());
        Assertions.assertFalse(first.becameReady());
        Assertions.assertTrue(store.submit(runKey, batchId, approveFirst, T0.plusSeconds(6L)).idempotentReplay());

        Assertions.assertThrows(JaException.class, () -> store.submit(runKey, batchId,
                new SuspensionSubmission("i-2", 0L, "op-app-2", "bob", new ApprovalAnswer(true, "ok")),
                T0.plusSeconds(7L)));

        Assertions.assertTrue(store.findDue(T0.plusSeconds(20L), 10, null).isEmpty());
        List<DueSuspension> due = store.findDue(deadline, 10, null);
        Assertions.assertEquals(1, due.size());
        Assertions.assertEquals("i-2", due.getFirst().itemId());

        JaException expiredError = Assertions.assertThrows(JaException.class, () -> store.submit(runKey, batchId,
                new SuspensionSubmission("i-2", first.batch().revision(), "op-late", "bob", new ApprovalAnswer(true, "late")),
                deadline.plusSeconds(1L)));
        Assertions.assertEquals(JaErrorCode.SUSPENSION_EXPIRED, expiredError.errorCode());

        SuspensionSubmitResult expired = store.submit(runKey, batchId,
                new SuspensionSubmission("i-2", first.batch().revision(), "op-expire", SYSTEM_EXPIRY_ACTOR, new ApprovalAnswer(false, "expired")),
                deadline.plusSeconds(1L));
        Assertions.assertEquals(ItemState.EXPIRED, expired.item().state());
        Assertions.assertEquals(SuspensionState.READY, expired.batch().state());
        Assertions.assertTrue(expired.becameReady());
    }

    /** Verifies journal cursor monotonicity, pagination, high watermark, and snapshot reads. */
    @Test
    void journalReadAfterHighWatermarkAndSnapshot() {
        SessionKey key = SessionKey.of("s-journal");
        store.create(key, "Journal", Map.of());
        RunKey emptyRun = RunKey.of(key, "missing-run");
        Assertions.assertEquals(0L, store.highWatermark(emptyRun));
        Assertions.assertTrue(store.readAfter(emptyRun, 0L, 10).isEmpty());
        Assertions.assertTrue(store.snapshot(emptyRun).isEmpty());

        RunKey runKey = RunKey.of(key, "run-journal");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult started = startRun(store, key, 0L, null, userEntry("e-1", key, null, 1L, "log"), runKey, fence, "op-j1");
        advance(store, started, fence, ExecutionPhase.CALL_MODEL, RunState.RUNNING, null,
                List.of(draft("turn.started", "e-1"), draft("model.call_started", "e-1")));

        Assertions.assertEquals(3L, store.highWatermark(runKey));
        List<JournalEvent> page1 = store.readAfter(runKey, 0L, 2);
        Assertions.assertEquals(2, page1.size());
        Assertions.assertTrue(page1.get(0).cursor() < page1.get(1).cursor());
        List<JournalEvent> page2 = store.readAfter(runKey, page1.getLast().cursor(), 2);
        Assertions.assertEquals(1, page2.size());
        Assertions.assertTrue(page2.getFirst().cursor() > page1.getLast().cursor());
        Assertions.assertTrue(store.snapshot(runKey).isPresent());
    }

    /** Verifies maintenance pagination, archival/purge, and rejection of active sessions. */
    @Test
    void maintenanceListPaginationArchivePurgeAndBusyRejection() {
        SessionKey a1 = new SessionKey("t1", "u1", "s-1");
        SessionKey a2 = new SessionKey("t1", "u1", "s-2");
        SessionKey b1 = new SessionKey("t2", "u1", "s-3");
        store.create(a1, "One", Map.of());
        store.create(a2, "Two", Map.of());
        store.create(b1, "Three", Map.of());

        Assertions.assertEquals(2, store.listSessions("t1", "u1", 10, 0).size());
        Assertions.assertEquals(1, store.listSessions("t1", "u1", 1, 1).size());
        Assertions.assertEquals(3, store.listAllSessions(10, 0).size());
        Assertions.assertEquals(1, store.listAllSessions(1, 2).size());

        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult started = startRun(store, a1, 0L, null, userEntry("e-1", a1, null, 1L, "active"), RunKey.of(a1, "run-busy"), fence, "op-m1");
        Assertions.assertThrows(SessionBusyException.class, () -> store.archive(a1, T0.plusSeconds(10L)));
        Assertions.assertThrows(SessionBusyException.class, () -> store.purge(a1));

        finishRun(store, started, fence, EntryBatch.of(List.of()), "e-1", RunState.CANCELLED);
        Assertions.assertNotNull(store.archive(a1, T0.plusSeconds(20L)).archivedAt());
        store.purge(a1);
        Assertions.assertTrue(store.find(a1).isEmpty());
    }

    /** Verifies identical session ids under distinct tenant/user partitions remain isolated. */
    @Test
    void tenantIsolationAcrossAllPorts() {
        SessionKey tenantA = new SessionKey("tenant-a", "user-1", "shared-id");
        SessionKey tenantB = new SessionKey("tenant-b", "user-1", "shared-id");
        RunKey runA = RunKey.of(tenantA, "run-1");
        RunKey runB = RunKey.of(tenantB, "run-1");
        createAndStart(store, tenantA, "Tenant A", runA, "ea-1", "A", liveFence("owner-1", 1L, 300L), "op-a");
        store.create(tenantB, "Tenant B", Map.of());

        Assertions.assertEquals(1, store.listSessions("tenant-a", "user-1", 10, 0).size());
        Assertions.assertEquals(1, store.listSessions("tenant-b", "user-1", 10, 0).size());
        Assertions.assertEquals(1, store.readActive(tenantA).activeEntries().size());
        Assertions.assertEquals(0, store.readActive(tenantB).activeEntries().size());
        Assertions.assertTrue(store.findRun(runA).isPresent());
        Assertions.assertTrue(store.findRun(runB).isEmpty());
        Assertions.assertEquals(1L, store.highWatermark(runA));
        Assertions.assertEquals(0L, store.highWatermark(runB));
        store.delete(tenantB);
        Assertions.assertTrue(store.find(tenantA).isPresent());
        Assertions.assertTrue(store.find(tenantB).isEmpty());
    }

    /** Verifies durable active-child capacity limits and idempotent child admission replay. */
    @Test
    void childRunAdmissionEnforcesCapacityAndIdempotency() {
        SessionKey parentKey = SessionKey.of("s-parent");
        RunKey parentRun = RunKey.of(parentKey, "run-parent");
        ExecutionFence parentFence = liveFence("owner-1", 1L, 300L);
        CommitResult parentStarted = createAndStart(store, parentKey, "Parent", parentRun, "p-1", "delegate", parentFence, "op-p1");

        ChildRunAdmission child1 = prepareChildAdmission(
                parentRun, parentStarted.run().profile(), 1, SessionKey.of("s-child-1"),
                "run-child-1", "op-child-1", "fp-child-1", parentFence);
        Optional<CommitResult> admitted1 = store.admitChildRun(child1);
        Assertions.assertTrue(admitted1.isPresent());
        Assertions.assertFalse(admitted1.get().idempotentReplay());
        Assertions.assertEquals(1, store.findChildren(parentRun).size());

        Optional<CommitResult> replayed = store.admitChildRun(child1);
        Assertions.assertTrue(replayed.isPresent());
        Assertions.assertTrue(replayed.get().idempotentReplay());

        ChildRunAdmission child2 = prepareChildAdmission(
                parentRun, parentStarted.run().profile(), 1, SessionKey.of("s-child-2"),
                "run-child-2", "op-child-2", "fp-child-2", parentFence);
        Assertions.assertTrue(store.admitChildRun(child2).isEmpty());

        finishRun(store, admitted1.get(), parentFence, EntryBatch.of(List.of()),
                admitted1.get().session().tipEntryId(), RunState.CANCELLED);
        Assertions.assertTrue(store.admitChildRun(child2).isPresent());
        Assertions.assertEquals(2, store.findChildren(parentRun).size());
    }

    /** Verifies keyset pagination over expired leases in {@code findRecoverable}. */
    @Test
    void findRecoverableKeysetPagination() {
        ExecutionFence expired = new ExecutionFence("dead-owner", 1L, T0.plusSeconds(1L));
        SessionKey s1 = SessionKey.of("s-rec-1");
        SessionKey s2 = SessionKey.of("s-rec-2");
        createAndStart(store, s1, "R1", RunKey.of(s1, "rec-a"), "e-1", "r1", expired, "op-r1");
        createAndStart(store, s2, "R2", RunKey.of(s2, "rec-b"), "e-2", "r2", expired, "op-r2");

        Instant afterExpiry = T0.plusSeconds(10L);
        List<StoredRun> page1 = store.findRecoverable(afterExpiry, 1, null);
        Assertions.assertEquals(1, page1.size());
        List<StoredRun> page2 = store.findRecoverable(afterExpiry, 1, RecoveryCursor.of(page1.getFirst()));
        Assertions.assertEquals(1, page2.size());
        Assertions.assertNotEquals(page1.getFirst().runId(), page2.getFirst().runId());
        Assertions.assertTrue(store.findRecoverable(afterExpiry, 1, RecoveryCursor.of(page2.getFirst())).isEmpty());
    }

    /** Verifies expired execution fences are rejected on both commit and renew. */
    @Test
    void expiredFenceRejectedOnCommitAndRenew() {
        SessionKey key = SessionKey.of("s-exp-fence");
        RunKey runKey = RunKey.of(key, "run-exp-fence");
        ExecutionFence expired = new ExecutionFence("owner-1", 1L, Instant.now().minusSeconds(10L));
        CommitResult started = createAndStart(store, key, "Expired Fence", runKey, "e-1", "hi", expired, "op-exp-f");

        Assertions.assertEquals(LeaseStatus.FENCE_LOST, store.renew(runKey, expired, Instant.now().plusSeconds(60L)).status());
        Assertions.assertThrows(SessionConflictException.class,
                () -> advance(store, started, expired, ExecutionPhase.CALL_MODEL, RunState.RUNNING));
    }

    /** Verifies inconsistent PrepareToolBatch commits and duplicate batch preparation are rejected. */
    @Test
    void prepareToolBatchRejectsInconsistentCheckpointAndDuplicatePrep() {
        SessionKey key = SessionKey.of("s-prep-inv");
        RunKey runKey = RunKey.of(key, "run-prep-inv");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult model = startRunning(store, key, "Prep Invariants", runKey, "e-1", "hi", fence, "op-pi");
        ToolIntent b1 = preparedIntent(runKey, "b-1", 0, "c-1", "t1", "fp-1", ReplayPolicy.SAFE, "ek-pi-1", fence.generation());
        ToolIntent b2 = preparedIntent(runKey, "b-2", 0, "c-2", "t2", "fp-2", ReplayPolicy.SAFE, "ek-pi-2", fence.generation());
        RunProfileSnapshot profile = model.run().profile();

        Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.PrepareToolBatch(
                runKey, model.run().revision(), "e-1", fence, EntryBatch.of(List.of()),
                List.of(b1), null, RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS,
                checkpoint(runKey, 2L, ExecutionPhase.PREPARE_TOOLS, "e-1", "b-1", profile), List.of())));
        Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.PrepareToolBatch(
                runKey, model.run().revision(), "e-1", fence, EntryBatch.of(List.of()),
                List.of(b1), null, RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS,
                checkpoint(runKey, 2L, ExecutionPhase.PREPARE_TOOLS, "e-1", "other", profile), List.of())));
        Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.PrepareToolBatch(
                runKey, model.run().revision(), "e-1", fence, EntryBatch.of(List.of()),
                List.of(b1, b2), null, RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS,
                checkpoint(runKey, 2L, ExecutionPhase.PREPARE_TOOLS, "e-1", "b-1", profile), List.of())));
        SuspensionBatch badSusp = openBatch("b-1", runKey,
                List.of(approvalItem("item-bad", 0, "b-1:99", "c-99", T0.plusSeconds(60L))));
        Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.PrepareToolBatch(
                runKey, model.run().revision(), "e-1", fence, EntryBatch.of(List.of()),
                List.of(b1), badSusp, RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS,
                checkpoint(runKey, 2L, ExecutionPhase.PREPARE_TOOLS, "e-1", "b-1", profile), List.of())));

        TurnSnapshot turn = new TurnSnapshot(0, "att-1", TEST_MODEL, "req-fp", false, 0, Set.of("t1"), true, Set.of("d1"));
        RunCheckpoint ordCp = new RunCheckpoint(
                runKey, 2L, ExecutionPhase.PREPARE_TOOLS, 0, "e-1", null, "b-1",
                profile, turn, RunAccounting.ZERO, OutputProgress.none(), PendingQueues.empty(), List.of());
        CommitResult prepared = store.commit(new RunCommit.PrepareToolBatch(
                runKey, model.run().revision(), "e-1", fence, EntryBatch.of(List.of()),
                List.of(b1), null, RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS, ordCp, List.of()));
        RunCheckpoint loadedCp = store.findCheckpoint(runKey).orElseThrow();
        Assertions.assertEquals(Set.of("t1"), loadedCp.turn().executableTools());
        Assertions.assertTrue(loadedCp.turn().returnDirectRequested());

        Assertions.assertThrows(JaException.class, () -> prepareBatch(
                store, prepared, fence, List.of(b1), null, RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS, "b-1", List.of()));
    }

    /** Verifies cancelOpen, TERMINATE_RUN suspension cleanup, resolution lookup, and audit preservation. */
    @Test
    void cancelOpenTerminateRunResolutionLookupAndAuditPreservation() {
        SessionKey key = SessionKey.of("s-cancel-audit");
        RunKey runKey = RunKey.of(key, "run-ca");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult model = startRunning(store, key, "Cancel and Audit", runKey, "e-1", "go", fence, "op-ca");
        String batchId = "b-ca";
        ToolIntent intent = preparedIntent(runKey, batchId, 0, "tc-ca", "refund_order", "fp-ca", ReplayPolicy.NEVER, "ek-ca-0", fence.generation());
        SuspensionBatch susp = openBatch(batchId, runKey,
                List.of(approvalItem("item-ca", 0, intent.intentId(), "tc-ca", Instant.now().plusSeconds(300L))));
        CommitResult suspended = prepareBatch(store, model, fence, List.of(intent), susp,
                RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, batchId, List.of());

        Instant now = Instant.now();
        SuspensionBatch cancelled = store.cancelOpen(runKey, "ops", "aborted", now).orElseThrow();
        Assertions.assertEquals(SuspensionState.CANCELLED, cancelled.state());
        Assertions.assertEquals(ItemState.CANCELLED, cancelled.items().getFirst().state());
        Assertions.assertTrue(store.findOpen(runKey).isEmpty());
        Assertions.assertTrue(store.cancelOpen(runKey, "ops", "noop", now).isEmpty());

        ExecutionFence resumed = store.claim(runKey, "owner-2", now.plusSeconds(1L), now.plusSeconds(300L)).orElseThrow();
        Assertions.assertEquals(2L, resumed.generation());

        ToolResult confirmed = ToolResult.text("ok");
        OutcomeResolutionRequest earlyReq = resolution(runKey, batchId, 0, suspended.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "auditor", "early", "op-early-res", confirmed);
        ToolIntent earlyCopy = copyIntent(intent, ToolIntentState.SUCCEEDED, 1, resumed.generation(),
                confirmed, "auditor", "early", now, ToolOrigin.local());
        Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, suspended.run().revision(), "e-1", resumed, earlyReq, earlyCopy,
                RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS,
                checkpoint(runKey, 3L, ExecutionPhase.EXECUTE_TOOLS, "e-1", batchId, model.run().profile()), List.of())));
        Assertions.assertTrue(store.findOperation(key, RunTransitionRules.RESOLUTION_OPERATION_PREFIX + "op-early-res").isEmpty());
        Assertions.assertEquals(ToolIntentState.PREPARED, store.findIntents(runKey, batchId).getFirst().state());

        CommitResult running = recordRunning(store, suspended, resumed, batchId, 0, 1, List.of());
        CommitResult unkIntent = commitIntentResult(store, running, resumed, batchId, 0,
                ToolIntentState.OUTCOME_UNKNOWN, null, List.of(), null);
        CommitResult unkRun = advance(store, unkIntent, resumed, ExecutionPhase.EXECUTE_TOOLS,
                RunState.OUTCOME_UNKNOWN, batchId, List.of());

        OutcomeResolutionRequest okReq = resolution(runKey, batchId, 0, unkRun.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "auditor", "verified ledger", "op-ok-res", confirmed);
        ToolIntent resolvedCopy = copyIntent(intent, ToolIntentState.SUCCEEDED, 1, resumed.generation(),
                confirmed, "auditor", "verified ledger", now, ToolOrigin.local());
        CommitResult afterResolve = store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unkRun.run().revision(), "e-1", resumed, okReq, resolvedCopy,
                RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS,
                checkpoint(runKey, unkRun.run().revision() + 1L, ExecutionPhase.EXECUTE_TOOLS, "e-1", batchId, model.run().profile()), List.of()));
        Optional<StoredOperation> foundOp = store.findOperation(key, RunTransitionRules.RESOLUTION_OPERATION_PREFIX + "op-ok-res");
        Assertions.assertTrue(foundOp.isPresent());
        Assertions.assertEquals(RunTransitionRules.resolutionFingerprint(okReq), foundOp.get().requestFingerprint());

        ExecutionFence f3 = store.claim(runKey, "owner-3", now.plusSeconds(2L), now.plusSeconds(300L)).orElseThrow();
        ToolIntent staleCopy = copyIntent(intent, ToolIntentState.SUCCEEDED, 1, 0L, confirmed, null, null, now, ToolOrigin.local());
        SessionEntry tr = toolResultEntry("tr-ca", key, "e-1", 2L, "tc-ca", "refund_order", "ok", now);
        store.commit(new RunCommit.CommitToolBatch(
                runKey, afterResolve.run().revision(), "e-1", f3, EntryBatch.single(tr), List.of(staleCopy),
                null, ExecutionPhase.FINALIZE_TURN,
                checkpoint(runKey, afterResolve.run().revision() + 1L, ExecutionPhase.FINALIZE_TURN, "tr-ca", model.run().profile()),
                RunAccounting.ZERO, List.of(), null, null, null));
        ToolIntent persisted = store.findIntents(runKey, batchId).getFirst();
        Assertions.assertEquals(resumed.generation(), persisted.generation());
        Assertions.assertEquals("auditor", persisted.resolutionActor());
        Assertions.assertEquals("verified ledger", persisted.resolutionReason());
    }

    /** Verifies TERMINATE_RUN cancels any open suspension batch and releases session activeRunId. */
    @Test
    void terminateRunCancelsOpenSuspensionAndReleasesActiveRunId() {
        SessionKey key = SessionKey.of("s-term-susp");
        RunKey runKey = RunKey.of(key, "run-ts");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult model = startRunning(store, key, "Terminate Suspension", runKey, "e-1", "go", fence, "op-ts");
        String batchId = "b-ts";
        ToolIntent intent = preparedIntent(runKey, batchId, 0, "tc-ts", "refund_order", "fp-ts", ReplayPolicy.NEVER, "ek-ts-0", fence.generation());
        SuspensionBatch susp = openBatch(batchId, runKey,
                List.of(approvalItem("item-ts", 0, intent.intentId(), "tc-ts", Instant.now().plusSeconds(300L))));
        CommitResult suspended = prepareBatch(store, model, fence, List.of(intent), susp,
                RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, batchId, List.of());

        store.submit(runKey, batchId,
                new SuspensionSubmission("item-ts", 0L, "op-ts-app", "alice", new ApprovalAnswer(true, "ok")), Instant.now());
        ExecutionFence f2 = store.claim(runKey, "owner-2", Instant.now(), Instant.now().plusSeconds(300L)).orElseThrow();
        CommitResult running = recordRunning(store, suspended, f2, batchId, 0, 1, List.of());
        CommitResult unkIntent = commitIntentResult(store, running, f2, batchId, 0,
                ToolIntentState.OUTCOME_UNKNOWN, null, List.of(), null);
        CommitResult unkRun = advance(store, unkIntent, f2, ExecutionPhase.EXECUTE_TOOLS,
                RunState.OUTCOME_UNKNOWN, batchId, List.of());

        OutcomeResolutionRequest termReq = resolution(runKey, batchId, 0, unkRun.run().revision(),
                OutcomeDisposition.TERMINATE_RUN, "ops", "abort run", "op-ts-term", null);
        ToolIntent failedIntent = copyIntent(intent, ToolIntentState.FAILED, 1, f2.generation(),
                ToolResult.error("abort run"), "ops", "abort run", Instant.now(), ToolOrigin.local());
        RunCheckpoint finalCp = checkpoint(runKey, unkRun.run().revision() + 1L, ExecutionPhase.FINALIZE_RUN, "e-1", batchId, model.run().profile());
        CommitResult terminated = store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unkRun.run().revision(), "e-1", f2, termReq, failedIntent,
                RunState.FAILED, ExecutionPhase.FINALIZE_RUN, finalCp, List.of()));
        Assertions.assertEquals(RunState.FAILED, terminated.run().state());
        Assertions.assertNull(terminated.session().activeRunId());
        Assertions.assertTrue(store.findOpen(runKey).isEmpty());
        Assertions.assertEquals(SuspensionState.CANCELLED, store.findBatch(runKey, batchId).orElseThrow().state());
        Assertions.assertTrue(store.findCheckpoint(runKey).isEmpty());

        OutcomeResolutionRequest diffReason = resolution(runKey, batchId, 0, unkRun.run().revision(),
                OutcomeDisposition.TERMINATE_RUN, "ops", "different reason", "op-ts-term", null);
        Assertions.assertThrows(SessionConflictException.class, () -> store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unkRun.run().revision(), "e-1", f2, diffReason, failedIntent,
                RunState.FAILED, ExecutionPhase.FINALIZE_RUN, finalCp, List.of())));
    }

    /**
     * Verifies monotonic {@code requestCancel}, zero revision/owner/generation bump on live
     * {@code RUNNING}, lease extension under {@code CANCEL_REQUESTED}, blocking
     * {@code PREPARED -> RUNNING}, allowing already-{@code RUNNING} non-{@code SAFE} result commit,
     * and {@link ToolOrigin} preservation.
     */
    @Test
    void requestCancelMonotonicExtendsLeaseAndGuardsToolTransitions() {
        SessionKey key = new SessionKey("t-cancel", "u-1", "s-cancel-contract");
        RunKey runKey = RunKey.of(key, "run-cancel-contract");
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        ExecutionFence fence = new ExecutionFence("owner-1", 1L, now.plusSeconds(300L));
        CommitResult running = startRunning(store, key, "Cancel Contract", runKey, "e-1", "go", fence, "op-cc");

        ToolOrigin mcpOrigin = ToolOrigin.mcp("billing-srv", "refund_charge");
        ToolOrigin extOrigin = ToolOrigin.extension("audit-ext");
        ToolIntent inFlight = preparedIntent(runKey, "b-cc", 0, "tc-0", "refund_charge",
                JsonMaps.builder().put("id", "c-0").build(), "fp-0", ReplayPolicy.NEVER, "ek-cc-0", fence.generation(), mcpOrigin);
        ToolIntent notStarted = preparedIntent(runKey, "b-cc", 1, "tc-1", "audit_note",
                JsonMaps.builder().put("id", "c-1").build(), "fp-1", ReplayPolicy.SAFE, "ek-cc-1", fence.generation(), extOrigin);
        CommitResult prepared = prepareBatch(store, running, fence, List.of(inFlight, notStarted), null,
                RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS, "b-cc", List.of());

        CommitResult intent0Running = recordRunning(store, prepared, fence, "b-cc", 0, 1, List.of());
        long revBeforeCancel = intent0Running.run().revision();

        CancelResult first = store.requestCancel(new CancelRequest(runKey, "op-c1", "alice", "user stop"));
        Assertions.assertEquals(RunState.RUNNING, first.state());
        Assertions.assertTrue(first.newlyRequested());
        Assertions.assertFalse(first.terminal());

        StoredRun afterCancel = store.findRun(runKey).orElseThrow();
        Assertions.assertEquals(revBeforeCancel, afterCancel.revision());
        Assertions.assertEquals(fence.ownerId(), afterCancel.fence().ownerId());
        Assertions.assertEquals(fence.generation(), afterCancel.fence().generation());
        Assertions.assertEquals(fence.leaseUntil(), afterCancel.fence().leaseUntil());
        Assertions.assertNotNull(afterCancel.cancellation());
        Assertions.assertEquals("op-c1", afterCancel.cancellation().operationKey());
        Assertions.assertEquals("alice", afterCancel.cancellation().actor());
        Assertions.assertEquals("user stop", afterCancel.cancellation().reason());

        CancelResult second = store.requestCancel(new CancelRequest(runKey, "op-c2", "bob", "duplicate"));
        Assertions.assertEquals(RunState.RUNNING, second.state());
        Assertions.assertFalse(second.newlyRequested());
        Assertions.assertFalse(second.terminal());
        Assertions.assertEquals("op-c1", store.findRun(runKey).orElseThrow().cancellation().operationKey());

        Instant extendedLease = now.plusSeconds(600L);
        RenewResult renewed = store.renew(runKey, fence, extendedLease);
        Assertions.assertTrue(renewed.isOwned());
        Assertions.assertTrue(renewed.isCancelRequested());
        Assertions.assertEquals(LeaseStatus.CANCEL_REQUESTED, renewed.status());
        Assertions.assertEquals(extendedLease, renewed.fence().leaseUntil());
        Assertions.assertEquals(extendedLease, store.findRun(runKey).orElseThrow().fence().leaseUntil());
        Assertions.assertEquals("op-c1", renewed.cancellation().operationKey());

        JaException blocked = Assertions.assertThrows(JaException.class,
                () -> store.commit(new RunCommit.RecordToolIntentRunning(
                        runKey, revBeforeCancel, "e-1", renewed.fence(), "b-cc", 1, 1, List.of(), true)));
        Assertions.assertEquals(JaErrorCode.CANCELLED, blocked.errorCode());
        Assertions.assertEquals(ToolIntentState.PREPARED, store.findIntents(runKey, "b-cc").get(1).state());

        CommitResult resultCommitted = store.commit(new RunCommit.CommitToolIntentResult(
                runKey, revBeforeCancel, "e-1", renewed.fence(),
                "b-cc", 0, ToolIntentState.SUCCEEDED, ToolResult.text("refund confirmed"), List.of(), null));
        Assertions.assertTrue(resultCommitted.run().isCancelRequested());
        Assertions.assertEquals("op-c1", resultCommitted.run().cancellation().operationKey());
        List<ToolIntent> persisted = store.findIntents(runKey, "b-cc");
        Assertions.assertEquals(ToolIntentState.SUCCEEDED, persisted.get(0).state());
        Assertions.assertEquals(mcpOrigin, persisted.get(0).origin());
        Assertions.assertEquals(extOrigin, persisted.get(1).origin());

        CommitResult finished = finishRun(store, resultCommitted, renewed.fence(), EntryBatch.of(List.of()), "e-1", RunState.CANCELLED);
        Assertions.assertEquals(RunState.CANCELLED, finished.run().state());
        Assertions.assertEquals("op-c1", finished.run().cancellation().operationKey());

        CancelResult onTerminal = store.requestCancel(new CancelRequest(runKey, "op-c3", "carol", "too late"));
        Assertions.assertEquals(RunState.CANCELLED, onTerminal.state());
        Assertions.assertFalse(onTerminal.newlyRequested());
        Assertions.assertTrue(onTerminal.terminal());
    }

    /**
     * Verifies unowned {@code ACCEPTED} and {@code SUSPENDED} runs converge directly to
     * {@code CANCELLED} with {@code terminal=true}, closing open suspensions and releasing the
     * session write slot.
     */
    @Test
    void requestCancelConvergesUnownedAcceptedAndSuspendedRuns() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        SessionKey accSession = new SessionKey("t-cancel-conv", "u-1", "s-acc");
        RunKey accRun = RunKey.of(accSession, "r-acc");
        createAndStart(store, accSession, "acc", accRun, "e-acc", "wait",
                new ExecutionFence("dead-owner", 1L, now.minusSeconds(10L)), "op-cc-acc");

        CancelResult accCancelled = store.requestCancel(new CancelRequest(accRun, "op-c-acc", "alice", "never started"));
        Assertions.assertEquals(RunState.CANCELLED, accCancelled.state());
        Assertions.assertTrue(accCancelled.newlyRequested());
        Assertions.assertTrue(accCancelled.terminal());
        Assertions.assertNull(store.find(accSession).orElseThrow().activeRunId());
        Assertions.assertTrue(store.findCheckpoint(accRun).isEmpty());
        Assertions.assertEquals(RunState.CANCELLED, store.findRun(accRun).orElseThrow().state());

        SessionKey suspSession = new SessionKey("t-cancel-conv", "u-1", "s-susp");
        RunKey suspRun = RunKey.of(suspSession, "r-susp");
        ExecutionFence live = new ExecutionFence("owner-live", 1L, now.plusSeconds(300L));
        CommitResult running = startRunning(store, suspSession, "susp", suspRun, "e-susp", "approve", live, "op-cc-susp");
        ToolIntent intent = preparedIntent(suspRun, "b-susp", 0, "tc-s", "refund_order", "fp-s", ReplayPolicy.NEVER, "ek-cc-susp", live.generation());
        prepareBatch(store, running, live, List.of(intent),
                openBatch("b-susp", suspRun, List.of(approvalItem("item-susp", 0, intent.intentId(), "tc-s", now.plusSeconds(300L)))),
                RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, "b-susp", List.of());

        CancelResult suspCancelled = store.requestCancel(new CancelRequest(suspRun, "op-c-susp", "alice", "abort wait"));
        Assertions.assertEquals(RunState.CANCELLED, suspCancelled.state());
        Assertions.assertTrue(suspCancelled.newlyRequested());
        Assertions.assertTrue(suspCancelled.terminal());
        SuspensionBatch storedBatch = store.findBatch(suspRun, "b-susp").orElseThrow();
        Assertions.assertEquals(SuspensionState.CANCELLED, storedBatch.state());
        Assertions.assertEquals(ItemState.CANCELLED, storedBatch.items().getFirst().state());
        Assertions.assertNull(store.find(suspSession).orElseThrow().activeRunId());
        Assertions.assertTrue(store.findOpen(suspRun).isEmpty());
    }

    /**
     * Verifies parallel {@code OUTCOME_UNKNOWN} intents keep the run in {@code OUTCOME_UNKNOWN}
     * until every sibling resolves, and {@code AUTHORIZE_RETRY} is blocked under cancellation.
     */
    @Test
    void multiOutcomeUnknownBlocksPrematureResumeAndRetryAfterCancel() {
        SessionKey key = SessionKey.of("s-multi-unk-contract");
        RunKey runKey = RunKey.of(key, "r-multi-unk");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult running = startRunning(store, key, "Multi Unknown", runKey, "e-1", "post", fence, "op-mu");
        ToolOrigin mcpOrigin = ToolOrigin.mcp("erp", "post_ledger");
        ToolIntent i0 = preparedIntent(runKey, "b-mu", 0, "tc-0", "post_ledger", JsonMaps.empty(), "fp-0", ReplayPolicy.NEVER, "ek-mu-0", fence.generation(), mcpOrigin);
        ToolIntent i1 = preparedIntent(runKey, "b-mu", 1, "tc-1", "post_ledger", JsonMaps.empty(), "fp-1", ReplayPolicy.NEVER, "ek-mu-1", fence.generation(), mcpOrigin);

        CommitResult step = prepareBatch(store, running, fence, List.of(i0, i1), null,
                RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS, "b-mu", List.of());
        step = recordRunning(store, step, fence, "b-mu", 0, 1, List.of());
        step = recordRunning(store, step, fence, "b-mu", 1, 1, List.of());
        step = commitIntentResult(store, step, fence, "b-mu", 0, ToolIntentState.OUTCOME_UNKNOWN, null, List.of(), null);
        step = commitIntentResult(store, step, fence, "b-mu", 1, ToolIntentState.OUTCOME_UNKNOWN, null, List.of(), null);
        RunCheckpoint cpUnk = checkpoint(runKey, step.run().revision() + 1L, ExecutionPhase.EXECUTE_TOOLS, "e-1", "b-mu", running.run().profile());
        CommitResult unkRun = store.commit(new RunCommit.AdvancePhase(
                runKey, step.run().revision(), "e-1", fence, ExecutionPhase.EXECUTE_TOOLS, RunState.OUTCOME_UNKNOWN, cpUnk, List.of(), List.of()));

        CancelResult cancelRes = store.requestCancel(new CancelRequest(runKey, "op-c-mu", "ops", "cancel pending review"));
        Assertions.assertEquals(RunState.OUTCOME_UNKNOWN, cancelRes.state());
        Assertions.assertFalse(cancelRes.terminal());

        ToolResult ok = ToolResult.text("confirmed");
        ToolIntent resolved0 = copyIntent(i0, ToolIntentState.SUCCEEDED, 1, fence.generation(), ok, "ops", "checked ledger");
        OutcomeResolutionRequest res0 = resolution(runKey, "b-mu", 0, unkRun.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "ops", "checked ledger", "op-res-0", ok);
        ExecutionFence placeholder = new ExecutionFence("ops", 0L, T0);

        Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unkRun.run().revision(), "e-1", placeholder, res0, resolved0, RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS, cpUnk, List.of())));

        CommitResult partial = store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unkRun.run().revision(), "e-1", placeholder, res0, resolved0, RunState.OUTCOME_UNKNOWN, ExecutionPhase.EXECUTE_TOOLS, cpUnk, List.of()));
        Assertions.assertEquals(RunState.OUTCOME_UNKNOWN, partial.run().state());

        ToolIntent retry1 = copyIntent(i1, ToolIntentState.PREPARED, 1, fence.generation(), null, "ops", "try again");
        OutcomeResolutionRequest retryReq = resolution(runKey, "b-mu", 1, partial.run().revision(),
                OutcomeDisposition.AUTHORIZE_RETRY, "ops", "try again", "op-res-retry", null);
        JaException retryBlocked = Assertions.assertThrows(JaException.class, () -> store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, partial.run().revision(), "e-1", placeholder, retryReq, retry1, RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS, cpUnk, List.of())));
        Assertions.assertEquals(JaErrorCode.CANCELLED, retryBlocked.errorCode());

        ToolIntent resolved1 = copyIntent(i1, ToolIntentState.SUCCEEDED, 1, fence.generation(), ok, "ops", "confirmed #2");
        OutcomeResolutionRequest res1 = resolution(runKey, "b-mu", 1, partial.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "ops", "confirmed #2", "op-res-1", ok);
        CommitResult resumed = store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, partial.run().revision(), "e-1", placeholder, res1, resolved1, RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS, cpUnk, List.of()));
        Assertions.assertEquals(RunState.RUNNING, resumed.run().state());
        Assertions.assertEquals(mcpOrigin, store.findIntents(runKey, "b-mu").get(0).origin());
        Assertions.assertEquals(mcpOrigin, store.findIntents(runKey, "b-mu").get(1).origin());
    }

    /**
     * Verifies a tool attempt is charged atomically with RUNNING intent state and remains charged
     * before the surrounding tool batch is committed.
     */
    @Test
    void recordToolIntentRunningChargesAccountingExactlyOnceBeforeBatchCommit() {
        SessionKey key = SessionKey.of("s-tool-budget-contract");
        RunKey runKey = RunKey.of(key, "r-tool-budget");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult running = startRunning(store, key, "Tool Budget", runKey, "e-1", "work", fence, "op-tool-budget");
        CommitResult preparingPhase = advance(store, running, fence, ExecutionPhase.PREPARE_TOOLS, RunState.RUNNING);
        ToolIntent preparedIntent = preparedIntent(runKey, "b-tool-budget", 0, "tc-budget", "charge", "fp-budget", ReplayPolicy.NEVER, "ek-budget", fence.generation());
        CommitResult prepared = prepareBatch(store, preparingPhase, fence, List.of(preparedIntent), null,
                RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS, "b-tool-budget", List.of());

        CommitResult marked = recordRunning(store, prepared, fence, "b-tool-budget", 0, 1, List.of());
        Assertions.assertEquals(1, marked.run().accounting().toolCalls());
        Assertions.assertEquals(1, marked.checkpoint().accounting().toolCalls());

        CommitResult replayedAttempt = recordRunning(store, marked, fence, "b-tool-budget", 0, 1, List.of());
        Assertions.assertEquals(1, replayedAttempt.run().accounting().toolCalls());
        Assertions.assertEquals(1, replayedAttempt.checkpoint().accounting().toolCalls());

        CommitResult result = commitIntentResult(store, replayedAttempt, fence, "b-tool-budget", 0,
                ToolIntentState.SUCCEEDED, ToolResult.text("charged"), List.of(), null);
        Assertions.assertEquals(1, result.run().accounting().toolCalls());
        Assertions.assertEquals(1, result.checkpoint().accounting().toolCalls());
    }

    /** Verifies {@link ToolOrigin} and authoritative audit metadata survive {@code CommitToolBatch}. */
    @Test
    void commitToolBatchPreservesAuthoritativeAuditAndToolOrigin() {
        SessionKey key = SessionKey.of("s-origin-contract");
        RunKey runKey = RunKey.of(key, "r-origin");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult running = startRunning(store, key, "Origin Audit", runKey, "e-1", "work", fence, "op-orig");
        ToolOrigin mcpOrigin = ToolOrigin.mcp("srv-alpha", "do_work");
        ToolIntent preparedIntent = new ToolIntent(
                runKey, "b-orig", 0, "tc-o", "do_work", JsonMaps.empty(), "fp-o",
                ReplayPolicy.NEVER, "ek-orig", ToolIntentState.PREPARED, 0, 5L,
                null, "auditor", "approved note", T0, mcpOrigin, null);
        CommitResult prep = prepareBatch(store, running, fence, List.of(preparedIntent), null,
                RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS, "b-orig", List.of());

        ToolIntent staleCopy = copyIntent(preparedIntent, ToolIntentState.SUCCEEDED, 1, 1L,
                ToolResult.text("done"), null, null, T0, ToolOrigin.local());
        SessionEntry tr = toolResultEntry("tr-orig", key, "e-1", 2L, "tc-o", "do_work", "done", T0);
        store.commit(new RunCommit.CommitToolBatch(
                runKey, prep.run().revision(), "e-1", fence, EntryBatch.single(tr), List.of(staleCopy),
                null, ExecutionPhase.FINALIZE_TURN,
                checkpoint(runKey, prep.run().revision() + 1L, ExecutionPhase.FINALIZE_TURN, "tr-orig", running.run().profile()),
                RunAccounting.ZERO, List.of(), null, null, null));

        ToolIntent stored = store.findIntents(runKey, "b-orig").getFirst();
        Assertions.assertEquals(5L, stored.generation());
        Assertions.assertEquals("auditor", stored.resolutionActor());
        Assertions.assertEquals("approved note", stored.resolutionReason());
        Assertions.assertEquals(mcpOrigin, stored.origin());
    }

    /** Verifies {@code findRunStatuses} chunks past 256 keys, deduplicates, and omits missing keys. */
    @Test
    void findRunStatusesChunksAndOmitsUnknownKeys() {
        Assertions.assertTrue(store.findRunStatuses(List.of()).isEmpty());
        List<RunKey> queryKeys = new ArrayList<>();
        ExecutionFence live = liveFence("owner-1", 1L, 300L);
        for (int i = 0; i < 260; i++) {
            SessionKey s = new SessionKey("t-stat", "u-1", "s-st-" + i);
            RunKey rk = RunKey.of(s, "r-st-" + i);
            createAndStart(store, s, "st-" + i, rk, "e-1", "hi", live, "op-" + i);
            queryKeys.add(rk);
        }
        RunKey cancelledTarget = queryKeys.getFirst();
        store.requestCancel(new CancelRequest(cancelledTarget, "op-c", "alice", "stop"));
        queryKeys.add(cancelledTarget);
        RunKey missing = new RunKey(new SessionKey("t-stat", "u-1", "missing"), "r-missing");
        queryKeys.add(missing);

        Map<RunKey, RunStatus> statuses = store.findRunStatuses(queryKeys);
        Assertions.assertEquals(260, statuses.size());
        Assertions.assertFalse(statuses.containsKey(missing));
        RunStatus cancelledStatus = statuses.get(cancelledTarget);
        Assertions.assertTrue(cancelledStatus.isCancelRequested());
        Assertions.assertEquals("op-c", cancelledStatus.cancellation().operationKey());
        Assertions.assertFalse(statuses.get(queryKeys.get(259)).isCancelRequested());
    }

    /**
     * Verifies composite {@link RecoveryCursor} and {@link DueSuspensionCursor} paginate cleanly
     * across colliding local {@code runId} and {@code itemId} values in distinct tenant partitions.
     */
    @Test
    void compositeCursorsPaginateCollidingLocalIdsAcrossTenants() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        ExecutionFence expired = new ExecutionFence("dead", 1L, now.minusSeconds(10L));
        ExecutionFence live = new ExecutionFence("live", 1L, now.plusSeconds(300L));

        List<RunKey> expectedRuns = List.of(
                new RunKey(new SessionKey("t-a", "u-1", "s-1"), "same-run"),
                new RunKey(new SessionKey("t-a", "u-2", "s-1"), "same-run"),
                new RunKey(new SessionKey("t-b", "u-1", "s-1"), "same-run"),
                new RunKey(new SessionKey("t-b", "u-1", "s-2"), "same-run"));
        for (RunKey rk : expectedRuns) {
            createAndStart(store, rk.sessionKey(), "rec", rk, "e-1", "r", expired, "op");
        }
        List<RunKey> scannedRuns = scanPages(
                1, c -> store.findRecoverable(now, 1, c), RecoveryCursor::of).stream().map(StoredRun::key).toList();
        Assertions.assertEquals(expectedRuns, scannedRuns);

        List<RunKey> dueRuns = List.of(
                new RunKey(new SessionKey("t-a", "u-1", "s-due"), "same-run"),
                new RunKey(new SessionKey("t-b", "u-1", "s-due"), "same-run"),
                new RunKey(new SessionKey("t-c", "u-1", "s-due"), "same-run"));
        for (RunKey rk : dueRuns) {
            CommitResult running = startRunning(store, rk.sessionKey(), "due", rk, "e-1", "d", live, "op-d");
            SuspensionBatch batch = openBatch("same-batch", rk, List.of(
                    pendingItem("same-item", 0, null, new InputRequest("info", null, JsonMaps.empty()), now.minusSeconds(1L))));
            prepareBatch(store, running, live, List.of(), batch, RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, "same-batch", List.of());
        }
        List<RunKey> scannedDue = scanPages(
                1, c -> store.findDue(now, 1, c), DueSuspensionCursor::of).stream().map(DueSuspension::runKey).toList();
        Assertions.assertEquals(dueRuns, scannedDue);
    }

    /** Verifies {@link CommitResult#appendedEvents()} is ordered on write and empty on idempotent replay. */
    @Test
    void commitResultAppendedEventsOrderedAndEmptyOnReplay() {
        SessionKey key = SessionKey.of("s-appended-events");
        store.create(key, "Appended Events", Map.of());
        RunKey runKey = RunKey.of(key, "r-ev");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        StartRunCommand cmd = buildStartCommand(
                key, 0L, null, userEntry("e-1", key, null, 1L, "ev"), runKey, fence, "op-ev", "fp-ev");

        CommitResult started = store.start(cmd);
        Assertions.assertFalse(started.idempotentReplay());
        Assertions.assertEquals(1, started.appendedEvents().size());
        Assertions.assertEquals(1L, started.appendedEvents().getFirst().cursor());
        Assertions.assertEquals("run.started", started.appendedEvents().getFirst().eventType());

        CommitResult replay = store.start(cmd);
        Assertions.assertTrue(replay.idempotentReplay());
        Assertions.assertTrue(replay.appendedEvents().isEmpty());
        Assertions.assertEquals(1L, replay.journalHighWatermark());

        CommitResult advanced = advance(store, started, fence, ExecutionPhase.CALL_MODEL, RunState.RUNNING, null,
                List.of(draft("turn.started", "e-1"), draft("model.requested", "e-1")));
        Assertions.assertEquals(List.of(2L, 3L), advanced.appendedEvents().stream().map(JournalEvent::cursor).toList());
        Assertions.assertEquals(List.of("turn.started", "model.requested"),
                advanced.appendedEvents().stream().map(JournalEvent::eventType).toList());
    }

    /**
     * Verifies {@code purgeArchivedSessionsBefore} skips active, recent, and child-referenced
     * archived sessions while preserving idempotency bindings on all surviving sessions.
     */
    @Test
    void purgeArchivedSessionsBeforeEnforcesRetentionSafetyGuards() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant parentArchived = now.minusSeconds(3700L);
        Instant oldArchived = now.minusSeconds(3600L);
        Instant cutoff = now.minusSeconds(600L);
        Instant recentArchived = now.minusSeconds(60L);
        ExecutionFence live = new ExecutionFence("owner-1", 1L, now.plusSeconds(300L));

        SessionKey eligible = new SessionKey("t-ret", "u-1", "s-eligible");
        CommitResult elStarted = createAndStart(store, eligible, "eligible", RunKey.of(eligible, "r-el"), "e-el", "el", live, "op-el");
        finishRun(store, elStarted, live, EntryBatch.of(List.of()), "e-el", RunState.COMPLETED);
        store.archive(eligible, oldArchived);

        SessionKey recent = new SessionKey("t-ret", "u-1", "s-recent");
        CommitResult recStarted = createAndStart(store, recent, "recent", RunKey.of(recent, "r-rec"), "e-rec", "rec", live, "op-rec");
        finishRun(store, recStarted, live, EntryBatch.of(List.of()), "e-rec", RunState.COMPLETED);
        store.archive(recent, recentArchived);

        SessionKey active = new SessionKey("t-ret", "u-1", "s-active");
        createAndStart(store, active, "active", RunKey.of(active, "r-act"), "e-act", "act", live, "op-act");

        SessionKey parent = new SessionKey("t-ret", "u-1", "s-parent");
        CommitResult parentStarted = createAndStart(store, parent, "parent", RunKey.of(parent, "r-parent"), "p-1", "par", live, "op-parent");
        CommitResult childStarted = store.admitChildRun(prepareChildAdmission(
                parentStarted.run().key(), parentStarted.run().profile(), 2,
                new SessionKey("t-ret", "u-1", "s-child"), "r-child", "op-child", "fp-child", live)).orElseThrow();
        finishRun(store, childStarted, live, EntryBatch.of(List.of()), childStarted.session().tipEntryId(), RunState.COMPLETED);
        finishRun(store, parentStarted, live, EntryBatch.of(List.of()), "p-1", RunState.COMPLETED);
        store.archive(parent, parentArchived);

        RetentionBatchResult res = store.purgeArchivedSessionsBefore(cutoff, 10);
        Assertions.assertEquals(2, res.inspected());
        Assertions.assertEquals(1, res.purged());
        Assertions.assertEquals(1, res.skipped());
        Assertions.assertTrue(store.find(eligible).isEmpty());
        Assertions.assertTrue(store.find(recent).isPresent());
        Assertions.assertTrue(store.find(active).isPresent());
        Assertions.assertTrue(store.find(parent).isPresent());
        Assertions.assertTrue(store.find(childStarted.session().key()).isPresent());
        Assertions.assertTrue(store.findOperation(recent, "op-rec").isPresent());
        Assertions.assertTrue(store.findOperation(active, "op-act").isPresent());
        Assertions.assertTrue(store.findOperation(parent, "op-parent").isPresent());
        Assertions.assertTrue(store.findOperation(childStarted.session().key(), "op-child").isPresent());

        SessionKey childKey = childStarted.session().key();
        store.archive(childKey, oldArchived);
        RetentionBatchResult bounded = store.purgeArchivedSessionsBefore(cutoff, 1);
        Assertions.assertEquals(1, bounded.inspected());
        Assertions.assertEquals(1, bounded.purged());
        Assertions.assertEquals(0, bounded.skipped());
        Assertions.assertTrue(store.find(parent).isEmpty());
        Assertions.assertTrue(store.find(childKey).isPresent());
        Assertions.assertTrue(store.findOperation(childKey, "op-child").isPresent());
    }

    /**
     * Verifies a cancelled {@code OUTCOME_UNKNOWN} run transitions cleanly through
     * {@code OUTCOME_UNKNOWN -> CANCEL_REQUESTED -> CANCELLED} upon final resolution (P1-01).
     */
    @Test
    void cancelledOutcomeUnknownResolvesToCancelRequestedThenCancelled() {
        SessionKey key = SessionKey.of("s-unk-cancel-conv");
        RunKey runKey = RunKey.of(key, "r-unk-cancel");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult running = startRunning(store, key, "Unknown Cancel", runKey, "e-1", "refund", fence, "op-uc");
        ToolOrigin mcpOrigin = ToolOrigin.mcp("billing", "refund_order");
        ToolIntent intent = preparedIntent(runKey, "b-uc", 0, "tc-uc", "refund_order", JsonMaps.empty(), "fp-uc", ReplayPolicy.NEVER, "ek-uc-0", fence.generation(), mcpOrigin);

        CommitResult step = prepareBatch(store, running, fence, List.of(intent), null,
                RunState.RUNNING, ExecutionPhase.PREPARE_TOOLS, "b-uc", List.of());
        step = recordRunning(store, step, fence, "b-uc", 0, 1, List.of());
        step = commitIntentResult(store, step, fence, "b-uc", 0, ToolIntentState.OUTCOME_UNKNOWN, null, List.of(), null);
        CommitResult unkRun = advance(store, step, fence, ExecutionPhase.EXECUTE_TOOLS, RunState.OUTCOME_UNKNOWN, "b-uc", List.of());

        CancelResult cancelRes = store.requestCancel(new CancelRequest(runKey, "op-c-uc", "ops", "cancel after unknown"));
        Assertions.assertEquals(RunState.OUTCOME_UNKNOWN, cancelRes.state());
        Assertions.assertTrue(cancelRes.newlyRequested());
        Assertions.assertFalse(cancelRes.terminal());

        ToolResult confirmed = ToolResult.text("confirmed");
        ToolIntent resolvedIntent = copyIntent(intent, ToolIntentState.SUCCEEDED, 1, fence.generation(), confirmed, "ops", "verified ledger");
        RunTransitionRules.OutcomeResolutionPlan plan = RunTransitionRules.planOutcomeResolution(
                store.findRun(runKey).orElseThrow(), List.of(resolvedIntent), OutcomeDisposition.CONFIRM_SUCCEEDED);
        Assertions.assertEquals(RunState.CANCEL_REQUESTED, plan.targetState());
        Assertions.assertEquals(ExecutionPhase.FINALIZE_RUN, plan.nextPhase());

        OutcomeResolutionRequest req = resolution(runKey, "b-uc", 0, unkRun.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "ops", "verified ledger", "op-res-uc", confirmed);
        CommitResult afterResolve = store.commit(new RunCommit.ResolveUnknownOutcome(
                runKey, unkRun.run().revision(), "e-1", new ExecutionFence("ops", 0L, T0),
                req, resolvedIntent, plan.targetState(), plan.nextPhase(),
                checkpoint(runKey, unkRun.run().revision() + 1L, plan.nextPhase(), "e-1", "b-uc", running.run().profile()),
                List.of(draft("tool.outcome_resolved", "e-1"))));
        Assertions.assertEquals(RunState.CANCEL_REQUESTED, afterResolve.run().state());
        Assertions.assertEquals(ExecutionPhase.FINALIZE_RUN, afterResolve.run().phase());
        Assertions.assertTrue(afterResolve.run().isCancelRequested());
        Assertions.assertEquals("op-c-uc", afterResolve.run().cancellation().operationKey());
        Assertions.assertNull(afterResolve.run().fence());
        Assertions.assertEquals(ToolIntentState.SUCCEEDED, store.findIntents(runKey, "b-uc").getFirst().state());

        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        ExecutionFence cleanupFence = store.claim(runKey, "owner-cleanup", now, now.plusSeconds(300L)).orElseThrow();
        CommitResult finished = finishRun(store, afterResolve, cleanupFence, EntryBatch.of(List.of()), "e-1", RunState.CANCELLED);
        Assertions.assertEquals(RunState.CANCELLED, finished.run().state());
        Assertions.assertNull(finished.session().activeRunId());
        Assertions.assertTrue(store.findCheckpoint(runKey).isEmpty());
        Assertions.assertEquals("op-c-uc", finished.run().cancellation().operationKey());
    }

    /**
     * Verifies {@code admitChildRun} rejects a {@code RUNNING} parent carrying a durable
     * {@code CancellationIntent} without creating any child session or run record (P1-04).
     */
    @Test
    void admitChildRunRejectsCancelledRunningParent() {
        SessionKey parentKey = SessionKey.of("s-parent-cancel");
        RunKey parentRun = RunKey.of(parentKey, "r-parent-cancel");
        ExecutionFence parentFence = liveFence("owner-1", 1L, 300L);
        CommitResult parentStarted = startRunning(store, parentKey, "Parent Cancel", parentRun, "p-1", "delegate", parentFence, "op-pc-1");

        CancelResult cancelled = store.requestCancel(new CancelRequest(parentRun, "op-pc-stop", "alice", "stop parent"));
        Assertions.assertEquals(RunState.RUNNING, cancelled.state());
        Assertions.assertTrue(store.findRun(parentRun).orElseThrow().isCancelRequested());

        SessionKey childKey = SessionKey.of("s-child-rejected");
        ChildRunAdmission admission = prepareChildAdmission(
                parentRun, parentStarted.run().profile(), 2, childKey,
                "r-child-rejected", "op-child-rejected", "fp-child-rejected", parentFence);
        Assertions.assertThrows(SessionConflictException.class, () -> store.admitChildRun(admission));
        Assertions.assertTrue(store.findChildren(parentRun).isEmpty());
        Assertions.assertTrue(store.find(childKey).isEmpty());
    }

    /**
     * Verifies {@code requestCancel} appends canonical {@code run.cancel_requested} and
     * {@code run.cancelled} journal events across live leased and unowned convergence paths (P1-07C).
     */
    @Test
    void requestCancelAppendsCanonicalJournalEvents() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        ExecutionFence liveFence = new ExecutionFence("owner-live", 1L, now.plusSeconds(300L));

        SessionKey liveSession = new SessionKey("t-cancel-ev", "u-1", "s-live-ev");
        RunKey liveRun = RunKey.of(liveSession, "r-live-ev");
        startRunning(store, liveSession, "Live Cancel Event", liveRun, "e-live", "run", liveFence, "op-live-ev");
        store.requestCancel(new CancelRequest(liveRun, "op-c-live", "alice", "stop live"));
        store.requestCancel(new CancelRequest(liveRun, "op-c-live-dup", "bob", "duplicate"));
        assertSingleCancelEvent(liveRun, RunTransitionRules.EVENT_RUN_CANCEL_REQUESTED, "op-c-live", "alice", "stop live", RunState.RUNNING);

        SessionKey accSession = new SessionKey("t-cancel-ev", "u-1", "s-acc-ev");
        RunKey accRun = RunKey.of(accSession, "r-acc-ev");
        createAndStart(store, accSession, "Accepted Cancel Event", accRun, "e-acc", "wait",
                new ExecutionFence("dead-owner", 1L, now.minusSeconds(10L)), "op-acc-ev");
        Assertions.assertTrue(store.requestCancel(new CancelRequest(accRun, "op-c-acc", "bob", "never started")).terminal());
        assertSingleCancelEvent(accRun, RunTransitionRules.EVENT_RUN_CANCELLED, "op-c-acc", "bob", "never started", RunState.CANCELLED);

        SessionKey suspSession = new SessionKey("t-cancel-ev", "u-1", "s-susp-ev");
        RunKey suspRun = RunKey.of(suspSession, "r-susp-ev");
        CommitResult suspRunning = startRunning(store, suspSession, "Suspended Cancel Event", suspRun, "e-susp", "approve", liveFence, "op-susp-ev");
        ToolIntent intent = preparedIntent(suspRun, "b-susp-ev", 0, "tc-sev", "refund_order", "fp-sev", ReplayPolicy.NEVER, "ek-sev-0", liveFence.generation());
        prepareBatch(store, suspRunning, liveFence, List.of(intent),
                openBatch("b-susp-ev", suspRun, List.of(approvalItem("item-sev", 0, intent.intentId(), "tc-sev", now.plusSeconds(300L)))),
                RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS, "b-susp-ev", List.of());
        Assertions.assertTrue(store.requestCancel(new CancelRequest(suspRun, "op-c-susp", "carol", "abort wait")).terminal());
        assertSingleCancelEvent(suspRun, RunTransitionRules.EVENT_RUN_CANCELLED, "op-c-susp", "carol", "abort wait", RunState.CANCELLED);
    }

    /**
     * Verifies {@code purgeArchivedSessionsBefore} skips protected oldest candidates without
     * starving newer eligible sessions when {@code batchSize == 1}, and treats children archived
     * at or after {@code cutoff} as protective across all stores (P1-13).
     */
    @Test
    void purgeArchivedSessionsBeforeSkipsProtectedOldestWithoutStarvation() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant oldestArchived = now.minusSeconds(7200L);
        Instant newerArchived = now.minusSeconds(3600L);
        Instant cutoff = now.minusSeconds(600L);
        ExecutionFence live = new ExecutionFence("owner-1", 1L, now.plusSeconds(300L));

        SessionKey postCutoffParent = new SessionKey("t-ret-ns", "u-1", "s-parent-post");
        SessionKey postCutoffChild = createCompletedParentChild(
                postCutoffParent, "post-cutoff parent", "r-parent-post", "op-parent-post",
                new SessionKey("t-ret-ns", "u-1", "s-child-post"), "r-child-post", "op-child-post", "fp-child-post", live);
        store.archive(postCutoffChild, cutoff.plusSeconds(60L));
        store.archive(postCutoffParent, oldestArchived);

        SessionKey eligible = new SessionKey("t-ret-ns", "u-1", "s-eligible-newer");
        CommitResult eligibleStarted = createAndStart(store, eligible, "eligible newer", RunKey.of(eligible, "r-el-newer"), "e-el", "el", live, "op-el-newer");
        finishRun(store, eligibleStarted, live, EntryBatch.of(List.of()), "e-el", RunState.COMPLETED);
        store.archive(eligible, newerArchived);

        RetentionBatchResult firstPass = store.purgeArchivedSessionsBefore(cutoff, 1);
        Assertions.assertEquals(1, firstPass.purged());
        Assertions.assertTrue(firstPass.skipped() >= 1);
        Assertions.assertTrue(firstPass.inspected() >= 2);
        Assertions.assertTrue(store.find(eligible).isEmpty());
        Assertions.assertTrue(store.find(postCutoffParent).isPresent());
        Assertions.assertTrue(store.find(postCutoffChild).isPresent());

        SessionKey boundaryParent = new SessionKey("t-ret-ns", "u-1", "s-parent-eq");
        SessionKey boundaryChild = createCompletedParentChild(
                boundaryParent, "boundary parent", "r-parent-eq", "op-parent-eq",
                new SessionKey("t-ret-ns", "u-1", "s-child-eq"), "r-child-eq", "op-child-eq", "fp-child-eq", live);
        store.archive(boundaryChild, cutoff);
        store.archive(boundaryParent, oldestArchived.plusSeconds(60L));

        RetentionBatchResult secondPass = store.purgeArchivedSessionsBefore(cutoff, 1);
        Assertions.assertEquals(0, secondPass.purged());
        Assertions.assertTrue(secondPass.skipped() >= 2);
        Assertions.assertTrue(store.find(postCutoffParent).isPresent());
        Assertions.assertTrue(store.find(boundaryParent).isPresent());
        Assertions.assertTrue(store.find(boundaryChild).isPresent());
    }

    /**
     * Verifies {@link RunCommit.CommitToolIntentResult} persists raw {@code result} and bounded
     * {@code projectedResult} separately, preserves legacy 9-argument commits without a projected
     * result, and round-trips both fields through {@link StoreRecordCodec} (P2-03).
     */
    @Test
    void commitToolIntentResultPreservesRawAndProjectedSeparatelyAndSupportsLegacyEnvelope() {
        SessionKey key = SessionKey.of("s-projected-result");
        RunKey runKey = RunKey.of(key, "r-projected-result");
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        CommitResult callModel = startRunning(store, key, "Projected Result", runKey, "e-1", "run tools", fence, "op-proj");
        CommitResult prepareTools = advance(store, callModel, fence, ExecutionPhase.PREPARE_TOOLS, RunState.RUNNING);

        String batchId = "b-proj";
        ToolIntent prepared0 = preparedIntent(runKey, batchId, 0, "tc-proj-0", "fetch_receipt", "fp-proj-0", ReplayPolicy.SAFE, "ek-proj-0", fence.generation());
        ToolIntent prepared1 = preparedIntent(runKey, batchId, 1, "tc-proj-1", "legacy_tool", "fp-proj-1", ReplayPolicy.SAFE, "ek-proj-1", fence.generation());
        CommitResult step = prepareBatch(store, prepareTools, fence, List.of(prepared0, prepared1), null,
                RunState.RUNNING, ExecutionPhase.EXECUTE_TOOLS, batchId, List.of());
        step = recordRunning(store, step, fence, batchId, 0, 1, List.of());
        step = recordRunning(store, step, fence, batchId, 1, 1, List.of());

        String privateMarker = "PRIVATE_RECEIPT_MARKER_XYZ";
        String safeDiagnostic = "projected-safe-diagnostic";
        String legacyText = "legacy-result";
        step = commitIntentResult(store, step, fence, batchId, 0, ToolIntentState.SUCCEEDED,
                ToolResult.text(privateMarker), List.of(), ToolResult.text(safeDiagnostic));
        commitIntentResult(store, step, fence, batchId, 1, ToolIntentState.SUCCEEDED,
                ToolResult.text(legacyText), List.of(), null);

        List<ToolIntent> allIntents = store.findAllIntents(runKey);
        Assertions.assertEquals(2, allIntents.size());
        ToolIntent intent0 = allIntents.stream().filter(i -> i.callIndex() == 0).findFirst().orElseThrow();
        ToolIntent intent1 = allIntents.stream().filter(i -> i.callIndex() == 1).findFirst().orElseThrow();

        Assertions.assertEquals(privateMarker, intent0.result().text());
        Assertions.assertNotNull(intent0.projectedResult());
        Assertions.assertEquals(safeDiagnostic, intent0.projectedResult().text());
        Assertions.assertFalse(intent0.projectedResult().text().contains(privateMarker));
        Assertions.assertEquals(safeDiagnostic, intent0.effectiveProjectedResult().text());
        Assertions.assertEquals(legacyText, intent1.result().text());
        Assertions.assertNull(intent1.projectedResult());
        Assertions.assertEquals(legacyText, intent1.effectiveProjectedResult().text());

        ToolIntent decoded0 = StoreRecordCodec.toolIntentFromJson(StoreRecordCodec.toolIntentToJson(intent0));
        Assertions.assertEquals(intent0.result(), decoded0.result());
        Assertions.assertEquals(intent0.projectedResult(), decoded0.projectedResult());
        Assertions.assertEquals(privateMarker, decoded0.result().text());
        Assertions.assertNotNull(decoded0.projectedResult());
        Assertions.assertEquals(safeDiagnostic, decoded0.projectedResult().text());
    }

    /**
     * Verifies entryless runs (empty initial batch and {@code firstEntryId == null}) preserve
     * accounting across {@code start} and {@code FinishRun} both when finishing without entries and
     * when committing a single terminal entry (P1-A).
     */
    @Test
    void startAndFinishEntrylessRunPreservesAccountingAndNullFirstEntryId() {
        RunAccounting settled = RunAccounting.ZERO.withConsumed(1, 0, new Usage(120L, 30L, 0L, 0L, 0L, 150L));
        RunAccounting initialUnknown = RunAccounting.ZERO.withUnknownUsage();

        CommitResult emptyFinished = runEntrylessScenario(
                "s-entryless-empty", "Entryless Empty", "r-entryless-empty", "op-entryless-empty",
                "fp-entryless-empty", initialUnknown, settled, null);
        Assertions.assertNull(emptyFinished.run().firstEntryId());
        Assertions.assertNull(emptyFinished.run().finalEntryId());
        Assertions.assertEquals(settled, emptyFinished.run().accounting());
        StoredRun emptyLoaded = store.findRun(emptyFinished.run().key()).orElseThrow();
        Assertions.assertNull(emptyLoaded.firstEntryId());
        Assertions.assertNull(emptyLoaded.finalEntryId());
        Assertions.assertEquals(settled, emptyLoaded.accounting());

        CommitResult singleFinished = runEntrylessScenario(
                "s-entryless-single", "Entryless Single", "r-entryless-single", "op-entryless-single",
                "fp-entryless-single", initialUnknown, settled, "e-entryless-1");
        Assertions.assertEquals("e-entryless-1", singleFinished.run().firstEntryId());
        Assertions.assertEquals("e-entryless-1", singleFinished.run().finalEntryId());
        Assertions.assertEquals(settled, singleFinished.run().accounting());
        StoredRun singleLoaded = store.findRun(singleFinished.run().key()).orElseThrow();
        Assertions.assertEquals("e-entryless-1", singleLoaded.firstEntryId());
        Assertions.assertEquals("e-entryless-1", singleLoaded.finalEntryId());
        Assertions.assertEquals(settled, singleLoaded.accounting());
    }

    /** Verifies {@code findOpenByKind} pagination, filtering, and tenant isolation. */
    @Test
    void findOpenByKindPaginatesFiltersAndIsolatesTenants() {
        ExternalSuspensionStoreContract.verifyFindOpenByKind(store);
    }

    /** Verifies durable {@code RunCommand} FIFO, idempotency, fenced consumption, and reopen. */
    @Test
    void runCommandsPersistFifoIdempotencyAndFencedConsumption() {
        RunCommandStoreContract.verifyRunCommandPersistence(store, this::reopenStore);
    }

    /** Verifies {@code EXTERNAL_CALL} suspensions and {@code PAUSED} run lifecycle. */
    @Test
    void externalCallLifecycleAndPausedRunStateTransitions() {
        ExternalSuspensionStoreContract.verifyExternalCallAndPausedLifecycle(store, this::reopenStore);
    }

    private void assertSingleCancelEvent(
            RunKey runKey, String eventType, String opKey, String actor, String reason, RunState state) {
        List<JournalEvent> events = store.readAfter(runKey, 0L, 100).stream()
                .filter(event -> eventType.equals(event.eventType()))
                .toList();
        Assertions.assertEquals(1, events.size());
        Assertions.assertEquals(opKey, JsonMaps.getString(events.getFirst().payload(), "operationKey"));
        Assertions.assertEquals(actor, JsonMaps.getString(events.getFirst().payload(), "actor"));
        Assertions.assertEquals(reason, JsonMaps.getString(events.getFirst().payload(), "reason"));
        Assertions.assertEquals(state.name(), JsonMaps.getString(events.getFirst().payload(), "state"));
    }

    private SessionKey createCompletedParentChild(
            SessionKey parentKey, String title, String parentRunId, String parentOp,
            SessionKey childKey, String childRunId, String childOp, String childFp, ExecutionFence fence) {
        CommitResult parentStarted = createAndStart(store, parentKey, title, RunKey.of(parentKey, parentRunId), "p-1", "par", fence, parentOp);
        CommitResult childStarted = store.admitChildRun(prepareChildAdmission(
                parentStarted.run().key(), parentStarted.run().profile(), 2, childKey, childRunId, childOp, childFp, fence)).orElseThrow();
        finishRun(store, childStarted, fence, EntryBatch.of(List.of()), childStarted.session().tipEntryId(), RunState.COMPLETED);
        finishRun(store, parentStarted, fence, EntryBatch.of(List.of()), "p-1", RunState.COMPLETED);
        return childStarted.session().key();
    }

    private CommitResult runEntrylessScenario(
            String sessionId, String title, String runId, String opKey, String fp,
            RunAccounting initialAccounting, RunAccounting settledAccounting, String terminalEntryId) {
        SessionKey key = SessionKey.of(sessionId);
        store.create(key, title, Map.of());
        RunKey runKey = RunKey.of(key, runId);
        ExecutionFence fence = liveFence("owner-1", 1L, 300L);
        RunProfileSnapshot profile = profileSnapshot(key);
        StoredRun initialRun = storedRun(
                runKey, RunState.RUNNING, ExecutionPhase.FINALIZE_RUN, 0L, fence, null, null,
                profile, initialAccounting, JaErrorCode.RUN_ADMISSION_OUTCOME_UNKNOWN.code(), T0, T0, null);
        CommitResult started = store.start(new StartRunCommand(
                key, 0L, null, EntryBatch.of(List.of()), initialRun,
                checkpoint(runKey, 0L, ExecutionPhase.FINALIZE_RUN, null, profile),
                opKey, fp, fence, List.of(draft("context.compaction_started", null))));
        Assertions.assertNull(started.run().firstEntryId());
        if (terminalEntryId == null) {
            Assertions.assertNull(started.run().finalEntryId());
            Assertions.assertTrue(started.run().accounting().unknownUsagePresent());
        }
        EntryBatch finalBatch = terminalEntryId == null
                ? EntryBatch.of(List.of())
                : EntryBatch.single(userEntry(terminalEntryId, key, null, started.session().version() + 1L, "committed"));
        StoredRun terminal = storedRun(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, started.run().revision() + 1L, null,
                null, null, profile, settledAccounting, null,
                started.run().createdAt(), T0.plusSeconds(5L), T0.plusSeconds(5L));
        return store.commit(new RunCommit.FinishRun(
                runKey, started.run().revision(), null, fence, finalBatch, terminal,
                null, null, null, List.of(draft("context.compaction_ended", terminalEntryId))));
    }
}
