/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

/**
 * Cross-store parity and {@link InMemoryAgentStore} incremental scale regression tests covering
 * Wave 5 fixes: {@code BigDecimal} scale preservation, cross-batch {@code ReplaceSuspension}
 * intent validation, and {@code FinishRun} guard ordering parity.
 *
 * @author kongweiguang
 */
class Wave5CrossStoreParityTest {
    private static final Instant T0 = Instant.parse("2026-12-31T06:00:00Z");
    private static final Clock CLOCK = Clock.fixed(T0, ZoneOffset.UTC);
    private static final ExecutionFence FENCE =
            new ExecutionFence("worker-1", 1L, T0.plusSeconds(120L));

    /**
     * Verifies {@link InMemoryAgentStore} restores exact {@link BigDecimal} scale after removing a
     * higher-scale contributor, including negative-scale and last-contributor cleanup cases.
     */
    @Test
    void inMemoryBigDecimalScaleParityAfterAddingAndDeletingHigherScaleSession() {
        InMemoryAgentStore store = new InMemoryAgentStore(CLOCK);

        SessionKey scale2 = createAndFinishWithCost(store, "s-scale2", "r-scale2", "1.00", "USD");
        RunStateSummary afterScale2 = store.summarizeRunStates();
        assertEquals(new BigDecimal("1.00"), afterScale2.estimatedCostByCurrency().get("USD"));
        assertEquals(2, afterScale2.estimatedCostByCurrency().get("USD").scale());

        SessionKey scale3 = createAndFinishWithCost(store, "s-scale3", "r-scale3", "0.005", "USD");
        RunStateSummary afterScale3 = store.summarizeRunStates();
        assertEquals(new BigDecimal("1.005"), afterScale3.estimatedCostByCurrency().get("USD"));
        assertEquals(3, afterScale3.estimatedCostByCurrency().get("USD").scale());

        store.delete(scale3);
        RunStateSummary afterDeleteScale3 = store.summarizeRunStates();
        BigDecimal restoredUsd = afterDeleteScale3.estimatedCostByCurrency().get("USD");
        assertEquals(new BigDecimal("1.00"), restoredUsd);
        assertEquals(2, restoredUsd.scale());

        // Negative scale must also snap back exactly once the higher-scale contributor leaves.
        SessionKey negScale = createAndFinishWithCost(store, "s-neg", "r-neg", "1E+2", "EUR");
        SessionKey zeroScale = createAndFinishWithCost(store, "s-zero", "r-zero", "50", "EUR");
        assertEquals(new BigDecimal("150"), store.summarizeRunStates().estimatedCostByCurrency().get("EUR"));
        store.delete(zeroScale);
        BigDecimal restoredEur = store.summarizeRunStates().estimatedCostByCurrency().get("EUR");
        assertEquals(new BigDecimal("1E+2"), restoredEur);
        assertEquals(-2, restoredEur.scale());

        store.delete(scale2);
        store.delete(negScale);
        assertTrue(store.summarizeRunStates().estimatedCostByCurrency().isEmpty());
    }

    /** Verifies incremental cost transitions rescale accurately in both directions. */
    @Test
    void inMemoryCostScaleUpdatesCleanlyAcrossRunTransitions() {
        InMemoryAgentStore store = new InMemoryAgentStore(CLOCK);
        CommitResult runA = startRunningWithCost(store, "s-tr-a", "r-tr-a", "1.00", "USD");
        CommitResult runB = startRunningWithCost(store, "s-tr-b", "r-tr-b", "0.005", "USD");

        assertEquals(new BigDecimal("1.005"), store.summarizeRunStates().estimatedCostByCurrency().get("USD"));

        // Lower max scale from 3 -> 2 by updating run B.
        updateCost(store, runB, "0.05", "USD");
        BigDecimal afterShrink = store.summarizeRunStates().estimatedCostByCurrency().get("USD");
        assertEquals(new BigDecimal("1.05"), afterShrink);
        assertEquals(2, afterShrink.scale());

        // Raise max scale from 2 -> 4, then drop back 4 -> 2 via run A.
        runA = updateCost(store, runA, "2.0000", "USD");
        BigDecimal afterGrow = store.summarizeRunStates().estimatedCostByCurrency().get("USD");
        assertEquals(new BigDecimal("2.0500"), afterGrow);
        assertEquals(4, afterGrow.scale());

        updateCost(store, runA, "2.00", "USD");
        BigDecimal afterRevert = store.summarizeRunStates().estimatedCostByCurrency().get("USD");
        assertEquals(new BigDecimal("2.05"), afterRevert);
        assertEquals(2, afterRevert.scale());
    }

    /**
     * Verifies {@code ReplaceSuspension} validates {@code intentId} identically on both
     * {@link InMemoryAgentStore} and {@link JdbcAgentStore} when {@code checkpoint.batchId()} is
     * {@code null}, points to a different batch, or contains colons / non-canonical indices.
     */
    @Test
    void replaceSuspensionValidatesIntentIdAcrossBatchesAndWithNullBatchId() {
        InMemoryAgentStore memory = new InMemoryAgentStore(CLOCK);
        JdbcAgentStore jdbc = newJdbcStore();

        verifyReplaceSuspensionParity(memory, "batch-1", null, "batch-2");
        verifyReplaceSuspensionParity(jdbc, "batch-1", null, "batch-2");

        verifyReplaceSuspensionParity(memory, "batch:colon", "other-batch", "batch:next");
        verifyReplaceSuspensionParity(jdbc, "batch:colon", "other-batch", "batch:next");
    }

    /**
     * Verifies {@code FinishRun(CANCEL_REQUESTED -> COMPLETED)} with a pending {@code STEER}
     * throws the exact same exception class, error code, and message on both stores.
     */
    @Test
    void finishRunGuardOrderingMatchesAcrossMemoryAndJdbc() {
        InMemoryAgentStore memory = new InMemoryAgentStore(CLOCK);
        JdbcAgentStore jdbc = newJdbcStore();

        Throwable memError = triggerCancelRequestedFinishWithPendingSteer(memory, "s-fin-mem", "r-fin-mem");
        Throwable jdbcError = triggerCancelRequestedFinishWithPendingSteer(jdbc, "s-fin-jdbc", "r-fin-jdbc");

        assertEquals(memError.getClass(), jdbcError.getClass());
        JaException memJa = assertInstanceOf(JaException.class, memError);
        JaException jdbcJa = assertInstanceOf(JaException.class, jdbcError);
        assertEquals(JaErrorCode.CLIENT_ERROR, memJa.errorCode());
        assertEquals(memJa.errorCode(), jdbcJa.errorCode());
        assertEquals("Cannot complete run while pending STEER/FOLLOW_UP commands exist: r-fin-mem",
                memJa.getMessage());
        assertEquals("Cannot complete run while pending STEER/FOLLOW_UP commands exist: r-fin-jdbc",
                jdbcJa.getMessage());
    }

    private static void verifyReplaceSuspensionParity(
            AgentStore store, String initialBatchId, String replaceCheckpointBatchId, String nextBatchId) {
        String suffix = initialBatchId.replace(':', '-');
        SessionKey sessionKey = new SessionKey("t-parity", "u-1", "s-rep-" + suffix);
        store.create(sessionKey, "replace-parity", Map.of());
        RunKey runKey = new RunKey(sessionKey, "r-rep-" + suffix);

        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                sessionKey, 0L, null, runKey.runId(), "op-s-" + suffix, "fp-s-" + suffix, FENCE, T0));
        RunCheckpoint cpModel = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
        CommitResult atModel = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), started.session().tipEntryId(), FENCE,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpModel, List.of(), List.of()));
        RunCheckpoint cpPrepare = JdbcV1TestFixtures.checkpoint(
                runKey, 2L, ExecutionPhase.PREPARE_TOOLS, 0, atModel.session().tipEntryId(), null, null);
        CommitResult atPrepare = store.commit(new RunCommit.AdvancePhase(
                runKey, atModel.run().revision(), atModel.session().tipEntryId(), FENCE,
                ExecutionPhase.PREPARE_TOOLS, RunState.RUNNING, cpPrepare, List.of(), List.of()));

        String validIntentId = initialBatchId + ":0";
        String executionKey = "exec-" + suffix + "-0";
        ToolIntent intent = JdbcV1TestFixtures.intent(
                runKey, initialBatchId, 0, "tc-0", "refund_order", executionKey,
                ToolIntentState.PREPARED, 0, FENCE.generation(), null, T0);
        SuspensionItem approvalItem = new SuspensionItem(
                "item-approve",
                0,
                validIntentId,
                new ApprovalRequest("tc-0", "refund_order", JsonObject.empty(), "needs approval"),
                null,
                ItemState.PENDING,
                null,
                null,
                null,
                null);
        SuspensionBatch initialSuspension = new SuspensionBatch(
                initialBatchId, runKey, 0L, SuspensionState.OPEN, List.of(approvalItem), T0, null);
        RunCheckpoint cpSuspended = JdbcV1TestFixtures.checkpoint(
                runKey, 3L, ExecutionPhase.PREPARE_TOOLS, 0,
                atPrepare.session().tipEntryId(), null, initialBatchId);

        CommitResult suspended = store.commit(new RunCommit.PrepareToolBatch(
                runKey,
                atPrepare.run().revision(),
                atPrepare.session().tipEntryId(),
                FENCE,
                EntryBatch.of(List.of()),
                List.of(intent),
                initialSuspension,
                RunState.SUSPENDED,
                ExecutionPhase.PREPARE_TOOLS,
                cpSuspended,
                List.of()));

        store.submit(
                runKey,
                initialBatchId,
                new SuspensionSubmission(
                        "item-approve", 0L, "op-app-" + suffix, "approver", new ApprovalAnswer(true, "ok")),
                T0);
        ExecutionFence resumedFence = store.claim(
                runKey, "worker-2", T0.plusSeconds(1L), T0.plusSeconds(120L)).orElseThrow();
        RunCheckpoint replaceCheckpoint = JdbcV1TestFixtures.checkpoint(
                runKey,
                suspended.run().revision() + 1L,
                ExecutionPhase.EXECUTE_TOOLS,
                0,
                suspended.session().tipEntryId(),
                null,
                replaceCheckpointBatchId);

        // Missing and non-canonical intentId references must fail with INVALID_ARGUMENT.
        for (String badIntentId : List.of("missing:9", initialBatchId + ":01", initialBatchId + ":+0")) {
            SuspensionBatch invalidNext = externalCallBatch(nextBatchId, runKey, badIntentId, executionKey);
            JaException ex = assertThrows(
                    JaException.class,
                    () -> store.commit(new RunCommit.ReplaceSuspension(
                            runKey,
                            suspended.run().revision(),
                            suspended.session().tipEntryId(),
                            resumedFence,
                            initialBatchId,
                            invalidNext,
                            replaceCheckpoint,
                            List.of())));
            assertEquals(JaErrorCode.INVALID_ARGUMENT, ex.errorCode());
        }

        // Valid intentId from the earlier batch succeeds even when checkpoint.batchId() is null or different.
        SuspensionBatch validNext = externalCallBatch(nextBatchId, runKey, validIntentId, executionKey);
        CommitResult replaced = store.commit(new RunCommit.ReplaceSuspension(
                runKey,
                suspended.run().revision(),
                suspended.session().tipEntryId(),
                resumedFence,
                initialBatchId,
                validNext,
                replaceCheckpoint,
                List.of()));
        assertEquals(RunState.SUSPENDED, replaced.run().state());
        assertEquals(
                SuspensionState.CONSUMED,
                store.findBatch(runKey, initialBatchId).orElseThrow().state());
        assertEquals(
                SuspensionState.OPEN,
                store.findBatch(runKey, nextBatchId).orElseThrow().state());
    }

    private static Throwable triggerCancelRequestedFinishWithPendingSteer(
            AgentStore store, String sessionId, String runId) {
        SessionKey sessionKey = new SessionKey("t-fin", "u-1", sessionId);
        store.create(sessionKey, "finish-parity", Map.of());
        RunKey runKey = new RunKey(sessionKey, runId);

        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                sessionKey, 0L, null, runId, "op-start-" + runId, "fp-" + runId, FENCE, T0));
        RunCheckpoint cpModel = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
        CommitResult running = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), started.session().tipEntryId(), FENCE,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpModel, List.of(), List.of()));
        store.enqueueCommand(new RunCommand(
                "cmd-" + runId, runKey, RunCommandKind.STEER, "op-cmd-" + runId,
                UserMessage.text("pending steer"), "node-b", null, T0, null));
        store.requestCancel(new CancelRequest(runKey, "op-cancel-" + runId, "ops", "cancel"));

        StoredRun doneRequest = JdbcV1TestFixtures.run(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN,
                running.run().revision(), null, running.run().firstEntryId(), null, 0, T0);
        Throwable thrown = assertThrows(
                Throwable.class,
                () -> store.commit(new RunCommit.FinishRun(
                        runKey, running.run().revision(), running.session().tipEntryId(),
                        FENCE, EntryBatch.of(List.of()), doneRequest, null, null, null, List.of())));
        assertEquals(RunState.CANCEL_REQUESTED, store.findRun(runKey).orElseThrow().effectiveState());
        assertEquals(1, store.pollPendingCommands(runKey, RunCommandKind.STEER, 10).size());
        return thrown;
    }

    private static SuspensionBatch externalCallBatch(
            String batchId, RunKey runKey, String intentId, String executionKey) {
        SuspensionItem item = new SuspensionItem(
                "item-ext",
                0,
                intentId,
                new ExternalCallRequest(
                        "tc-0", "refund_order", JsonObject.empty(), "remote", executionKey, null),
                null,
                ItemState.PENDING,
                null,
                null,
                null,
                null);
        return new SuspensionBatch(batchId, runKey, 0L, SuspensionState.OPEN, List.of(item), T0, null);
    }

    private static JdbcAgentStore newJdbcStore() {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        return new JdbcAgentStore(ds, new JacksonJsonCodec(), CLOCK);
    }

    private static SessionKey createAndFinishWithCost(
            InMemoryAgentStore store, String sessionId, String runId, String amount, String currency) {
        CommitResult running = startRunningWithCost(store, sessionId, runId, amount, currency);
        RunKey runKey = running.run().key();
        StoredRun done = new StoredRun(
                runKey,
                RunState.COMPLETED,
                ExecutionPhase.FINALIZE_RUN,
                running.run().revision(),
                null,
                running.run().firstEntryId(),
                running.session().tipEntryId(),
                running.run().profile(),
                accountingWithCost(amount, currency),
                null,
                null,
                null,
                null,
                0,
                null,
                null,
                null,
                T0,
                T0,
                T0);
        store.commit(new RunCommit.FinishRun(
                runKey, running.run().revision(), running.session().tipEntryId(),
                FENCE, EntryBatch.of(List.of()), done, null, null, null, List.of()));
        return runKey.sessionKey();
    }

    private static CommitResult startRunningWithCost(
            InMemoryAgentStore store, String sessionId, String runId, String amount, String currency) {
        SessionKey sessionKey = new SessionKey("t-scale", "u-1", sessionId);
        SessionSnapshot session = store.create(sessionKey, sessionId, Map.of());
        RunKey runKey = new RunKey(sessionKey, runId);
        String entryId = "entry-" + runId;
        SessionEntry initEntry = JdbcTestSupport.entry(sessionKey.sessionId(), entryId, null, 1L);
        RunAccounting accounting = accountingWithCost(amount, currency);
        StoredRun initialRun = new StoredRun(
                runKey,
                RunState.RUNNING,
                ExecutionPhase.PREPARE_TURN,
                0L,
                FENCE,
                entryId,
                null,
                JdbcV1TestFixtures.profile(sessionKey),
                accounting,
                null,
                null,
                null,
                null,
                0,
                null,
                null,
                null,
                T0,
                T0,
                null);
        RunCheckpoint checkpoint = checkpointWithAccounting(runKey, 0L, entryId, accounting);
        return store.start(new StartRunCommand(
                sessionKey,
                session.version(),
                session.tipEntryId(),
                EntryBatch.single(initEntry),
                initialRun,
                checkpoint,
                "op-" + runId,
                "fp-" + runId,
                FENCE,
                List.of()));
    }

    private static CommitResult updateCost(
            InMemoryAgentStore store, CommitResult current, String amount, String currency) {
        RunKey runKey = current.run().key();
        RunCheckpoint nextCp = checkpointWithAccounting(
                runKey,
                current.run().revision() + 1L,
                current.session().tipEntryId(),
                accountingWithCost(amount, currency));
        return store.commit(new RunCommit.AdvancePhase(
                runKey,
                current.run().revision(),
                current.session().tipEntryId(),
                FENCE,
                ExecutionPhase.PREPARE_TURN,
                RunState.RUNNING,
                nextCp,
                List.of(),
                List.of()));
    }

    private static RunCheckpoint checkpointWithAccounting(
            RunKey runKey, long revision, String tipEntryId, RunAccounting accounting) {
        return new RunCheckpoint(
                runKey,
                revision,
                ExecutionPhase.PREPARE_TURN,
                0,
                tipEntryId,
                null,
                null,
                JdbcV1TestFixtures.profile(runKey.sessionKey()),
                new TurnSnapshot(0, "att-0", null, null, false, 0, null, false, Set.of()),
                accounting,
                OutputProgress.none(),
                PendingQueues.empty(),
                List.of());
    }

    private static RunAccounting accountingWithCost(String amount, String currency) {
        return new RunAccounting(
                1,
                0,
                new Usage(10, 5, 0, 0, 0, 15),
                Usage.ZERO,
                false,
                1,
                Duration.ofMillis(20L),
                new MoneyAmount(new BigDecimal(amount), currency));
    }
}
