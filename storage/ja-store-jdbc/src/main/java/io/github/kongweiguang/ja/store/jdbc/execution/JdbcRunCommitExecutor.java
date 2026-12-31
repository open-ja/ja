/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.execution;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.BatchClosureValidator;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.store.jdbc.journal.JdbcJournalDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcAttachmentDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcEntryDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcSessionDao;
import io.github.kongweiguang.ja.store.jdbc.suspension.JdbcSuspensionDao;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Coordinates atomic {@link RunCommit} state transitions across the JDBC sub-DAOs inside a
 * caller-owned transaction.
 *
 * <p>Never opens, commits, or rolls back a {@link Connection}; callers must hold the
 * {@code ja_session -> ja_run} lock before invoking {@link #execute}.
 *
 * @author kongweiguang
 */
public final class JdbcRunCommitExecutor {
    private final JdbcSessionDao sessionDao;
    private final JdbcEntryDao entryDao;
    private final JdbcAttachmentDao attachmentDao;
    private final JdbcRunDao runDao;
    private final JdbcCheckpointDao checkpointDao;
    private final JdbcToolIntentDao intentDao;
    private final JdbcSuspensionDao suspensionDao;
    private final JdbcJournalDao journalDao;

    /** Creates an executor wired to all store sub-DAOs. */
    public JdbcRunCommitExecutor(
            JdbcSessionDao sessionDao,
            JdbcEntryDao entryDao,
            JdbcAttachmentDao attachmentDao,
            JdbcRunDao runDao,
            JdbcCheckpointDao checkpointDao,
            JdbcToolIntentDao intentDao,
            JdbcSuspensionDao suspensionDao,
            JdbcJournalDao journalDao) {
        this.sessionDao = Objects.requireNonNull(sessionDao, "sessionDao");
        this.entryDao = Objects.requireNonNull(entryDao, "entryDao");
        this.attachmentDao = Objects.requireNonNull(attachmentDao, "attachmentDao");
        this.runDao = Objects.requireNonNull(runDao, "runDao");
        this.checkpointDao = Objects.requireNonNull(checkpointDao, "checkpointDao");
        this.intentDao = Objects.requireNonNull(intentDao, "intentDao");
        this.suspensionDao = Objects.requireNonNull(suspensionDao, "suspensionDao");
        this.journalDao = Objects.requireNonNull(journalDao, "journalDao");
    }

    /** Validates guards and executes one {@link RunCommit} variant inside the active transaction. */
    public CommitResult execute(
            Connection connection,
            SessionSnapshot session,
            JdbcRunDao.RunRecord record,
            RunCommit commit,
            Instant now,
            boolean forUpdate) throws SQLException {
        StoredRun run = record.run();
        RunKey runKey = commit.runKey();
        // Outcome-resolution replay intentionally precedes terminal, fence, and revision checks
        // so retried operator dispositions remain idempotent even after state advances or ends.
        if (commit instanceof RunCommit.ResolveUnknownOutcome resolve) {
            Optional<CommitResult> replay = checkResolutionReplay(connection, session, run, resolve);
            if (replay.isPresent()) {
                return replay.get();
            }
        }
        if (run.state().isTerminal()) {
            throw new SessionConflictException(
                    session.sessionId(), "Run is already terminal: " + runKey.runId());
        }
        boolean allowRestartDisposition = commit instanceof RunCommit.ResolveUnknownOutcome
                && run.state() == RunState.OUTCOME_UNKNOWN
                && (run.fence() == null || run.fence().isExpiredAt(now));
        if (!allowRestartDisposition) {
            RunTransitionRules.verifyActiveFence(session, run, commit.fence(), now);
        }
        if (commit.expectedRevision() != run.revision()) {
            throw new SessionConflictException(
                    session.sessionId(), commit.expectedRevision(), run.revision());
        }
        RunTransitionRules.verifyTip(session, commit.expectedTipEntryId());
        long nextRevision = Math.addExact(run.revision(), 1L);
        long generation = record.rawGeneration();

        return switch (commit) {
            case RunCommit.AdvancePhase c -> applyAdvancePhase(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.CommitModelResponse c -> applyCommitModelResponse(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.PrepareToolBatch c -> applyPrepareToolBatch(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.RecordToolIntentRunning c -> applyRecordToolIntentRunning(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.CommitToolIntentResult c -> applyCommitToolIntentResult(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.CommitToolBatch c -> applyCommitToolBatch(
                    connection, session, run, generation, c, nextRevision, now, forUpdate);
            case RunCommit.ResolveUnknownOutcome c -> applyResolveUnknownOutcome(
                    connection, session, run, generation, c, nextRevision, now, forUpdate);
            case RunCommit.CommitCompaction c -> applyCommitCompaction(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.PauseRun c -> applyPauseRun(
                    connection, session, run, generation, c, nextRevision, now);
            case RunCommit.ReplaceSuspension c -> applyReplaceSuspension(
                    connection, session, run, generation, c, nextRevision, now, forUpdate);
            case RunCommit.FinishRun c -> applyFinishRun(
                    connection, session, run, generation, c, nextRevision, now, forUpdate);
            default -> throw JaException.internalError(
                    "Unsupported RunCommit variant: " + commit.getClass().getName(), null);
        };
    }

    /** Replays a previously committed operation binding after verifying fingerprint equality. */
    public CommitResult replayOperation(
            Connection connection,
            SessionSnapshot session,
            String operationKey,
            String requestFingerprint,
            JdbcRunDao.OperationBinding binding) throws SQLException {
        if (!binding.requestFingerprint().equals(requestFingerprint)) {
            throw new SessionConflictException(
                    session.sessionId(),
                    "Operation key '" + operationKey
                            + "' was already bound with a different request fingerprint");
        }
        RunKey runKey = new RunKey(session.key(), binding.runId());
        StoredRun run = runDao.findRun(connection, runKey)
                .orElseThrow(() -> new SessionConflictException(
                        session.sessionId(), "Bound run missing for replay: " + binding.runId()));
        RunCheckpoint checkpoint = checkpointDao.find(connection, runKey).orElse(null);
        long watermark = journalDao.highWatermark(connection, runKey);
        return new CommitResult(session, run, checkpoint, watermark, List.of(), true);
    }

    /** Namespaces and hashes a raw resolution operation key for {@code ja_operation}. */
    public static String hashedResolutionOperationKey(String rawOperationKey) {
        return RunTransitionRules.RESOLUTION_OPERATION_PREFIX + JdbcValues.sha256Hex(rawOperationKey);
    }

    /** Returns whether {@code run} is currently eligible for execution-lease claim. */
    public boolean isClaimable(Connection connection, StoredRun run, Instant now)
            throws SQLException {
        if (run.state().isTerminal() || run.state() == RunState.OUTCOME_UNKNOWN) {
            return false;
        }
        if (run.fence() != null && !run.fence().isExpiredAt(now)) {
            return false;
        }
        if (run.state() == RunState.PAUSED) {
            return JdbcRunCommandDao.hasPendingResume(connection, run.key());
        }
        if (run.state() == RunState.SUSPENDED) {
            return suspensionDao.hasClaimableSuspension(connection, run.key());
        }
        return run.state() == RunState.ACCEPTED
                || run.state() == RunState.RUNNING
                || run.state() == RunState.CANCEL_REQUESTED;
    }

    private CommitResult applyAdvancePhase(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.AdvancePhase c, long nextRevision, Instant now) throws SQLException {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.targetPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        if (!c.consumedCommandIds().isEmpty()) {
            JdbcRunCommandDao.markConsumedByIds(connection, run.key(), c.consumedCommandIds(), now);
        }
        RunAccounting accounting = atLeastPriorTools(run, c.checkpoint().accounting());
        RunCheckpoint checkpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        return persistTransition(
                connection, session, run, generation, c.targetState(), c.targetPhase(), nextRevision,
                nextFence, run.firstEntryId(), accounting, run.errorCode(), run.errorMessage(),
                run.completedAt(), checkpoint, c.events(), now);
    }

    private CommitResult applyCommitModelResponse(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.CommitModelResponse c, long nextRevision, Instant now) throws SQLException {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        List<SessionEntry> entries = validateEntries(connection, session, c.entries());
        SessionSnapshot updatedSession = appendEntries(
                connection, session, entries, c.entries(), session.activeRunId(), now);
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        return persistTransition(
                connection, updatedSession, run, generation, c.targetState(), c.nextPhase(),
                nextRevision, nextFence, firstEntryId(run, entries), c.accounting(),
                run.errorCode(), run.errorMessage(), run.completedAt(), c.checkpoint(), c.events(), now);
    }

    private CommitResult applyPrepareToolBatch(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.PrepareToolBatch c, long nextRevision, Instant now) throws SQLException {
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        boolean openingSuspension = c.suspension() != null;
        if (openingSuspension) {
            run.state().transitionTo(RunState.SUSPENDED);
            if (!c.suspension().run().equals(run.key())) {
                throw JaException.invalidArgument("Suspension batch runKey must match commit runKey");
            }
            if (suspensionDao.findOpen(connection, run.key(), false).isPresent()) {
                throw JaException.suspensionConflict(
                        "Run '" + run.runId() + "' already has an open suspension batch");
            }
        } else if (c.targetState() != run.state()) {
            run.state().transitionTo(c.targetState());
        }
        List<SessionEntry> entries = validateEntries(connection, session, c.entries());
        List<ToolIntent> sortedIntents = RunTransitionRules.validateIntentsForRun(run.key(), c.intents());
        RunTransitionRules.verifyPrepareToolBatch(run, c, sortedIntents);
        // Preserves batched 3-round-trip SQL: batch absence, chunked executionKey check, JDBC batch insert.
        if (!sortedIntents.isEmpty()) {
            String batchId = sortedIntents.getFirst().batchId();
            if (intentDao.hasBatch(connection, run.key(), batchId)) {
                throw JaException.invalidArgument(
                        "ToolIntent batch '" + batchId + "' is already prepared for run '" + run.runId() + "'");
            }
            Optional<String> conflictingKey =
                    intentDao.findConflictingExecutionKey(connection, session.key(), sortedIntents);
            if (conflictingKey.isPresent()) {
                throw JaException.invalidArgument("Duplicate tool intent executionKey: " + conflictingKey.get());
            }
        }
        SessionSnapshot updatedSession = appendEntries(
                connection, session, entries, c.entries(), session.activeRunId(), now);
        intentDao.insertBatch(connection, sortedIntents, now);
        if (openingSuspension) {
            suspensionDao.insertBatch(connection, c.suspension(), now);
        }
        return persistTransition(
                connection, updatedSession, run, generation, c.targetState(), c.nextPhase(),
                nextRevision, openingSuspension ? null : run.fence(), firstEntryId(run, entries),
                c.checkpoint().accounting(), run.errorCode(), run.errorMessage(), run.completedAt(),
                c.checkpoint(), c.events(), now);
    }

    /** Records each newly started attempt in durable accounting before its side effect. */
    private CommitResult applyRecordToolIntentRunning(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.RecordToolIntentRunning c, long nextRevision, Instant now) throws SQLException {
        ToolIntent current = requireIntent(connection, run.key(), c.batchId(), c.callIndex());
        RunTransitionRules.verifyToolStartAllowed(run, current);
        if (c.attempt() < current.attempt()) {
            throw JaException.invalidArgument(
                    "Tool intent attempt cannot move backward: " + current.attempt() + " -> " + c.attempt());
        }
        current.state().transitionTo(ToolIntentState.RUNNING);
        boolean newlyCharged = c.chargeToolBudget() && c.attempt() > current.attempt();
        RunAccounting accounting = newlyCharged
                ? run.accounting().withToolCallsAtLeast(Math.addExact(run.accounting().toolCalls(), 1))
                : run.accounting();
        intentDao.upsert(
                connection,
                copyIntent(current, ToolIntentState.RUNNING, c.attempt(), c.fence().generation(),
                        current.result(), current.projectedResult(), current.origin(), now),
                now);
        StoredRun updatedRun = updateRunRow(
                connection, run, generation, run.state(), run.phase(), nextRevision, run.fence(),
                run.firstEntryId(), accounting, run.errorCode(), run.errorMessage(), run.completedAt(), now);
        RunCheckpoint checkpoint = checkpointDao.advanceRevision(
                connection, run.key(), nextRevision, now, accounting);
        return finishCommit(connection, session, updatedRun, checkpoint, c.events(), now);
    }

    private CommitResult applyCommitToolIntentResult(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.CommitToolIntentResult c, long nextRevision, Instant now) throws SQLException {
        ToolIntent current = requireIntent(connection, run.key(), c.batchId(), c.callIndex());
        RunTransitionRules.verifyToolResultCommitAllowed(run, current, c.state());
        intentDao.upsert(
                connection,
                copyIntent(current, c.state(), current.attempt(), c.fence().generation(),
                        c.result(), c.projectedResult(), current.origin(), now),
                now);
        StoredRun updatedRun = updateRunRow(
                connection, run, generation, run.state(), run.phase(), nextRevision, run.fence(),
                run.firstEntryId(), run.accounting(), run.errorCode(), run.errorMessage(), run.completedAt(), now);
        RunCheckpoint checkpoint = checkpointDao.advanceRevision(connection, run.key(), nextRevision, now);
        return finishCommit(connection, session, updatedRun, checkpoint, c.events(), now);
    }

    /** Commits ordered tool results while preserving authoritative audit metadata and tool-call charges. */
    private CommitResult applyCommitToolBatch(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.CommitToolBatch c, long nextRevision, Instant now, boolean forUpdate)
            throws SQLException {
        run.phase().transitionTo(c.nextPhase());
        RunState nextState = c.targetState() != null ? c.targetState() : run.state();
        if (nextState != run.state()) {
            run.state().transitionTo(nextState);
        }
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        List<ToolIntent> sortedIntents = RunTransitionRules.validateIntentsForRun(run.key(), c.intents());
        String batchId = sortedIntents.isEmpty()
                ? (c.consumedSuspensionBatchId() != null
                        ? c.consumedSuspensionBatchId()
                        : (c.checkpoint().batchId() != null ? c.checkpoint().batchId() : "empty"))
                : sortedIntents.getFirst().batchId();
        for (ToolIntent intent : sortedIntents) {
            if (!batchId.equals(intent.batchId())) {
                throw JaException.invalidArgument(
                        "CommitToolBatch intents must share a single batchId: " + batchId);
            }
        }
        BatchClosureValidator.validateCompletion(batchId, sortedIntents, c.toolResultsBatch().entries());
        List<SessionEntry> entries = validateEntries(connection, session, c.toolResultsBatch());
        SuspensionBatch consumedBatch = c.consumedSuspensionBatchId() != null
                ? suspensionDao.prepareConsumeReadyBatch(
                        connection, run.key(), c.consumedSuspensionBatchId(), forUpdate)
                : null;
        List<ToolIntent> mergedIntents = mergeAuthoritativeIntents(connection, run.key(), batchId, sortedIntents);

        SessionSnapshot updatedSession = appendEntries(
                connection, session, entries, c.toolResultsBatch(), session.activeRunId(), now);
        for (ToolIntent intent : mergedIntents) {
            intentDao.upsert(connection, intent, now);
        }
        if (consumedBatch != null) {
            suspensionDao.updateBatch(connection, consumedBatch, now);
        }
        RunAccounting accounting = atLeastPriorTools(run, c.accounting());
        RunCheckpoint nextCheckpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        return persistTransition(
                connection, updatedSession, run, generation, nextState, c.nextPhase(), nextRevision,
                nextState.isBlocked() ? null : run.fence(), run.firstEntryId(), accounting,
                c.errorCode() != null ? c.errorCode() : run.errorCode(),
                c.errorMessage() != null ? c.errorMessage() : run.errorMessage(),
                run.completedAt(), nextCheckpoint, c.events(), now);
    }

    /** Applies operator resolution without overwriting accounting charged before the outcome. */
    private CommitResult applyResolveUnknownOutcome(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.ResolveUnknownOutcome c, long nextRevision, Instant now, boolean forUpdate)
            throws SQLException {
        OutcomeResolutionRequest resolution = c.resolution();
        if (!resolution.run().equals(run.key())) {
            throw JaException.invalidArgument("OutcomeResolutionRequest runKey must match commit runKey");
        }
        if (!c.updatedIntent().run().equals(run.key())) {
            throw JaException.invalidArgument("updatedIntent runKey must match commit runKey");
        }
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());

        ToolIntent current = requireIntent(connection, run.key(), resolution.batchId(), resolution.callIndex());
        RunTransitionRules.verifyResolveUnknownOutcome(run, current, c);
        current.state().transitionTo(c.updatedIntent().state());
        List<ToolIntent> batchIntents = intentDao.findBatch(connection, run.key(), resolution.batchId());
        List<ToolIntent> postResolution = new ArrayList<>(batchIntents.size());
        for (ToolIntent item : batchIntents) {
            postResolution.add(item.callIndex() == resolution.callIndex() ? c.updatedIntent() : item);
        }
        RunTransitionRules.verifyNoRemainingOutcomeUnknownForResume(run, postResolution, c.targetState());
        if (intentDao.isExecutionKeyOwnedByOther(connection, c.updatedIntent())) {
            throw JaException.invalidArgument(
                    "Duplicate tool intent executionKey: " + c.updatedIntent().executionKey());
        }
        intentDao.upsert(connection, c.updatedIntent(), now);
        runDao.insertOperation(
                connection, session.key(), hashedResolutionOperationKey(resolution.operationKey()),
                RunTransitionRules.resolutionFingerprint(resolution), run.runId(), now);

        boolean terminal = c.targetState().isTerminal();
        if (terminal) {
            suspensionDao.cancelAllOpen(connection, run.key(), resolution.actor(), now, forUpdate);
        }
        RunAccounting accounting = atLeastPriorTools(run, c.checkpoint().accounting());
        RunCheckpoint resolvedCheckpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        // Always release the fence on manual resolution so the next worker claims a fresh generation.
        StoredRun updatedRun = updateRunRow(
                connection, run, generation, c.targetState(), c.nextPhase(), nextRevision, null,
                run.firstEntryId(), accounting,
                terminal ? JaErrorCode.RUN_OUTCOME_UNKNOWN.code() : run.errorCode(),
                terminal ? resolution.reason() : run.errorMessage(),
                terminal ? now : run.completedAt(), now);
        SessionSnapshot updatedSession = session;
        RunCheckpoint nextCheckpoint = resolvedCheckpoint;
        if (terminal) {
            checkpointDao.delete(connection, run.key());
            nextCheckpoint = null;
            updatedSession = sessionDao.releaseActiveRunIfMatches(connection, session, run.runId(), now);
        } else {
            checkpointDao.upsert(connection, resolvedCheckpoint, now);
        }
        return finishCommit(connection, updatedSession, updatedRun, nextCheckpoint, c.events(), now);
    }

    private CommitResult applyCommitCompaction(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.CommitCompaction c, long nextRevision, Instant now) throws SQLException {
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        List<SessionEntry> entries = validateEntries(connection, session, c.compactionEntry());
        SessionSnapshot updatedSession = appendEntries(
                connection, session, entries, c.compactionEntry(), session.activeRunId(), now);
        return persistTransition(
                connection, updatedSession, run, generation, run.state(), run.phase(), nextRevision,
                run.fence(), run.firstEntryId(), c.accounting(), run.errorCode(), run.errorMessage(),
                run.completedAt(), c.checkpoint(), c.events(), now);
    }

    /** Atomically pauses a run, releases its lease fence, and consumes triggering {@code PAUSE} commands. */
    private CommitResult applyPauseRun(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.PauseRun c, long nextRevision, Instant now) throws SQLException {
        run.state().transitionTo(RunState.PAUSED);
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        RunAccounting accounting = atLeastPriorTools(run, c.checkpoint().accounting());
        RunCheckpoint checkpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        JdbcRunCommandDao.markConsumedByIds(connection, run.key(), c.commandIds(), now);
        return persistTransition(
                connection, session, run, generation, RunState.PAUSED, checkpoint.phase(),
                nextRevision, null, run.firstEntryId(), accounting, run.errorCode(),
                run.errorMessage(), run.completedAt(), checkpoint, c.events(), now);
    }

    /** Atomically consumes a {@code READY} suspension batch and opens a follow-up {@code OPEN} batch. */
    private CommitResult applyReplaceSuspension(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.ReplaceSuspension c, long nextRevision, Instant now, boolean forUpdate)
            throws SQLException {
        run.state().transitionTo(RunState.SUSPENDED);
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        if (!c.nextSuspension().run().equals(run.key())) {
            throw JaException.invalidArgument("nextSuspension runKey must match commit runKey");
        }
        if (c.nextSuspension().state() != SuspensionState.OPEN) {
            throw JaException.invalidArgument("nextSuspension must be OPEN");
        }
        SuspensionBatch consumed = suspensionDao.prepareConsumeReadyBatch(
                connection, run.key(), c.consumedSuspensionBatchId(), forUpdate);
        Set<String> intentIds = new HashSet<>();
        if (c.checkpoint().batchId() != null) {
            for (ToolIntent intent : intentDao.findBatch(connection, run.key(), c.checkpoint().batchId())) {
                intentIds.add(intent.intentId());
            }
        }
        // Validate every non-null intentId even when checkpoint.batchId() is null.
        for (SuspensionItem item : c.nextSuspension().items()) {
            if (item.intentId() != null && !intentIds.contains(item.intentId())) {
                throw JaException.invalidArgument(
                        "Suspension item '" + item.itemId() + "' references missing intentId '"
                                + item.intentId() + "'");
            }
        }
        suspensionDao.updateBatch(connection, consumed, now);
        suspensionDao.insertBatch(connection, c.nextSuspension(), now);
        RunAccounting accounting = atLeastPriorTools(run, c.checkpoint().accounting());
        RunCheckpoint checkpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        return persistTransition(
                connection, session, run, generation, RunState.SUSPENDED, checkpoint.phase(),
                nextRevision, null, run.firstEntryId(), accounting, run.errorCode(),
                run.errorMessage(), run.completedAt(), checkpoint, c.events(), now);
    }

    /** Finishes a run while preserving tool calls charged by prior durable intent transitions. */
    private CommitResult applyFinishRun(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunCommit.FinishRun c, long nextRevision, Instant now, boolean forUpdate)
            throws SQLException {
        StoredRun requested = c.terminalRun();
        if (!requested.state().isTerminal()) {
            throw JaException.invalidArgument("FinishRun requires a terminal target run state");
        }
        run.state().transitionTo(requested.state());
        if (requested.state() == RunState.COMPLETED
                && JdbcRunCommandDao.hasPendingSteerOrFollowUp(connection, run.key())) {
            throw new SessionConflictException(
                    session.sessionId(), RunTransitionRules.PENDING_COMMANDS_CONFLICT_PREFIX + run.runId());
        }
        RunCheckpoint activeCheckpoint = checkpointDao.find(connection, run.key()).orElse(null);
        if (activeCheckpoint != null && activeCheckpoint.batchId() != null) {
            RunTransitionRules.verifyNoUnresolvedInFlightIntents(
                    run, activeCheckpoint, intentDao.findBatch(connection, run.key(), activeCheckpoint.batchId()));
        }
        List<SessionEntry> entries = validateEntries(connection, session, c.finalBatch());
        String nextActiveRunId = run.runId().equals(session.activeRunId()) ? null : session.activeRunId();
        SessionSnapshot updatedSession = appendEntries(
                connection, session, entries, c.finalBatch(), nextActiveRunId, now);
        suspensionDao.cancelAllOpen(connection, run.key(), null, now, forUpdate);

        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (requested.firstEntryId() != null
                        ? requested.firstEntryId()
                        : (entries.isEmpty() ? null : entries.getFirst().id()));
        String finalEntryId = requested.finalEntryId() != null
                ? requested.finalEntryId()
                : (entries.isEmpty() ? run.finalEntryId() : entries.getLast().id());
        StoredRun terminalRun = new StoredRun(
                run.key(), requested.state(), ExecutionPhase.FINALIZE_RUN, nextRevision, null,
                firstEntryId, finalEntryId, requested.profile(),
                atLeastPriorTools(run, requested.accounting()),
                requested.outputContractId(), requested.outputContractFingerprint(),
                requested.parentSessionId(), requested.parentRunId(), requested.subrunDepth(),
                c.errorCode() != null ? c.errorCode() : requested.errorCode(),
                c.errorMessage() != null ? c.errorMessage() : requested.errorMessage(),
                c.terminalResultJson() != null ? c.terminalResultJson() : requested.terminalResultJson(),
                run.createdAt(), now,
                requested.completedAt() != null ? requested.completedAt() : now,
                RunTransitionRules.preserveCancellation(run.cancellation(), requested.cancellation()));
        runDao.updateRun(connection, terminalRun, generation);
        checkpointDao.delete(connection, run.key());
        return finishCommit(connection, updatedSession, terminalRun, null, c.events(), now);
    }

    private Optional<CommitResult> checkResolutionReplay(
            Connection connection, SessionSnapshot session, StoredRun run,
            RunCommit.ResolveUnknownOutcome c) throws SQLException {
        OutcomeResolutionRequest resolution = c.resolution();
        if (!resolution.run().equals(run.key())) {
            throw JaException.invalidArgument("OutcomeResolutionRequest runKey must match commit runKey");
        }
        String namespacedKey = hashedResolutionOperationKey(resolution.operationKey());
        String fingerprint = RunTransitionRules.resolutionFingerprint(resolution);
        Optional<JdbcRunDao.OperationBinding> existing =
                runDao.findOperation(connection, session.key(), namespacedKey);
        if (existing.isEmpty()) {
            return Optional.empty();
        }
        if (!existing.get().runId().equals(run.runId())
                || !existing.get().requestFingerprint().equals(fingerprint)) {
            throw new SessionConflictException(
                    session.sessionId(),
                    "Resolution operationKey '" + resolution.operationKey()
                            + "' was already used with a different disposition");
        }
        RunCheckpoint currentCheckpoint = checkpointDao.find(connection, run.key()).orElse(null);
        long watermark = journalDao.highWatermark(connection, run.key());
        return Optional.of(new CommitResult(session, run, currentCheckpoint, watermark, List.of(), true));
    }

    private List<ToolIntent> mergeAuthoritativeIntents(
            Connection connection, RunKey runKey, String batchId, List<ToolIntent> sortedIntents)
            throws SQLException {
        if (sortedIntents.isEmpty()) {
            return sortedIntents;
        }
        List<ToolIntent> existingBatch = intentDao.findBatch(connection, runKey, batchId);
        Map<Integer, ToolIntent> existingByIndex = new HashMap<>(existingBatch.size());
        for (ToolIntent existing : existingBatch) {
            existingByIndex.put(existing.callIndex(), existing);
        }
        List<ToolIntent> merged = new ArrayList<>(sortedIntents.size());
        for (ToolIntent incoming : sortedIntents) {
            ToolIntent existing = existingByIndex.get(incoming.callIndex());
            ToolIntent preserved = RunTransitionRules.preserveAuthoritativeAudit(existing, incoming);
            // Guard against dropping non-local ToolOrigin when rebuilding merged audit metadata.
            ToolOrigin origin = existing != null ? existing.origin() : incoming.origin();
            if (!Objects.equals(preserved.origin(), origin)) {
                preserved = copyIntent(
                        preserved, preserved.state(), preserved.attempt(), preserved.generation(),
                        preserved.result(), preserved.projectedResult(), origin, preserved.updatedAt());
            }
            merged.add(preserved);
        }
        return List.copyOf(merged);
    }

    private ToolIntent requireIntent(Connection connection, RunKey runKey, String batchId, int callIndex)
            throws SQLException {
        return intentDao.findOne(connection, runKey, batchId, callIndex)
                .orElseThrow(() -> JaException.invalidArgument(
                        "Unknown tool intent callIndex " + callIndex + " in batch " + batchId));
    }

    private List<SessionEntry> validateEntries(
            Connection connection, SessionSnapshot session, EntryBatch batch) throws SQLException {
        return entryDao.validateEntries(
                connection, session, session.version(), session.tipEntryId(), batch.entries());
    }

    private SessionSnapshot appendEntries(
            Connection connection, SessionSnapshot session, List<SessionEntry> entries,
            EntryBatch batch, String nextActiveRunId, Instant now) throws SQLException {
        entryDao.insertEntries(connection, session.key(), entries);
        attachmentDao.validateAndInsert(connection, session.key(), entries, batch.attachments(), now);
        SessionSnapshot updated = JdbcSessionDao.applyEntriesAndSlot(session, entries, nextActiveRunId, now);
        if (!updated.equals(session)) {
            sessionDao.updateHeader(connection, updated);
        }
        return updated;
    }

    private CommitResult persistTransition(
            Connection connection, SessionSnapshot session, StoredRun run, long generation,
            RunState nextState, ExecutionPhase nextPhase, long nextRevision, ExecutionFence nextFence,
            String firstEntryId, RunAccounting accounting, String errorCode, String errorMessage,
            Instant completedAt, RunCheckpoint checkpoint, List<JournalEventDraft> events, Instant now)
            throws SQLException {
        StoredRun updatedRun = updateRunRow(
                connection, run, generation, nextState, nextPhase, nextRevision, nextFence,
                firstEntryId, accounting, errorCode, errorMessage, completedAt, now);
        checkpointDao.upsert(connection, checkpoint, now);
        return finishCommit(connection, session, updatedRun, checkpoint, events, now);
    }

    private StoredRun updateRunRow(
            Connection connection, StoredRun run, long generation, RunState nextState,
            ExecutionPhase nextPhase, long nextRevision, ExecutionFence nextFence,
            String firstEntryId, RunAccounting accounting, String errorCode, String errorMessage,
            Instant completedAt, Instant now) throws SQLException {
        StoredRun updated = JdbcRunDao.copyRun(
                run, nextState, nextPhase, nextRevision, nextFence, firstEntryId, run.finalEntryId(),
                accounting, errorCode, errorMessage, run.terminalResultJson(), now, completedAt);
        runDao.updateRun(connection, updated, generation);
        return updated;
    }

    private CommitResult finishCommit(
            Connection connection, SessionSnapshot session, StoredRun run, RunCheckpoint checkpoint,
            List<JournalEventDraft> events, Instant now) throws SQLException {
        JdbcJournalDao.AppendResult journal = journalDao.append(connection, run.key(), events, now);
        return new CommitResult(session, run, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    private static RunAccounting atLeastPriorTools(StoredRun run, RunAccounting incoming) {
        return incoming.withToolCallsAtLeast(run.accounting().toolCalls());
    }

    private static String firstEntryId(StoredRun run, List<SessionEntry> entries) {
        return run.firstEntryId() != null
                ? run.firstEntryId()
                : (entries.isEmpty() ? null : entries.getFirst().id());
    }

    private static ToolIntent copyIntent(
            ToolIntent base, ToolIntentState state, int attempt, long generation,
            ToolResult result, ToolResult projectedResult, ToolOrigin origin, Instant updatedAt) {
        return new ToolIntent(
                base.run(), base.batchId(), base.callIndex(), base.toolCallId(), base.toolName(),
                base.arguments(), base.toolFingerprint(), base.replayPolicy(), base.executionKey(),
                state, attempt, generation, result, base.resolutionActor(), base.resolutionReason(),
                updatedAt, origin, projectedResult);
    }
}
