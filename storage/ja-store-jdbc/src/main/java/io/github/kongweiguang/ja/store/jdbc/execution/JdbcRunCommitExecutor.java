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
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.store.jdbc.journal.JdbcJournalDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcAttachmentDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcEntryDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcSessionDao;
import io.github.kongweiguang.ja.store.jdbc.suspension.JdbcSuspensionDao;
import io.github.kongweiguang.ja.agent.store.transition.BatchClosureValidator;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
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
 * {@code ja_session -> ja_run} lock before invoking {@link #execute}. Keeps {@code JdbcAgentStore}
 * focused on transaction lifecycle and lock ordering.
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
            Optional<CommitResult> replay = checkResolutionReplay(
                    connection, session, run, resolve);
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
        return RunTransitionRules.RESOLUTION_OPERATION_PREFIX
                + JdbcValues.sha256Hex(rawOperationKey);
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
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.AdvancePhase c,
            long nextRevision,
            Instant now) throws SQLException {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.targetPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        // Stamp consumed durable commands inside the same transaction as the turn/phase advancement.
        if (!c.consumedCommandIds().isEmpty()) {
            JdbcRunCommandDao.markConsumedByIds(connection, run.key(), c.consumedCommandIds(), now);
        }
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint checkpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                c.targetState(),
                c.targetPhase(),
                nextRevision,
                nextFence,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, checkpoint, now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                session, updatedRun, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    private CommitResult applyCommitModelResponse(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.CommitModelResponse c,
            long nextRevision,
            Instant now) throws SQLException {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        List<SessionEntry> entries = entryDao.validateEntries(
                connection, session, session.version(), session.tipEntryId(), c.entries().entries());
        entryDao.insertEntries(connection, session.key(), entries);
        attachmentDao.validateAndInsert(
                connection, session.key(), entries, c.entries().attachments(), now);
        SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                session, entries, session.activeRunId(), now);
        if (!updatedSession.equals(session)) {
            sessionDao.updateHeader(connection, updatedSession);
        }
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (entries.isEmpty() ? null : entries.getFirst().id());
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                c.targetState(),
                c.nextPhase(),
                nextRevision,
                nextFence,
                firstEntryId,
                run.finalEntryId(),
                c.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, c.checkpoint(), now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                updatedSession, updatedRun, c.checkpoint(), journal.highWatermark(), journal.appendedEvents(), false);
    }

    private CommitResult applyPrepareToolBatch(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.PrepareToolBatch c,
            long nextRevision,
            Instant now) throws SQLException {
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
        List<SessionEntry> entries = entryDao.validateEntries(
                connection, session, session.version(), session.tipEntryId(), c.entries().entries());
        List<ToolIntent> sortedIntents = RunTransitionRules.validateIntentsForRun(run.key(), c.intents());
        RunTransitionRules.verifyPrepareToolBatch(run, c, sortedIntents);
        Set<String> checkedBatchIds = new HashSet<>();
        for (ToolIntent intent : sortedIntents) {
            if (checkedBatchIds.add(intent.batchId())
                    && !intentDao.findBatch(connection, run.key(), intent.batchId()).isEmpty()) {
                throw JaException.invalidArgument(
                        "ToolIntent batch '" + intent.batchId() + "' is already prepared for run '"
                                + run.runId() + "'");
            }
            if (intentDao.isExecutionKeyOwnedByOther(connection, intent)) {
                throw JaException.invalidArgument(
                        "Duplicate tool intent executionKey: " + intent.executionKey());
            }
        }
        entryDao.insertEntries(connection, session.key(), entries);
        attachmentDao.validateAndInsert(
                connection, session.key(), entries, c.entries().attachments(), now);
        SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                session, entries, session.activeRunId(), now);
        if (!updatedSession.equals(session)) {
            sessionDao.updateHeader(connection, updatedSession);
        }
        for (ToolIntent intent : sortedIntents) {
            intentDao.upsert(connection, intent, now);
        }
        if (openingSuspension) {
            suspensionDao.insertBatch(connection, c.suspension(), now);
        }
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (entries.isEmpty() ? null : entries.getFirst().id());
        ExecutionFence retainedFence = openingSuspension ? null : run.fence();
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                c.targetState(),
                c.nextPhase(),
                nextRevision,
                retainedFence,
                firstEntryId,
                run.finalEntryId(),
                c.checkpoint().accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, c.checkpoint(), now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                updatedSession, updatedRun, c.checkpoint(), journal.highWatermark(), journal.appendedEvents(), false);
    }

    /**
     * Records each newly started execution attempt in durable accounting before its side effect.
     *
     * <p>The existing monotonic intent attempt number is the idempotency marker, so retrying the
     * same transition does not charge the tool twice.
     */
    private CommitResult applyRecordToolIntentRunning(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.RecordToolIntentRunning c,
            long nextRevision,
            Instant now) throws SQLException {
        ToolIntent current = intentDao.findOne(connection, run.key(), c.batchId(), c.callIndex())
                .orElseThrow(() -> JaException.invalidArgument(
                        "Unknown tool intent callIndex " + c.callIndex()
                                + " in batch " + c.batchId()));
        RunTransitionRules.verifyToolStartAllowed(run, current);
        if (c.attempt() < current.attempt()) {
            throw JaException.invalidArgument(
                    "Tool intent attempt cannot move backward: " + current.attempt() + " -> " + c.attempt());
        }
        current.state().transitionTo(ToolIntentState.RUNNING);
        boolean newlyChargedAttempt = c.chargeToolBudget() && c.attempt() > current.attempt();
        RunAccounting accounting = newlyChargedAttempt
                ? run.accounting().withToolCallsAtLeast(Math.addExact(run.accounting().toolCalls(), 1))
                : run.accounting();
        ToolIntent updatedIntent = new ToolIntent(
                current.run(),
                current.batchId(),
                current.callIndex(),
                current.toolCallId(),
                current.toolName(),
                current.arguments(),
                current.toolFingerprint(),
                current.replayPolicy(),
                current.executionKey(),
                ToolIntentState.RUNNING,
                c.attempt(),
                c.fence().generation(),
                current.result(),
                current.resolutionActor(),
                current.resolutionReason(),
                now,
                current.origin(),
                current.projectedResult());
        intentDao.upsert(connection, updatedIntent, now);
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                run.state(),
                run.phase(),
                nextRevision,
                run.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        RunCheckpoint checkpoint = checkpointDao.advanceRevision(
                connection, run.key(), nextRevision, now, accounting);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                session, updatedRun, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    private CommitResult applyCommitToolIntentResult(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.CommitToolIntentResult c,
            long nextRevision,
            Instant now) throws SQLException {
        ToolIntent current = intentDao.findOne(connection, run.key(), c.batchId(), c.callIndex())
                .orElseThrow(() -> JaException.invalidArgument(
                        "Unknown tool intent callIndex " + c.callIndex()
                                + " in batch " + c.batchId()));
        RunTransitionRules.verifyToolResultCommitAllowed(run, current, c.state());
        ToolIntent updatedIntent = new ToolIntent(
                current.run(),
                current.batchId(),
                current.callIndex(),
                current.toolCallId(),
                current.toolName(),
                current.arguments(),
                current.toolFingerprint(),
                current.replayPolicy(),
                current.executionKey(),
                c.state(),
                current.attempt(),
                c.fence().generation(),
                c.result(),
                current.resolutionActor(),
                current.resolutionReason(),
                now,
                current.origin(),
                c.projectedResult());
        intentDao.upsert(connection, updatedIntent, now);
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                run.state(),
                run.phase(),
                nextRevision,
                run.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                run.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        RunCheckpoint checkpoint = checkpointDao.advanceRevision(
                connection, run.key(), nextRevision, now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                session, updatedRun, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    /** Commits ordered tool results while preserving every durable tool-call charge. */
    private CommitResult applyCommitToolBatch(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.CommitToolBatch c,
            long nextRevision,
            Instant now,
            boolean forUpdate) throws SQLException {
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
        BatchClosureValidator.validateCompletion(
                batchId, sortedIntents, c.toolResultsBatch().entries());
        List<SessionEntry> entries = entryDao.validateEntries(
                connection,
                session,
                session.version(),
                session.tipEntryId(),
                c.toolResultsBatch().entries());

        SuspensionBatch consumedBatch = c.consumedSuspensionBatchId() != null
                ? suspensionDao.prepareConsumeReadyBatch(
                        connection, run.key(), c.consumedSuspensionBatchId(), forUpdate)
                : null;

        List<ToolIntent> mergedIntents = sortedIntents;
        if (!sortedIntents.isEmpty()) {
            List<ToolIntent> existingBatch = intentDao.findBatch(connection, run.key(), batchId);
            Map<Integer, ToolIntent> existingByIndex = new HashMap<>(existingBatch.size());
            for (ToolIntent existing : existingBatch) {
                existingByIndex.put(existing.callIndex(), existing);
            }
            List<ToolIntent> preserved = new ArrayList<>(sortedIntents.size());
            for (ToolIntent incoming : sortedIntents) {
                ToolIntent existing = existingByIndex.get(incoming.callIndex());
                ToolIntent preservedAudit = RunTransitionRules.preserveAuthoritativeAudit(
                        existing, incoming);
                // Guard against preserveAuthoritativeAudit dropping non-local ToolOrigin when
                // rebuilding an intent snapshot with merged audit metadata.
                ToolOrigin authoritativeOrigin = existing != null
                        ? existing.origin()
                        : incoming.origin();
                if (!Objects.equals(preservedAudit.origin(), authoritativeOrigin)) {
                    preservedAudit = new ToolIntent(
                            preservedAudit.run(),
                            preservedAudit.batchId(),
                            preservedAudit.callIndex(),
                            preservedAudit.toolCallId(),
                            preservedAudit.toolName(),
                            preservedAudit.arguments(),
                            preservedAudit.toolFingerprint(),
                            preservedAudit.replayPolicy(),
                            preservedAudit.executionKey(),
                            preservedAudit.state(),
                            preservedAudit.attempt(),
                            preservedAudit.generation(),
                            preservedAudit.result(),
                            preservedAudit.resolutionActor(),
                            preservedAudit.resolutionReason(),
                            preservedAudit.updatedAt(),
                            authoritativeOrigin,
                            preservedAudit.projectedResult());
                }
                preserved.add(preservedAudit);
            }
            mergedIntents = List.copyOf(preserved);
        }

        entryDao.insertEntries(connection, session.key(), entries);
        attachmentDao.validateAndInsert(
                connection, session.key(), entries, c.toolResultsBatch().attachments(), now);
        SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                session, entries, session.activeRunId(), now);
        if (!updatedSession.equals(session)) {
            sessionDao.updateHeader(connection, updatedSession);
        }
        for (ToolIntent intent : mergedIntents) {
            intentDao.upsert(connection, intent, now);
        }
        if (consumedBatch != null) {
            suspensionDao.updateBatch(connection, consumedBatch, now);
        }
        RunAccounting accounting = c.accounting().withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint nextCheckpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        ExecutionFence nextFence = nextState.isBlocked() ? null : run.fence();
        String nextErrorCode = c.errorCode() != null ? c.errorCode() : run.errorCode();
        String nextErrorMessage = c.errorMessage() != null ? c.errorMessage() : run.errorMessage();
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                nextState,
                c.nextPhase(),
                nextRevision,
                nextFence,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                nextErrorCode,
                nextErrorMessage,
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, nextCheckpoint, now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                updatedSession, updatedRun, nextCheckpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    /** Applies operator resolution without overwriting accounting charged before the outcome. */
    private CommitResult applyResolveUnknownOutcome(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.ResolveUnknownOutcome c,
            long nextRevision,
            Instant now,
            boolean forUpdate) throws SQLException {
        OutcomeResolutionRequest resolution = c.resolution();
        if (!resolution.run().equals(run.key())) {
            throw JaException.invalidArgument(
                    "OutcomeResolutionRequest runKey must match commit runKey");
        }
        if (!c.updatedIntent().run().equals(run.key())) {
            throw JaException.invalidArgument("updatedIntent runKey must match commit runKey");
        }
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());

        String namespacedKey = hashedResolutionOperationKey(resolution.operationKey());
        String fingerprint = RunTransitionRules.resolutionFingerprint(resolution);

        ToolIntent current = intentDao.findOne(
                connection, run.key(), resolution.batchId(), resolution.callIndex())
                .orElseThrow(() -> JaException.invalidArgument(
                        "Unknown tool intent callIndex " + resolution.callIndex()
                                + " in batch " + resolution.batchId()));
        RunTransitionRules.verifyResolveUnknownOutcome(run, current, c);
        current.state().transitionTo(c.updatedIntent().state());
        List<ToolIntent> batchIntents = intentDao.findBatch(connection, run.key(), resolution.batchId());
        List<ToolIntent> postResolutionIntents = new ArrayList<>(batchIntents.size());
        for (ToolIntent item : batchIntents) {
            postResolutionIntents.add(
                    item.callIndex() == resolution.callIndex() ? c.updatedIntent() : item);
        }
        RunTransitionRules.verifyNoRemainingOutcomeUnknownForResume(
                run, postResolutionIntents, c.targetState());
        if (intentDao.isExecutionKeyOwnedByOther(connection, c.updatedIntent())) {
            throw JaException.invalidArgument(
                    "Duplicate tool intent executionKey: " + c.updatedIntent().executionKey());
        }

        intentDao.upsert(connection, c.updatedIntent(), now);
        runDao.insertOperation(
                connection, session.key(), namespacedKey, fingerprint, run.runId(), now);

        boolean terminal = c.targetState().isTerminal();
        if (terminal) {
            suspensionDao.cancelAllOpen(connection, run.key(), resolution.actor(), now, forUpdate);
        }
        // Always release the fence on manual resolution so the next worker must claim a fresh
        // monotonically fenced lease instead of inheriting an operator placeholder or stale lease.
        ExecutionFence nextFence = null;
        String errorCode = terminal ? JaErrorCode.RUN_OUTCOME_UNKNOWN.code() : run.errorCode();
        String errorMessage = terminal ? resolution.reason() : run.errorMessage();
        Instant completedAt = terminal ? now : run.completedAt();
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint resolvedCheckpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                c.targetState(),
                c.nextPhase(),
                nextRevision,
                nextFence,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                errorCode,
                errorMessage,
                run.terminalResultJson(),
                now,
                completedAt);
        runDao.updateRun(connection, updatedRun, generation);

        SessionSnapshot updatedSession = session;
        RunCheckpoint nextCheckpoint = resolvedCheckpoint;
        if (terminal) {
            checkpointDao.delete(connection, run.key());
            nextCheckpoint = null;
            updatedSession = sessionDao.releaseActiveRunIfMatches(connection, session, run.runId(), now);
        } else {
            checkpointDao.upsert(connection, resolvedCheckpoint, now);
        }
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                updatedSession, updatedRun, nextCheckpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    private CommitResult applyCommitCompaction(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.CommitCompaction c,
            long nextRevision,
            Instant now) throws SQLException {
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        List<SessionEntry> entries = entryDao.validateEntries(
                connection,
                session,
                session.version(),
                session.tipEntryId(),
                c.compactionEntry().entries());
        entryDao.insertEntries(connection, session.key(), entries);
        attachmentDao.validateAndInsert(
                connection, session.key(), entries, c.compactionEntry().attachments(), now);
        SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                session, entries, session.activeRunId(), now);
        if (!updatedSession.equals(session)) {
            sessionDao.updateHeader(connection, updatedSession);
        }
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                run.state(),
                run.phase(),
                nextRevision,
                run.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                c.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, c.checkpoint(), now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                updatedSession, updatedRun, c.checkpoint(), journal.highWatermark(), journal.appendedEvents(), false);
    }

    /**
     * Atomically transitions a run to {@link RunState#PAUSED}, releases its lease fence, and
     * consumes the triggering {@code PAUSE} commands inside the active transaction.
     */
    private CommitResult applyPauseRun(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.PauseRun c,
            long nextRevision,
            Instant now) throws SQLException {
        run.state().transitionTo(RunState.PAUSED);
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint checkpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        JdbcRunCommandDao.markConsumedByIds(connection, run.key(), c.commandIds(), now);
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                RunState.PAUSED,
                checkpoint.phase(),
                nextRevision,
                null,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, checkpoint, now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                session, updatedRun, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    /**
     * Atomically consumes a {@code READY} suspension batch and opens a follow-up {@code OPEN}
     * suspension batch (for example after approval of an {@code EXTERNAL} tool call).
     */
    private CommitResult applyReplaceSuspension(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.ReplaceSuspension c,
            long nextRevision,
            Instant now,
            boolean forUpdate) throws SQLException {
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
        if (c.checkpoint().batchId() != null) {
            List<ToolIntent> intents = intentDao.findBatch(connection, run.key(), c.checkpoint().batchId());
            Set<String> intentIds = new HashSet<>(intents.size());
            for (ToolIntent intent : intents) {
                intentIds.add(intent.intentId());
            }
            for (SuspensionItem item : c.nextSuspension().items()) {
                if (item.intentId() != null && !intentIds.contains(item.intentId())) {
                    throw JaException.invalidArgument(
                            "Suspension item '" + item.itemId() + "' references missing intentId '"
                                    + item.intentId() + "'");
                }
            }
        }
        suspensionDao.updateBatch(connection, consumed, now);
        suspensionDao.insertBatch(connection, c.nextSuspension(), now);
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint checkpoint = JdbcCheckpointDao.withAccounting(c.checkpoint(), accounting);
        StoredRun updatedRun = JdbcRunDao.copyRun(
                run,
                RunState.SUSPENDED,
                checkpoint.phase(),
                nextRevision,
                null,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runDao.updateRun(connection, updatedRun, generation);
        checkpointDao.upsert(connection, checkpoint, now);
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                session, updatedRun, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    /** Finishes a run while preserving tool calls charged by prior durable intent transitions. */
    private CommitResult applyFinishRun(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            long generation,
            RunCommit.FinishRun c,
            long nextRevision,
            Instant now,
            boolean forUpdate) throws SQLException {
        StoredRun requested = c.terminalRun();
        if (!requested.state().isTerminal()) {
            throw JaException.invalidArgument("FinishRun requires a terminal target run state");
        }
        run.state().transitionTo(requested.state());
        if (requested.state() == RunState.COMPLETED
                && JdbcRunCommandDao.hasPendingSteerOrFollowUp(connection, run.key())) {
            throw new SessionConflictException(
                    session.sessionId(),
                    RunTransitionRules.PENDING_COMMANDS_CONFLICT_PREFIX + run.runId());
        }
        RunCheckpoint activeCheckpoint = checkpointDao.find(connection, run.key()).orElse(null);
        if (activeCheckpoint != null && activeCheckpoint.batchId() != null) {
            RunTransitionRules.verifyNoUnresolvedInFlightIntents(
                    run,
                    activeCheckpoint,
                    intentDao.findBatch(connection, run.key(), activeCheckpoint.batchId()));
        }
        List<SessionEntry> entries = entryDao.validateEntries(
                connection,
                session,
                session.version(),
                session.tipEntryId(),
                c.finalBatch().entries());
        entryDao.insertEntries(connection, session.key(), entries);
        attachmentDao.validateAndInsert(
                connection, session.key(), entries, c.finalBatch().attachments(), now);

        suspensionDao.cancelAllOpen(connection, run.key(), null, now, forUpdate);

        String nextActiveRunId = run.runId().equals(session.activeRunId())
                ? null
                : session.activeRunId();
        SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                session, entries, nextActiveRunId, now);
        if (!updatedSession.equals(session)) {
            sessionDao.updateHeader(connection, updatedSession);
        }
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (requested.firstEntryId() != null
                        ? requested.firstEntryId()
                        : (entries.isEmpty() ? null : entries.getFirst().id()));
        String finalEntryId = requested.finalEntryId() != null
                ? requested.finalEntryId()
                : (entries.isEmpty() ? run.finalEntryId() : entries.getLast().id());
        String errorCode = c.errorCode() != null ? c.errorCode() : requested.errorCode();
        String errorMessage = c.errorMessage() != null ? c.errorMessage() : requested.errorMessage();
        JsonObject terminalResultJson = c.terminalResultJson() != null
                ? c.terminalResultJson()
                : requested.terminalResultJson();
        Instant completedAt = requested.completedAt() != null ? requested.completedAt() : now;
        RunAccounting accounting = requested.accounting().withToolCallsAtLeast(run.accounting().toolCalls());

        StoredRun terminalRun = new StoredRun(
                run.key(),
                requested.state(),
                ExecutionPhase.FINALIZE_RUN,
                nextRevision,
                null,
                firstEntryId,
                finalEntryId,
                requested.profile(),
                accounting,
                requested.outputContractId(),
                requested.outputContractFingerprint(),
                requested.parentSessionId(),
                requested.parentRunId(),
                requested.subrunDepth(),
                errorCode,
                errorMessage,
                terminalResultJson,
                run.createdAt(),
                now,
                completedAt,
                RunTransitionRules.preserveCancellation(
                        run.cancellation(), requested.cancellation()));
        runDao.updateRun(connection, terminalRun, generation);
        checkpointDao.delete(connection, run.key());
        JdbcJournalDao.AppendResult journal = journalDao.append(
                connection, run.key(), c.events(), now);
        return new CommitResult(
                updatedSession, terminalRun, null, journal.highWatermark(), journal.appendedEvents(), false);
    }

    private Optional<CommitResult> checkResolutionReplay(
            Connection connection,
            SessionSnapshot session,
            StoredRun run,
            RunCommit.ResolveUnknownOutcome c) throws SQLException {
        OutcomeResolutionRequest resolution = c.resolution();
        if (!resolution.run().equals(run.key())) {
            throw JaException.invalidArgument(
                    "OutcomeResolutionRequest runKey must match commit runKey");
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
        return Optional.of(
                new CommitResult(session, run, currentCheckpoint, watermark, List.of(), true));
    }
}
