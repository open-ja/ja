/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.OperationKeys;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Manages runs, execution leases, monotonic fencing generations, checkpoints, tool intents,
 * idempotency bindings, and durable milestone journal events for one {@link SessionState}.
 *
 * <p>Not thread-safe on its own; callers must hold the owning {@link SessionState} monitor.
 *
 * @author kongweiguang
 */
final class SessionRunState {
    private final SessionTreeState tree;
    private final SessionSuspensionState suspensions;
    private final SessionCommitTransitions transitions;

    private final Map<String, SessionState.OperationBinding> operations = new LinkedHashMap<>();
    private final Map<String, ResolutionBinding> resolutionOperations = new LinkedHashMap<>();
    private final Map<String, StoredRun> runs = new LinkedHashMap<>();
    private final Map<String, Long> lastFenceGeneration = new HashMap<>();
    private final Map<String, RunCheckpoint> checkpoints = new LinkedHashMap<>();
    private final Map<SessionState.RunBatchKey, List<ToolIntent>> intents = new LinkedHashMap<>();
    private final Map<String, String> executionKeyOwners = new HashMap<>();
    private final Map<String, List<JournalEvent>> journal = new LinkedHashMap<>();
    private final SessionCommandState commandState = new SessionCommandState();

    SessionRunState(SessionTreeState tree, SessionSuspensionState suspensions) {
        this.tree = tree;
        this.suspensions = suspensions;
        this.transitions = new SessionCommitTransitions(tree, this, suspensions);
    }

    /** Seeds a prepared child run, checkpoint, operation binding, and initial journal events. */
    List<JournalEvent> initChildRun(
            String operationKey, String requestFingerprint, StoredRun run,
            RunCheckpoint checkpoint, List<JournalEventDraft> eventDrafts, Instant updatedAt) {
        operations.put(operationKey, new SessionState.OperationBinding(requestFingerprint, run.runId()));
        runs.put(run.runId(), run);
        recordFenceGeneration(run);
        checkpoints.put(run.runId(), checkpoint);
        return appendJournalDrafts(run.key(), eventDrafts, updatedAt);
    }

    Optional<StoredRun> findRun(String runId) {
        return Optional.ofNullable(runs.get(runId));
    }

    List<StoredRun> listRuns() {
        return runs.values().stream()
                .sorted(Comparator.comparing(StoredRun::createdAt).thenComparing(StoredRun::runId))
                .toList();
    }

    List<StoredRun> runs() {
        return List.copyOf(runs.values());
    }

    boolean hasNonTerminalRun() {
        for (StoredRun run : runs.values()) {
            if (!run.state().isTerminal()) {
                return true;
            }
        }
        return false;
    }

    boolean hasOutcomeUnknownIntent() {
        for (List<ToolIntent> batchIntents : intents.values()) {
            for (ToolIntent intent : batchIntents) {
                if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                    return true;
                }
            }
        }
        return false;
    }

    void collectProtectedParentKeys(
            SessionSnapshot snapshot, Set<SessionKey> protectedParents, Instant cutoff) {
        boolean childSessionProtected =
                snapshot.archivedAt() == null || !snapshot.archivedAt().isBefore(cutoff);
        for (StoredRun run : runs.values()) {
            if (run.parentSessionId() != null && (!run.state().isTerminal() || childSessionProtected)) {
                protectedParents.add(new SessionKey(
                        snapshot.key().tenantId(), snapshot.key().userId(), run.parentSessionId()));
            }
        }
    }

    Optional<RunCheckpoint> findCheckpoint(String runId) {
        return Optional.ofNullable(checkpoints.get(runId));
    }

    List<ToolIntent> findIntents(String runId, String batchId) {
        List<ToolIntent> list = intents.get(new SessionState.RunBatchKey(runId, batchId));
        return list == null ? List.of() : List.copyOf(list);
    }

    List<ToolIntent> findAllIntents(String runId) {
        List<ToolIntent> result = new ArrayList<>();
        for (Map.Entry<SessionState.RunBatchKey, List<ToolIntent>> entry : intents.entrySet()) {
            if (entry.getKey().runId().equals(runId)) {
                result.addAll(entry.getValue());
            }
        }
        result.sort(Comparator.comparing(ToolIntent::batchId).thenComparingInt(ToolIntent::callIndex));
        return List.copyOf(result);
    }

    long highWatermark(String runId) {
        List<JournalEvent> events = journal.get(runId);
        return events == null || events.isEmpty() ? 0L : events.getLast().cursor();
    }

    List<JournalEvent> readJournalAfter(String runId, long afterCursor, int limit) {
        if (afterCursor < 0L) {
            throw JaException.invalidArgument("afterCursor cannot be negative");
        }
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<JournalEvent> events = journal.get(runId);
        if (events == null || events.isEmpty()) {
            return List.of();
        }
        // Binary search lower-bound relies on strictly monotonic cursors enforced by
        // appendJournalDrafts and replayJournalEvents.
        int lo = 0;
        int hi = events.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (events.get(mid).cursor() <= afterCursor) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo >= events.size()) {
            return List.of();
        }
        int end = (int) Math.min(events.size(), (long) lo + limit);
        return List.copyOf(events.subList(lo, end));
    }

    Optional<SessionState.OperationBinding> findOperation(String operationKey) {
        if (operationKey.startsWith(RunTransitionRules.RESOLUTION_OPERATION_PREFIX)) {
            String raw = operationKey.substring(RunTransitionRules.RESOLUTION_OPERATION_PREFIX.length());
            ResolutionBinding binding = resolutionOperations.get(raw);
            return binding == null
                    ? Optional.empty()
                    : Optional.of(new SessionState.OperationBinding(binding.fingerprint(), binding.runId()));
        }
        return Optional.ofNullable(operations.get(operationKey));
    }

    CommitResult replayResult(String runId) {
        return new CommitResult(
                tree.snapshot(), runs.get(runId), checkpoints.get(runId),
                highWatermark(runId), List.of(), true);
    }

    List<StoredRun> findRecoverable(Instant now, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        List<StoredRun> matches = new ArrayList<>();
        for (StoredRun run : runs.values()) {
            if ((after == null || RecoveryCursor.of(run).compareTo(after) > 0) && isClaimable(run, now)) {
                matches.add(run);
            }
        }
        return matches;
    }

    /**
     * Atomically starts a new run or replays an already-bound idempotent operation.
     *
     * <p>Operation-key lookup precedes active-run, version, and tip checks so retries return the
     * original run even after state advances.
     */
    SessionState.StartDelta start(StartRunCommand command) {
        Objects.requireNonNull(command, "command");
        OperationKeys.requireValidOperationKey(command.operationKey());
        SessionSnapshot snapshot = tree.snapshot();
        SessionState.OperationBinding existing = operations.get(command.operationKey());
        if (existing != null) {
            if (!existing.requestFingerprint().equals(command.requestFingerprint())) {
                throw new SessionConflictException(
                        snapshot.sessionId(),
                        "Operation key '" + command.operationKey()
                                + "' was already bound with a different request fingerprint");
            }
            return new SessionState.StartDelta(
                    replayResult(existing.runId()), List.of(), List.of(), List.of());
        }
        if (snapshot.activeRunId() != null) {
            throw new SessionBusyException(snapshot.sessionId());
        }
        tree.verifyVersion(command.expectedSessionVersion());
        tree.verifyTip(command.expectedTipEntryId());
        StoredRun incomingRun = command.run();
        if (runs.containsKey(incomingRun.runId())) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Run already exists: " + incomingRun.runId());
        }
        if (snapshot.archivedAt() != null) {
            throw JaException.executionRejected(
                    "Cannot start a run in archived session: " + snapshot.sessionId());
        }

        List<SessionEntry> validatedEntries = tree.validateEntries(
                command.expectedSessionVersion(), command.expectedTipEntryId(), command.initialBatch().entries());
        tree.validateAttachments(command.initialBatch().attachments(), validatedEntries);

        Instant now = tree.nowMillis();
        StoredRun storedRun = copyRun(
                incomingRun, incomingRun.state(), incomingRun.phase(), incomingRun.revision(),
                command.fence(), resolveFirstEntryId(incomingRun.firstEntryId(), validatedEntries),
                incomingRun.finalEntryId(), incomingRun.accounting(), incomingRun.errorCode(),
                incomingRun.errorMessage(), incomingRun.terminalResultJson(), now, incomingRun.completedAt());

        tree.applyAttachments(command.initialBatch().attachments());
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(validatedEntries, storedRun.runId(), now);
        operations.put(command.operationKey(),
                new SessionState.OperationBinding(command.requestFingerprint(), storedRun.runId()));
        runs.put(storedRun.runId(), storedRun);
        recordFenceGeneration(storedRun);
        checkpoints.put(storedRun.runId(), command.checkpoint());
        List<JournalEvent> appendedEvents = appendJournalDrafts(storedRun.key(), command.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, storedRun, command.checkpoint(),
                highWatermark(storedRun.runId()), appendedEvents, false);
        return new SessionState.StartDelta(
                result, validatedEntries, SessionTreeState.refsOf(command.initialBatch().attachments()), appendedEvents);
    }

    /**
     * Attempts to claim execution ownership with a strictly incremented fencing generation.
     *
     * <p>Preserves {@code revision} because ownership fencing uses {@link ExecutionFence#generation()}.
     */
    Optional<StoredRun> claim(RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        if (ownerId == null || ownerId.isBlank()) {
            throw JaException.invalidArgument("ownerId cannot be blank");
        }
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(leaseUntil, "leaseUntil");
        StoredRun run = runs.get(runKey.runId());
        if (run == null || !run.key().equals(runKey) || !isClaimable(run, now)) {
            return Optional.empty();
        }
        long currentGeneration = run.fence() == null ? 0L : run.fence().generation();
        long priorGeneration = lastFenceGeneration.getOrDefault(run.runId(), 0L);
        long nextGeneration = Math.addExact(Math.max(currentGeneration, priorGeneration), 1L);
        lastFenceGeneration.put(run.runId(), nextGeneration);
        RunState nextState = switch (run.state()) {
            case ACCEPTED, SUSPENDED, PAUSED, RUNNING -> RunState.RUNNING;
            case CANCEL_REQUESTED -> RunState.CANCEL_REQUESTED;
            default -> throw JaException.internalError("Unexpected claimable run state: " + run.state(), null);
        };
        StoredRun updated = copyRun(
                run, nextState, run.phase(), run.revision(),
                new ExecutionFence(ownerId, nextGeneration, leaseUntil),
                run.accounting(), now.truncatedTo(ChronoUnit.MILLIS));
        runs.put(updated.runId(), updated);
        return Optional.of(updated);
    }

    /** Renews an active, unexpired lease strictly matching {@code fence.ownerId()} and {@code generation()}. */
    SessionState.RenewOutcome renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(newLeaseUntil, "newLeaseUntil");
        Instant now = tree.nowMillis();
        StoredRun run = runs.get(runKey.runId());
        if (run == null || !run.key().equals(runKey)) {
            return SessionState.RenewOutcome.lost();
        }
        RenewResult renewResult = RunTransitionRules.evaluateRenew(run, fence, now, newLeaseUntil);
        if (!renewResult.isOwned()) {
            return SessionState.RenewOutcome.lost();
        }
        StoredRun updated = copyRun(
                run, run.state(), run.phase(), run.revision(), renewResult.fence(), run.accounting(), now);
        runs.put(updated.runId(), updated);
        return new SessionState.RenewOutcome(renewResult, updated);
    }

    /**
     * Durably records a monotonic cancellation intent without mutating {@code ownerId},
     * {@code generation}, or {@code run_revision} for live non-terminal leases.
     */
    SessionState.CancelDelta requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        SessionSnapshot snapshot = tree.snapshot();
        RunKey runKey = request.runKey();
        StoredRun run = requireRun(snapshot, runKey);
        Instant now = tree.nowMillis();
        RunTransitionRules.CancelPlan plan = RunTransitionRules.planCancel(run, request, now);
        if (run.state().isTerminal()) {
            return new SessionState.CancelDelta(
                    plan.toResult(runKey), false, snapshot, run, false, List.of(), List.of());
        }
        boolean stateChanged = plan.targetState() != run.state();
        boolean intentAdded = plan.newlyRequested();
        List<SuspensionBatch> cancelledSuspensions = plan.closeOpenSuspension()
                ? suspensions.cancelOpenSuspensions(runKey, plan.effectiveIntent().actor(), now)
                : List.of();
        boolean clearCheckpoint = false;
        SessionSnapshot updatedSnapshot = snapshot;
        StoredRun updatedRun = run;
        List<JournalEvent> appendedEvents = List.of();
        if (stateChanged || intentAdded) {
            boolean terminal = plan.targetState().isTerminal();
            long nextRevision = terminal ? Math.addExact(run.revision(), 1L) : run.revision();
            ExecutionFence nextFence = terminal ? null : run.fence();
            ExecutionPhase nextPhase = terminal ? ExecutionPhase.FINALIZE_RUN : run.phase();
            Instant completedAt = terminal ? now : run.completedAt();
            if (terminal) {
                checkpoints.remove(run.runId());
                clearCheckpoint = true;
                updatedSnapshot = tree.releaseActiveRunIfMatches(run.runId(), now);
            }
            updatedRun = withCancellation(
                    run, plan.targetState(), nextPhase, nextRevision, nextFence,
                    now, completedAt, plan.effectiveIntent());
            runs.put(updatedRun.runId(), updatedRun);
            String eventType = plan.targetState() == RunState.CANCELLED
                    ? RunTransitionRules.EVENT_RUN_CANCELLED
                    : RunTransitionRules.EVENT_RUN_CANCEL_REQUESTED;
            Map<String, Object> payload = JsonMaps.builder()
                    .put("operationKey", plan.effectiveIntent().operationKey())
                    .put("actor", plan.effectiveIntent().actor())
                    .put("reason", plan.effectiveIntent().reason())
                    .put("state", plan.targetState().name())
                    .build();
            appendedEvents = appendJournalDrafts(
                    runKey, List.of(new JournalEventDraft(eventType, null, payload)), now);
        }
        boolean persisted = stateChanged || intentAdded || !cancelledSuspensions.isEmpty();
        return new SessionState.CancelDelta(
                plan.toResult(runKey), persisted, updatedSnapshot, updatedRun,
                clearCheckpoint, cancelledSuspensions, appendedEvents);
    }

    /** Executes one atomic {@link RunCommit} transaction after full pre-mutation validation. */
    SessionState.CommitDelta commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        SessionSnapshot snapshot = tree.snapshot();
        StoredRun run = requireRun(snapshot, commit.runKey());
        // Check idempotent replay before terminal, fence, revision, and tip guards so retries of a
        // completed resolution (including TERMINATE_RUN) return the original committed outcome.
        if (commit instanceof RunCommit.ResolveUnknownOutcome resolve) {
            OutcomeResolutionRequest resolution = resolve.resolution();
            String resolutionFingerprint = RunTransitionRules.resolutionFingerprint(resolution);
            ResolutionBinding existing = resolutionOperations.get(resolution.operationKey());
            if (existing != null) {
                if (!existing.fingerprint().equals(resolutionFingerprint)) {
                    throw new SessionConflictException(
                            snapshot.sessionId(),
                            "Resolution operationKey '" + resolution.operationKey()
                                    + "' was already used with a different disposition");
                }
                if (!existing.runId().equals(run.runId())) {
                    throw new SessionConflictException(
                            snapshot.sessionId(),
                            "Resolution operationKey '" + resolution.operationKey()
                                    + "' was already bound to run '" + existing.runId() + "'");
                }
                return new SessionState.CommitDelta(
                        replayResult(run.runId()), List.of(), List.of(), false,
                        List.of(), List.of(), List.of(), null, null, List.of());
            }
        }
        if (run.state().isTerminal()) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Run is already terminal: " + commit.runKey().runId());
        }
        Instant now = tree.nowMillis();
        // OUTCOME_UNKNOWN survives restarts without a live lease, so enforce fencing only while unexpired.
        boolean allowRestartDisposition = commit instanceof RunCommit.ResolveUnknownOutcome
                && run.state() == RunState.OUTCOME_UNKNOWN
                && (run.fence() == null || run.fence().isExpiredAt(now));
        if (!allowRestartDisposition) {
            RunTransitionRules.verifyActiveFence(snapshot, run, commit.fence(), now);
        }
        if (commit.expectedRevision() != run.revision()) {
            throw new SessionConflictException(
                    snapshot.sessionId(), commit.expectedRevision(), run.revision());
        }
        tree.verifyTip(commit.expectedTipEntryId());
        long nextRevision = Math.addExact(run.revision(), 1L);
        return switch (commit) {
            case RunCommit.AdvancePhase c -> transitions.applyAdvancePhase(run, c, nextRevision, now);
            case RunCommit.CommitModelResponse c -> transitions.applyCommitModelResponse(run, c, nextRevision, now);
            case RunCommit.PrepareToolBatch c -> transitions.applyPrepareToolBatch(run, c, nextRevision, now);
            case RunCommit.RecordToolIntentRunning c ->
                    transitions.applyRecordToolIntentRunning(run, c, nextRevision, now);
            case RunCommit.CommitToolIntentResult c ->
                    transitions.applyCommitToolIntentResult(run, c, nextRevision, now);
            case RunCommit.CommitToolBatch c -> transitions.applyCommitToolBatch(run, c, nextRevision, now);
            case RunCommit.ResolveUnknownOutcome c ->
                    transitions.applyResolveUnknownOutcome(run, c, nextRevision, now);
            case RunCommit.CommitCompaction c -> transitions.applyCommitCompaction(run, c, nextRevision, now);
            case RunCommit.PauseRun c -> transitions.applyPauseRun(run, c, nextRevision, now);
            case RunCommit.ReplaceSuspension c -> transitions.applyReplaceSuspension(run, c, nextRevision, now);
            case RunCommit.FinishRun c -> transitions.applyFinishRun(run, c, nextRevision, now);
            default -> throw JaException.internalError(
                    "Unsupported RunCommit variant: " + commit.getClass().getName(), null);
        };
    }

    /** Replays one atomic {@code run-start} record from JSONL. */
    void replayRunStart(
            SessionSnapshot loggedSnapshot, List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments, String operationKey, String requestFingerprint,
            StoredRun loggedRun, RunCheckpoint loggedCheckpoint, List<JournalEvent> loggedEvents) {
        transitions.replayRunStart(loggedSnapshot, loggedEntries, loggedAttachments,
                operationKey, requestFingerprint, loggedRun, loggedCheckpoint, loggedEvents);
    }

    /** Replays a {@code run-claim} or {@code run-renew} record from JSONL. */
    void replayRunLease(StoredRun loggedRun) {
        transitions.replayRunLease(loggedRun);
    }

    /** Replays one atomic {@code run-commit} record from JSONL. */
    void replayRunCommit(
            SessionSnapshot loggedSnapshot, List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments, StoredRun loggedRun, RunCheckpoint loggedCheckpoint,
            boolean clearCheckpoint, List<ToolIntent> loggedIntents, List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents, String resolutionOperationKey, String resolutionFingerprint) {
        transitions.replayRunCommit(loggedSnapshot, loggedEntries, loggedAttachments, loggedRun,
                loggedCheckpoint, clearCheckpoint, loggedIntents, loggedSuspensions,
                loggedEvents, resolutionOperationKey, resolutionFingerprint);
    }

    /** Replays one atomic {@code run-cancel} record from JSONL. */
    void replayRunCancel(
            SessionSnapshot loggedSnapshot, StoredRun loggedRun, boolean clearCheckpoint,
            List<SuspensionBatch> loggedSuspensions, List<JournalEvent> loggedEvents) {
        transitions.replayRunCancel(loggedSnapshot, loggedRun, clearCheckpoint, loggedSuspensions, loggedEvents);
    }

    void putOperation(String operationKey, String requestFingerprint, String runId) {
        operations.put(operationKey, new SessionState.OperationBinding(requestFingerprint, runId));
    }

    void putRun(StoredRun run) {
        runs.put(run.runId(), run);
    }

    RunCheckpoint getCheckpoint(String runId) {
        return checkpoints.get(runId);
    }

    void putCheckpoint(String runId, RunCheckpoint checkpoint) {
        checkpoints.put(runId, checkpoint);
    }

    void removeCheckpoint(String runId) {
        checkpoints.remove(runId);
    }

    boolean containsIntentBatch(String runId, String batchId) {
        return intents.containsKey(new SessionState.RunBatchKey(runId, batchId));
    }

    List<ToolIntent> getBatchIntents(SessionState.RunBatchKey batchKey) {
        return intents.get(batchKey);
    }

    List<ToolIntent> getBatchIntentsOrEmpty(String runId, String batchId) {
        return intents.getOrDefault(new SessionState.RunBatchKey(runId, batchId), List.of());
    }

    void putResolutionOperation(String operationKey, String fingerprint, String runId) {
        resolutionOperations.put(operationKey, new ResolutionBinding(fingerprint, runId));
    }

    /** Appends journal drafts assigning strictly monotonic 1-based cursors per run. */
    List<JournalEvent> appendJournalDrafts(
            RunKey runKey, List<JournalEventDraft> drafts, Instant createdAt) {
        if (drafts.isEmpty()) {
            return List.of();
        }
        List<JournalEvent> runJournal = journal.computeIfAbsent(runKey.runId(), ignored -> new ArrayList<>());
        long cursor = runJournal.isEmpty() ? 0L : runJournal.getLast().cursor();
        List<JournalEvent> appended = new ArrayList<>(drafts.size());
        for (JournalEventDraft draft : drafts) {
            cursor = Math.addExact(cursor, 1L);
            JournalEvent event = new JournalEvent(
                    runKey, cursor, draft.eventType(), draft.entryId(), draft.payload(), createdAt);
            runJournal.add(event);
            appended.add(event);
        }
        return List.copyOf(appended);
    }

    void replaceBatchIntents(SessionState.RunBatchKey batchKey, List<ToolIntent> updated) {
        List<ToolIntent> sorted = new ArrayList<>(updated);
        sorted.sort(Comparator.comparingInt(ToolIntent::callIndex));
        for (ToolIntent intent : sorted) {
            checkExecutionKeyOwner(intent, true);
        }
        intents.put(batchKey, List.copyOf(sorted));
    }

    void validateExecutionKeyAvailable(ToolIntent intent) {
        checkExecutionKeyOwner(intent, false);
    }

    /** Advances a stored checkpoint revision while preserving its existing accounting snapshot. */
    static RunCheckpoint advanceCheckpointRevision(RunCheckpoint current, long nextRevision) {
        return advanceCheckpointRevision(current, nextRevision, current == null ? null : current.accounting());
    }

    /** Advances a checkpoint revision and aligns accounting with the transaction's durable run row. */
    static RunCheckpoint advanceCheckpointRevision(
            RunCheckpoint current, long nextRevision, RunAccounting accounting) {
        if (current == null) {
            return null;
        }
        return new RunCheckpoint(
                current.key(), nextRevision, current.phase(), current.turnIndex(),
                current.expectedTipEntryId(), current.assistantEntryId(), current.batchId(),
                current.profile(), current.turn(), accounting, current.output(),
                current.queues(), current.discoveredTools());
    }

    static Map<SessionState.RunBatchKey, List<ToolIntent>> groupIntentsByBatch(List<ToolIntent> sorted) {
        Map<SessionState.RunBatchKey, List<ToolIntent>> grouped = new LinkedHashMap<>();
        for (ToolIntent intent : sorted) {
            grouped.computeIfAbsent(
                    new SessionState.RunBatchKey(intent.run().runId(), intent.batchId()),
                    ignored -> new ArrayList<>())
                    .add(intent);
        }
        return grouped;
    }

    static int findIntentIndex(List<ToolIntent> list, int callIndex) {
        for (int index = 0; index < list.size(); index++) {
            if (list.get(index).callIndex() == callIndex) {
                return index;
            }
        }
        return -1;
    }

    static String resolveFirstEntryId(String existing, List<SessionEntry> entries) {
        return existing != null ? existing : (entries.isEmpty() ? null : entries.getFirst().id());
    }

    static StoredRun copyRun(
            StoredRun base, RunState state, ExecutionPhase phase, long revision,
            ExecutionFence fence, RunAccounting accounting, Instant updatedAt) {
        return copyRun(
                base, state, phase, revision, fence, base.firstEntryId(), base.finalEntryId(),
                accounting, base.errorCode(), base.errorMessage(), base.terminalResultJson(),
                updatedAt, base.completedAt());
    }

    static StoredRun copyRun(
            StoredRun base, RunState state, ExecutionPhase phase, long revision,
            ExecutionFence fence, String firstEntryId, String finalEntryId, RunAccounting accounting,
            String errorCode, String errorMessage, Map<String, Object> terminalResultJson,
            Instant updatedAt, Instant completedAt) {
        return new StoredRun(
                base.key(), state, phase, revision, fence, firstEntryId, finalEntryId,
                base.profile(), accounting, base.outputContractId(), base.outputContractFingerprint(),
                base.parentSessionId(), base.parentRunId(), base.subrunDepth(), errorCode,
                errorMessage, terminalResultJson, base.createdAt(), updatedAt, completedAt,
                base.cancellation());
    }

    private static StoredRun withCancellation(
            StoredRun base, RunState state, ExecutionPhase phase, long revision,
            ExecutionFence fence, Instant updatedAt, Instant completedAt,
            CancellationIntent cancellation) {
        return new StoredRun(
                base.key(), state, phase, revision, fence, base.firstEntryId(), base.finalEntryId(),
                base.profile(), base.accounting(), base.outputContractId(), base.outputContractFingerprint(),
                base.parentSessionId(), base.parentRunId(), base.subrunDepth(), base.errorCode(),
                base.errorMessage(), base.terminalResultJson(), base.createdAt(), updatedAt,
                completedAt, cancellation);
    }

    void replayJournalEvents(String runId, List<JournalEvent> events) {
        if (events.isEmpty()) {
            return;
        }
        List<JournalEvent> runJournal = journal.computeIfAbsent(runId, ignored -> new ArrayList<>());
        long lastCursor = runJournal.isEmpty() ? 0L : runJournal.getLast().cursor();
        for (JournalEvent event : events) {
            if (event.cursor() <= lastCursor) {
                throw JaException.protocolError(
                        "Non-monotonic journal cursor " + event.cursor() + " for run " + runId);
            }
            runJournal.add(event);
            lastCursor = event.cursor();
        }
    }

    void recordFenceGeneration(StoredRun run) {
        if (run != null && run.fence() != null) {
            lastFenceGeneration.merge(run.runId(), run.fence().generation(), Math::max);
        }
    }

    void mergeBatchIntents(SessionState.RunBatchKey batchKey, List<ToolIntent> updates) {
        List<ToolIntent> existing = intents.get(batchKey);
        List<ToolIntent> merged = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
        for (ToolIntent update : updates) {
            int index = findIntentIndex(merged, update.callIndex());
            if (index >= 0) {
                merged.set(index, update);
            } else {
                merged.add(update);
            }
        }
        replaceBatchIntents(batchKey, merged);
    }

    boolean hasIntent(String runId, String intentId) {
        if (intentId == null) {
            return false;
        }
        for (Map.Entry<SessionState.RunBatchKey, List<ToolIntent>> entry : intents.entrySet()) {
            if (!entry.getKey().runId().equals(runId)) {
                continue;
            }
            for (ToolIntent intent : entry.getValue()) {
                if (intentId.equals(intent.intentId())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Returns whether {@code runId} has any unconsumed {@code STEER} or {@code FOLLOW_UP} command. */
    boolean hasPendingSteerOrFollowUp(String runId) {
        return commandState.hasPendingSteerOrFollowUp(runId);
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        return commandState.enqueueCommand(tree.snapshot(), runs.get(command.runKey().runId()), command);
    }

    /** Returns unconsumed commands ordered by creation timestamp then command identifier. */
    List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        return commandState.pollPendingCommands(runKey, kind, limit);
    }

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    List<RunCommand> markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        return commandState.markCommandsConsumed(
                tree.snapshot(), runs.get(runKey.runId()), runKey, fence, commandIds, now);
    }

    /** Marks matching unconsumed commands consumed inside an already fence-verified commit. */
    List<RunCommand> markCommandsConsumedInternal(String runId, List<String> commandIds, Instant now) {
        return commandState.markConsumedUnchecked(runId, commandIds, now);
    }

    /** Replays one {@code run-command} record from JSONL. */
    void replayRunCommand(RunCommand command) {
        commandState.replayRunCommand(command);
    }

    /** Replays one {@code run-command-consumed} record from JSONL. */
    void replayCommandsConsumed(String runId, List<String> commandIds, Instant consumedAt) {
        commandState.replayCommandsConsumed(runId, commandIds, consumedAt);
    }

    /** Returns immutable operation bindings snapshot for WAL compaction. */
    Map<String, SessionState.OperationBinding> operationsSnapshot() {
        return operations.isEmpty() ? Map.of() : Map.copyOf(operations);
    }

    /** Returns immutable resolution bindings snapshot for WAL compaction. */
    List<StoredResolution> resolutionsSnapshot() {
        if (resolutionOperations.isEmpty()) {
            return List.of();
        }
        List<StoredResolution> result = new ArrayList<>(resolutionOperations.size());
        resolutionOperations.forEach((opKey, binding) ->
                result.add(new StoredResolution(opKey, binding.fingerprint(), binding.runId())));
        return List.copyOf(result);
    }

    /** Returns immutable active checkpoints snapshot for WAL compaction. */
    Map<String, RunCheckpoint> checkpointsSnapshot() {
        return checkpoints.isEmpty() ? Map.of() : Map.copyOf(checkpoints);
    }

    /** Returns all tool intents across all runs in deterministic order for WAL compaction. */
    List<ToolIntent> allIntentsSnapshot() {
        if (intents.isEmpty()) {
            return List.of();
        }
        List<ToolIntent> result = new ArrayList<>();
        for (List<ToolIntent> batch : intents.values()) {
            result.addAll(batch);
        }
        result.sort(Comparator.comparing(ToolIntent::run, Comparator.comparing(RunKey::runId))
                .thenComparing(ToolIntent::batchId)
                .thenComparingInt(ToolIntent::callIndex));
        return List.copyOf(result);
    }

    /** Returns all tracked commands across all runs for WAL compaction. */
    List<RunCommand> allCommandsSnapshot() {
        return commandState.allCommands();
    }

    /** Returns immutable journal event lists keyed by run id for WAL compaction. */
    Map<String, List<JournalEvent>> journalSnapshot() {
        if (journal.isEmpty()) {
            return Map.of();
        }
        Map<String, List<JournalEvent>> copy = LinkedHashMap.newLinkedHashMap(journal.size());
        journal.forEach((runId, events) -> copy.put(runId, List.copyOf(events)));
        return Map.copyOf(copy);
    }

    /** Replaces all run, checkpoint, intent, command, and journal state from a WAL checkpoint. */
    void replayStateCheckpoint(
            Map<String, SessionState.OperationBinding> restoredOperations,
            List<StoredResolution> restoredResolutions,
            List<StoredRun> restoredRuns,
            Map<String, RunCheckpoint> restoredCheckpoints,
            List<ToolIntent> restoredIntents,
            List<RunCommand> restoredCommands,
            Map<String, List<JournalEvent>> restoredJournal) {
        operations.clear();
        operations.putAll(restoredOperations);
        resolutionOperations.clear();
        for (StoredResolution resolution : restoredResolutions) {
            resolutionOperations.put(
                    resolution.operationKey(),
                    new ResolutionBinding(resolution.fingerprint(), resolution.runId()));
        }
        runs.clear();
        lastFenceGeneration.clear();
        for (StoredRun run : restoredRuns) {
            runs.put(run.runId(), run);
            recordFenceGeneration(run);
        }
        checkpoints.clear();
        checkpoints.putAll(restoredCheckpoints);
        intents.clear();
        executionKeyOwners.clear();
        Map<SessionState.RunBatchKey, List<ToolIntent>> grouped = new LinkedHashMap<>();
        for (ToolIntent intent : restoredIntents) {
            SessionState.RunBatchKey key = new SessionState.RunBatchKey(intent.run().runId(), intent.batchId());
            grouped.computeIfAbsent(key, ignored -> new ArrayList<>()).add(intent);
        }
        grouped.forEach(this::replaceBatchIntents);
        commandState.replayStateCheckpoint(restoredCommands);
        journal.clear();
        restoredJournal.forEach(this::replayJournalEvents);
    }

    record StoredResolution(String operationKey, String fingerprint, String runId) {
    }

    private StoredRun requireRun(SessionSnapshot snapshot, RunKey runKey) {
        StoredRun run = runs.get(runKey.runId());
        if (run == null || !run.key().equals(runKey)) {
            throw new SessionConflictException(snapshot.sessionId(), "Unknown run: " + runKey.runId());
        }
        return run;
    }

    private void checkExecutionKeyOwner(ToolIntent intent, boolean register) {
        String candidateOwner = intent.run().runId() + ":" + intent.batchId() + ":" + intent.callIndex();
        String existingOwner = register
                ? executionKeyOwners.putIfAbsent(intent.executionKey(), candidateOwner)
                : executionKeyOwners.get(intent.executionKey());
        if (existingOwner != null && !existingOwner.equals(candidateOwner)) {
            throw JaException.invalidArgument("Duplicate tool intent executionKey: " + intent.executionKey());
        }
    }

    private boolean isClaimable(StoredRun run, Instant now) {
        if (run.state().isTerminal() || run.state() == RunState.OUTCOME_UNKNOWN) {
            return false;
        }
        if (run.fence() != null && !run.fence().isExpiredAt(now)) {
            return false;
        }
        if (run.state() == RunState.PAUSED) {
            return commandState.hasPendingCommand(run.runId(), RunCommandKind.RESUME);
        }
        if (run.state() == RunState.SUSPENDED) {
            return suspensions.hasClaimableSuspension(run.runId());
        }
        return run.state() == RunState.ACCEPTED
                || run.state() == RunState.RUNNING
                || run.state() == RunState.CANCEL_REQUESTED;
    }

    private record ResolutionBinding(String fingerprint, String runId) {
    }
}
