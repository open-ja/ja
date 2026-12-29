/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.local;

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
import io.github.kongweiguang.ja.ai.json.JsonObject;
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
    private final Map<String, List<RunCommand>> commands = new LinkedHashMap<>();
    private final Map<RunCommandOpKey, String> commandOperations = new HashMap<>();

    SessionRunState(SessionTreeState tree, SessionSuspensionState suspensions) {
        this.tree = tree;
        this.suspensions = suspensions;
        this.transitions = new SessionCommitTransitions(tree, this, suspensions);
    }

    /** Seeds a prepared child run, checkpoint, operation binding, and initial journal events. */
    List<JournalEvent> initChildRun(
            String operationKey,
            String requestFingerprint,
            StoredRun run,
            RunCheckpoint checkpoint,
            List<JournalEventDraft> eventDrafts,
            Instant updatedAt) {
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
        List<JournalEvent> page = new ArrayList<>();
        for (JournalEvent event : events) {
            if (event.cursor() > afterCursor) {
                page.add(event);
                if (page.size() >= limit) {
                    break;
                }
            }
        }
        return List.copyOf(page);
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
                tree.snapshot(),
                runs.get(runId),
                checkpoints.get(runId),
                highWatermark(runId),
                List.of(),
                true);
    }

    List<StoredRun> findRecoverable(Instant now, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        List<StoredRun> matches = new ArrayList<>();
        for (StoredRun run : runs.values()) {
            if (after != null && RecoveryCursor.of(run).compareTo(after) <= 0) {
                continue;
            }
            if (isClaimable(run, now)) {
                matches.add(run);
            }
        }
        return matches;
    }

    /**
     * Atomically starts a new run or replays an already-bound idempotent operation.
     *
     * <p>Operation-key lookup intentionally precedes active-run, version, and tip checks so a
     * retried start request returns the original run even after state has moved forward.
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
            CommitResult replay = new CommitResult(
                    snapshot,
                    runs.get(existing.runId()),
                    checkpoints.get(existing.runId()),
                    highWatermark(existing.runId()),
                    List.of(),
                    true);
            return new SessionState.StartDelta(replay, List.of(), List.of(), List.of());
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
                command.expectedSessionVersion(),
                command.expectedTipEntryId(),
                command.initialBatch().entries());
        tree.validateAttachments(command.initialBatch().attachments(), validatedEntries);

        Instant now = tree.nowMillis();
        String firstEntryId = incomingRun.firstEntryId() != null
                ? incomingRun.firstEntryId()
                : (validatedEntries.isEmpty() ? null : validatedEntries.getFirst().id());
        StoredRun storedRun = new StoredRun(
                incomingRun.key(),
                incomingRun.state(),
                incomingRun.phase(),
                incomingRun.revision(),
                command.fence(),
                firstEntryId,
                incomingRun.finalEntryId(),
                incomingRun.profile(),
                incomingRun.accounting(),
                incomingRun.outputContractId(),
                incomingRun.outputContractFingerprint(),
                incomingRun.parentSessionId(),
                incomingRun.parentRunId(),
                incomingRun.subrunDepth(),
                incomingRun.errorCode(),
                incomingRun.errorMessage(),
                incomingRun.terminalResultJson(),
                incomingRun.createdAt(),
                now,
                incomingRun.completedAt(),
                incomingRun.cancellation());

        tree.applyAttachments(command.initialBatch().attachments());
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(
                validatedEntries, storedRun.runId(), now);
        operations.put(
                command.operationKey(),
                new SessionState.OperationBinding(command.requestFingerprint(), storedRun.runId()));
        runs.put(storedRun.runId(), storedRun);
        recordFenceGeneration(storedRun);
        checkpoints.put(storedRun.runId(), command.checkpoint());
        List<JournalEvent> appendedEvents = appendJournalDrafts(
                storedRun.key(), command.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot,
                storedRun,
                command.checkpoint(),
                highWatermark(storedRun.runId()),
                appendedEvents,
                false);
        return new SessionState.StartDelta(
                result,
                validatedEntries,
                SessionTreeState.refsOf(command.initialBatch().attachments()),
                appendedEvents);
    }

    /**
     * Attempts to claim execution ownership with a strictly incremented fencing generation.
     *
     * <p>Run revision is intentionally preserved on claim because ownership fencing uses
     * {@link ExecutionFence#generation()} while {@code revision} tracks committed state transitions.
     */
    Optional<StoredRun> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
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
        ExecutionFence newFence = new ExecutionFence(ownerId, nextGeneration, leaseUntil);
        RunState nextState = switch (run.state()) {
            case ACCEPTED, SUSPENDED, RUNNING -> RunState.RUNNING;
            case CANCEL_REQUESTED -> RunState.CANCEL_REQUESTED;
            default -> throw JaException.internalError(
                    "Unexpected claimable run state: " + run.state(), null);
        };
        StoredRun updated = copyRun(
                run,
                nextState,
                run.phase(),
                run.revision(),
                newFence,
                run.firstEntryId(),
                run.finalEntryId(),
                run.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now.truncatedTo(ChronoUnit.MILLIS),
                run.completedAt());
        runs.put(updated.runId(), updated);
        return Optional.of(updated);
    }

    /**
     * Renews an active, unexpired lease strictly matching {@code fence.ownerId()} and
     * {@code fence.generation()}, preserving ownership and extending {@code leaseUntil} even when
     * a durable cancellation intent awaits cooperative shutdown.
     */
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
                run,
                run.state(),
                run.phase(),
                run.revision(),
                renewResult.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                run.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.put(updated.runId(), updated);
        return new SessionState.RenewOutcome(renewResult, updated);
    }

    /**
     * Durably records a monotonic cancellation intent following {@link RunTransitionRules#planCancel}.
     *
     * <p>Never mutates {@code ownerId}, {@code generation}, or {@code run_revision} for live
     * non-terminal leases so in-flight non-{@code SAFE} tool results can still commit cleanly.
     */
    SessionState.CancelDelta requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        SessionSnapshot snapshot = tree.snapshot();
        RunKey runKey = request.runKey();
        StoredRun run = runs.get(runKey.runId());
        if (run == null || !run.key().equals(runKey)) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Unknown run: " + runKey.runId());
        }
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
            long nextRevision = run.revision();
            ExecutionFence nextFence = run.fence();
            ExecutionPhase nextPhase = run.phase();
            Instant completedAt = run.completedAt();
            if (plan.targetState().isTerminal()) {
                nextRevision = Math.addExact(run.revision(), 1L);
                nextFence = null;
                nextPhase = ExecutionPhase.FINALIZE_RUN;
                completedAt = now;
                checkpoints.remove(run.runId());
                clearCheckpoint = true;
                updatedSnapshot = tree.releaseActiveRunIfMatches(run.runId(), now);
            }
            updatedRun = new StoredRun(
                    run.key(),
                    plan.targetState(),
                    nextPhase,
                    nextRevision,
                    nextFence,
                    run.firstEntryId(),
                    run.finalEntryId(),
                    run.profile(),
                    run.accounting(),
                    run.outputContractId(),
                    run.outputContractFingerprint(),
                    run.parentSessionId(),
                    run.parentRunId(),
                    run.subrunDepth(),
                    run.errorCode(),
                    run.errorMessage(),
                    run.terminalResultJson(),
                    run.createdAt(),
                    now,
                    completedAt,
                    plan.effectiveIntent());
            runs.put(updatedRun.runId(), updatedRun);

            String eventType = plan.targetState() == RunState.CANCELLED
                    ? RunTransitionRules.EVENT_RUN_CANCELLED
                    : RunTransitionRules.EVENT_RUN_CANCEL_REQUESTED;
            JsonObject payload = JsonObject.builder()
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
                plan.toResult(runKey),
                persisted,
                updatedSnapshot,
                updatedRun,
                clearCheckpoint,
                cancelledSuspensions,
                appendedEvents);
    }

    /**
     * Executes one atomic {@link RunCommit} transaction across session, run, checkpoint, intent,
     * suspension, and journal state after full pre-mutation validation.
     */
    SessionState.CommitDelta commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        SessionSnapshot snapshot = tree.snapshot();
        RunKey runKey = commit.runKey();
        StoredRun run = runs.get(runKey.runId());
        if (run == null || !run.key().equals(runKey)) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Unknown run: " + runKey.runId());
        }
        // Check idempotent replay before terminal, fence, revision, and tip guards so retries of a
        // completed resolution (including TERMINATE_RUN) return the original committed outcome.
        if (commit instanceof RunCommit.ResolveUnknownOutcome resolve) {
            OutcomeResolutionRequest resolution = resolve.resolution();
            String resolutionFingerprint = RunTransitionRules.resolutionFingerprint(resolution);
            ResolutionBinding existingResolution = resolutionOperations.get(resolution.operationKey());
            if (existingResolution != null) {
                if (!existingResolution.fingerprint().equals(resolutionFingerprint)) {
                    throw new SessionConflictException(
                            snapshot.sessionId(),
                            "Resolution operationKey '" + resolution.operationKey()
                                    + "' was already used with a different disposition");
                }
                if (!existingResolution.runId().equals(run.runId())) {
                    throw new SessionConflictException(
                            snapshot.sessionId(),
                            "Resolution operationKey '" + resolution.operationKey()
                                    + "' was already bound to run '" + existingResolution.runId() + "'");
                }
                return new SessionState.CommitDelta(
                        new CommitResult(
                                snapshot,
                                run,
                                checkpoints.get(run.runId()),
                                highWatermark(run.runId()),
                                List.of(),
                                true),
                        List.of(),
                        List.of(),
                        false,
                        List.of(),
                        List.of(),
                        List.of(),
                        null,
                        null);
            }
        }
        if (run.state().isTerminal()) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Run is already terminal: " + runKey.runId());
        }
        Instant now = tree.nowMillis();
        // OUTCOME_UNKNOWN explicitly releases live execution leases and survives restarts, so human
        // disposition must only enforce owner/generation matching and expiry when an unexpired lease exists.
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
            case RunCommit.FinishRun c -> transitions.applyFinishRun(run, c, nextRevision, now);
            default -> throw JaException.internalError(
                    "Unsupported RunCommit variant: " + commit.getClass().getName(), null);
        };
    }

    /** Replays one atomic {@code run-start} record from JSONL. */
    void replayRunStart(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments,
            String operationKey,
            String requestFingerprint,
            StoredRun loggedRun,
            RunCheckpoint loggedCheckpoint,
            List<JournalEvent> loggedEvents) {
        transitions.replayRunStart(
                loggedSnapshot,
                loggedEntries,
                loggedAttachments,
                operationKey,
                requestFingerprint,
                loggedRun,
                loggedCheckpoint,
                loggedEvents);
    }

    /** Replays a {@code run-claim} or {@code run-renew} record from JSONL. */
    void replayRunLease(StoredRun loggedRun) {
        transitions.replayRunLease(loggedRun);
    }

    /** Replays one atomic {@code run-commit} record from JSONL. */
    void replayRunCommit(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments,
            StoredRun loggedRun,
            RunCheckpoint loggedCheckpoint,
            boolean clearCheckpoint,
            List<ToolIntent> loggedIntents,
            List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents,
            String resolutionOperationKey,
            String resolutionFingerprint) {
        transitions.replayRunCommit(
                loggedSnapshot,
                loggedEntries,
                loggedAttachments,
                loggedRun,
                loggedCheckpoint,
                clearCheckpoint,
                loggedIntents,
                loggedSuspensions,
                loggedEvents,
                resolutionOperationKey,
                resolutionFingerprint);
    }

    /** Replays one atomic {@code run-cancel} record from JSONL. */
    void replayRunCancel(
            SessionSnapshot loggedSnapshot,
            StoredRun loggedRun,
            boolean clearCheckpoint,
            List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents) {
        transitions.replayRunCancel(
                loggedSnapshot, loggedRun, clearCheckpoint, loggedSuspensions, loggedEvents);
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
            String owner = intentOwnerId(intent);
            String existingOwner = executionKeyOwners.putIfAbsent(intent.executionKey(), owner);
            if (existingOwner != null && !existingOwner.equals(owner)) {
                throw JaException.invalidArgument(
                        "Duplicate tool intent executionKey: " + intent.executionKey());
            }
        }
        intents.put(batchKey, List.copyOf(sorted));
    }

    void validateExecutionKeyAvailable(ToolIntent intent) {
        String existingOwner = executionKeyOwners.get(intent.executionKey());
        String candidateOwner = intentOwnerId(intent);
        if (existingOwner != null && !existingOwner.equals(candidateOwner)) {
            throw JaException.invalidArgument(
                    "Duplicate tool intent executionKey: " + intent.executionKey());
        }
    }

    /** Advances a stored checkpoint revision while preserving its existing accounting snapshot. */
    static RunCheckpoint advanceCheckpointRevision(RunCheckpoint current, long nextRevision) {
        return advanceCheckpointRevision(
                current, nextRevision, current == null ? null : current.accounting());
    }

    /**
     * Advances a checkpoint revision and aligns accounting with the transaction's durable run row.
     *
     * <p>Keeping these values equal lets recovery initialize its budget tracker from the exact
     * charges committed alongside a tool-intent transition.
     */
    static RunCheckpoint advanceCheckpointRevision(
            RunCheckpoint current, long nextRevision, RunAccounting accounting) {
        if (current == null) {
            return null;
        }
        return new RunCheckpoint(
                current.key(),
                nextRevision,
                current.phase(),
                current.turnIndex(),
                current.expectedTipEntryId(),
                current.assistantEntryId(),
                current.batchId(),
                current.profile(),
                current.turn(),
                accounting,
                current.output(),
                current.queues());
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

    static StoredRun copyRun(
            StoredRun base,
            RunState state,
            ExecutionPhase phase,
            long revision,
            ExecutionFence fence,
            String firstEntryId,
            String finalEntryId,
            RunAccounting accounting,
            String errorCode,
            String errorMessage,
            JsonObject terminalResultJson,
            Instant updatedAt,
            Instant completedAt) {
        return new StoredRun(
                base.key(),
                state,
                phase,
                revision,
                fence,
                firstEntryId,
                finalEntryId,
                base.profile(),
                accounting,
                base.outputContractId(),
                base.outputContractFingerprint(),
                base.parentSessionId(),
                base.parentRunId(),
                base.subrunDepth(),
                errorCode,
                errorMessage,
                terminalResultJson,
                base.createdAt(),
                updatedAt,
                completedAt,
                base.cancellation());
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

    private boolean isClaimable(StoredRun run, Instant now) {
        if (run.state().isTerminal() || run.state() == RunState.OUTCOME_UNKNOWN) {
            return false;
        }
        if (run.fence() != null && !run.fence().isExpiredAt(now)) {
            return false;
        }
        if (run.state() == RunState.SUSPENDED) {
            return suspensions.hasClaimableSuspension(run.runId());
        }
        return run.state() == RunState.ACCEPTED
                || run.state() == RunState.RUNNING
                || run.state() == RunState.CANCEL_REQUESTED;
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        SessionSnapshot snapshot = tree.snapshot();
        RunKey runKey = command.runKey();
        StoredRun run = runs.get(runKey.runId());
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

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    List<RunCommand> markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(commandIds, "commandIds");
        Objects.requireNonNull(now, "now");
        if (commandIds.isEmpty()) {
            return List.of();
        }
        SessionSnapshot snapshot = tree.snapshot();
        StoredRun run = runs.get(runKey.runId());
        if (run == null || !run.key().equals(runKey)) {
            throw new SessionConflictException(
                    snapshot.sessionId(), "Unknown run: " + runKey.runId());
        }
        RunTransitionRules.verifyActiveFence(snapshot, run, fence, now);
        List<RunCommand> runCommands = commands.get(runKey.runId());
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

    private static String intentOwnerId(ToolIntent intent) {
        return intent.run().runId() + ":" + intent.batchId() + ":" + intent.callIndex();
    }

    /** Composite key scoping command idempotency per run inside one session. */
    private record RunCommandOpKey(String runId, String operationKey) {
    }

    /** Stored idempotency binding for outcome-resolution submissions. */
    private record ResolutionBinding(String fingerprint, String runId) {
    }
}
