/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.execution.internal.ToolBatchPreflight;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates durable abort commits, ambiguous side-effect detection, parking runs as {@code OUTCOME_UNKNOWN}, and terminal compensation transitions.
 *
 * @author kongweiguang
 */
final class SessionAbortCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionAbortCoordinator.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionAbortCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /** Requests cooperative and durable cancellation of a live, suspended, or durable run in this session. */
    void abortRun(String runId, String reason) {
        Objects.requireNonNull(runId, "runId");
        DefaultAgentRun<?> target;
        synchronized (state.stateLock) {
            target = state.liveOrSuspendedLocked(runId);
        }
        if (target != null) {
            target.abort(reason);
            return;
        }
        Optional<StoredRun> stored = session.deps.runStore().findRun(RunKey.of(session.key, runId));
        if (stored.isPresent() && !stored.get().state().isTerminal()) {
            DefaultAgentRun<?> restored = DefaultAgentRun.restoredSnapshot(
                    stored.get(),
                    session.profileSupport.resolveRegisteredContract(stored.get()),
                    session.deps.liveEventChannel(),
                    session.deps.streamEpoch(),
                    session.deps.clock(),
                    this::abortHandle);
            state.wireLiveSequence(restored);
            abortHandle(restored, reason);
        }
    }

    /**
     * Handles abort requests ensuring single terminal-commit ownership without ever borrowing
     * another instance's live lease or discarding unresolved non-SAFE side effects.
     */
    void abortHandle(DefaultAgentRun<?> run, String reason) {
        RunKey runKey = run.runKey();
        if (run.state().isTerminal()) {
            session.deps.executionAdmission().releaseRun(runKey);
            return;
        }
        if (run.state() == RunState.OUTCOME_UNKNOWN) {
            throw JaException.runOutcomeUnknown(
                    "Cannot abort a run in OUTCOME_UNKNOWN; resolve it via "
                            + "resolveUnknownOutcome(TERMINATE_RUN)");
        }
        String safeReason = SensitiveDataSanitizer.sanitizeDiagnostic(
                normalizeAbortReason(reason), AgentSession.MAX_DIAGNOSTIC_CHARS);
        commitDurableAbort(run, safeReason, true);
    }

    /**
     * Signals a matching local executor after durable intent commit without holding the session lock.
     *
     * <p>Cancellation listeners may wake tool execution and re-enter session code, so the signal
     * must stay outside {@link SessionObserverRegistry#stateLock}.
     */
    boolean cancelLocallyActiveRun(RunKey runKey, String safeReason) {
        DefaultAgentRun<?> active;
        synchronized (state.stateLock) {
            active = state.activeRun != null && state.activeRun.runKey().equals(runKey) ? state.activeRun : null;
        }
        if (active == null) {
            return false;
        }
        active.cancellationSource().cancel(safeReason);
        return true;
    }

    /**
     * Commits durable cancellation with strict fence ownership checks, claiming a fresh fence when
     * the stored fence is absent or expired, and parking ambiguous non-SAFE in-flight intents as
     * {@code OUTCOME_UNKNOWN} instead of losing side-effect accounting.
     */
    void commitDurableAbort(
            DefaultAgentRun<?> run, String safeReason, boolean skipIfLocallyActive) {
        commitDurableAbort(run, safeReason, skipIfLocallyActive, null);
    }

    void commitDurableAbort(
            DefaultAgentRun<?> run,
            String safeReason,
            boolean skipIfLocallyActive,
            ExecutionSegment originatingSegment) {
        RunKey runKey = run.runKey();
        String cancelOpKey = "abort:" + runKey.runId();
        try {
            // Always persist durable cancellation intent first so cross-node owners observe it
            // via RenewResult.CANCEL_REQUESTED instead of silently dropping remote abort calls.
            CancelResult cancelResult = session.deps.runStore().requestCancel(
                    new CancelRequest(runKey, cancelOpKey, "user:abort", safeReason));
            if (cancelResult.terminal()) {
                Optional<StoredRun> terminalOpt = session.deps.runStore().findRun(runKey);
                if (terminalOpt.isPresent() && terminalOpt.get().state().isTerminal()) {
                    completeFromStoredTerminal(run, terminalOpt.get(), safeReason);
                } else {
                    session.deps.executionAdmission().releaseRun(runKey);
                }
                return;
            }
            if (cancelResult.state() == RunState.OUTCOME_UNKNOWN) {
                transitionHandleToOutcomeUnknown(run);
                throw JaException.runOutcomeUnknown(
                        "Cannot abort a run in OUTCOME_UNKNOWN; resolve it via "
                                + "resolveUnknownOutcome(TERMINATE_RUN)");
            }
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.RUN_OUTCOME_UNKNOWN) {
                throw error;
            }
            LOGGER.warn(
                    "Failed to record cancel intent for run {} in session {}: {}",
                    run.runId(),
                    session.sessionId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
            throw error;
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Failed to record cancel intent for run {} in session {}: {}",
                    run.runId(),
                    session.sessionId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
            throw error;
        }
        if (skipIfLocallyActive && cancelLocallyActiveRun(runKey, safeReason)) {
            return;
        }
        try {
            for (int attempt = 0; attempt < AgentSession.MAX_ABORT_CAS_ATTEMPTS; attempt++) {
                if (session.resumeCoordinator.isSegmentSuperseded(runKey.runId(), originatingSegment)) {
                    return;
                }
                if (skipIfLocallyActive && cancelLocallyActiveRun(runKey, safeReason)) {
                    return;
                }
                Optional<StoredRun> storedOpt = session.deps.runStore().findRun(runKey);
                if (storedOpt.isEmpty()) {
                    session.deps.executionAdmission().releaseRun(runKey);
                    return;
                }
                StoredRun stored = storedOpt.get();
                if (stored.state().isTerminal()) {
                    completeFromStoredTerminal(run, stored, safeReason);
                    return;
                }
                if (stored.state() == RunState.OUTCOME_UNKNOWN) {
                    transitionHandleToOutcomeUnknown(run);
                    throw JaException.runOutcomeUnknown(
                            "Cannot abort a run in OUTCOME_UNKNOWN; resolve it via "
                                    + "resolveUnknownOutcome(TERMINATE_RUN)");
                }
                Instant now = session.deps.clock().instant();
                ExecutionFence storedFence = stored.fence();
                if (storedFence != null
                        && !session.deps.instanceId().equals(storedFence.ownerId())
                        && !storedFence.isExpiredAt(now)) {
                    // Durable CancellationIntent is already persisted above; never steal another
                    // node's live lease. Its SegmentLease observes CANCEL_REQUESTED and cleans up.
                    return;
                }
                if (stored.state() == RunState.SUSPENDED) {
                    cancelSuspensionIfPresent(runKey, safeReason, now, false);
                }
                ExecutionFence effectiveFence;
                boolean claimedNow = false;
                if (storedFence == null || storedFence.isExpiredAt(now)) {
                    effectiveFence = session.deps.runStore()
                            .claim(runKey, session.deps.instanceId(), now, now.plus(session.deps.leaseDuration()))
                            .orElse(null);
                    if (effectiveFence == null) {
                        return;
                    }
                    claimedNow = true;
                } else {
                    if (originatingSegment != null
                            && (originatingSegment.fence() == null
                                    || !originatingSegment.fence().equals(storedFence)
                                    || session.resumeCoordinator.isSegmentSuperseded(runKey.runId(), originatingSegment))) {
                        // A newer local segment owns the live lease; never finalize using its fence.
                        return;
                    }
                    effectiveFence = storedFence;
                }
                if (claimedNow) {
                    stored = session.deps.runStore().findRun(runKey).orElse(stored);
                    if (stored.state().isTerminal()) {
                        completeFromStoredTerminal(run, stored, safeReason);
                        return;
                    }
                    if (stored.state() == RunState.OUTCOME_UNKNOWN) {
                        transitionHandleToOutcomeUnknown(run);
                        throw JaException.runOutcomeUnknown(
                                "Cannot abort a run in OUTCOME_UNKNOWN; resolve it via "
                                        + "resolveUnknownOutcome(TERMINATE_RUN)");
                    }
                }
                try {
                    String tipEntryId = session.profileSupport.snapshot().tipEntryId();
                    RunCheckpoint existingCp = session.deps.runStore().findCheckpoint(runKey).orElse(null);
                    AbortToolContext toolContext = resolveToolCatalogOrNull(existingCp, stored);
                    ToolCatalog toolCatalog = toolContext == null
                            ? null
                            : toolContext.toolCatalog();
                    ApprovalPolicy abortApprovalPolicy = toolContext == null
                            ? null
                            : toolContext.approvalPolicy();
                    ToolIntent ambiguousIntent = findAmbiguousSideEffectIntent(
                            runKey, existingCp, toolCatalog, abortApprovalPolicy);
                    if (ambiguousIntent != null) {
                        parkAsOutcomeUnknown(
                                run,
                                stored,
                                existingCp,
                                tipEntryId,
                                effectiveFence,
                                toolCatalog,
                                abortApprovalPolicy);
                        throw JaException.runOutcomeUnknown(
                                "Cannot cancel run '" + runKey.runId()
                                        + "' while non-replay-safe tool intent '"
                                        + ambiguousIntent.intentId() + "' is "
                                        + ambiguousIntent.state()
                                        + "; resolve it via resolveUnknownOutcome(...)");
                    }
                    if (stored.state() != RunState.CANCEL_REQUESTED
                            && !stored.state().canTransitionTo(RunState.CANCELLED)
                            && stored.state().canTransitionTo(RunState.CANCEL_REQUESTED)) {
                        RunCheckpoint cancelCp = buildTransitionCheckpoint(
                                runKey,
                                stored,
                                existingCp,
                                tipEntryId,
                                ExecutionPhase.FINALIZE_RUN);
                        stored = session.deps.runStore().commit(new RunCommit.AdvancePhase(
                                runKey,
                                stored.revision(),
                                tipEntryId,
                                effectiveFence,
                                ExecutionPhase.FINALIZE_RUN,
                                RunState.CANCEL_REQUESTED,
                                cancelCp,
                                List.of(), List.of())).run();
                    }
                    RunAccounting carriedAccounting;
                    synchronized (state.stateLock) {
                        if (originatingSegment != null
                                && (state.latestPublishedSegmentByRunId.get(runKey.runId()) != originatingSegment
                                        || (state.activeRun != null
                                                && state.activeRun.runId().equals(runKey.runId())
                                                && state.activeSegment != null
                                                && state.activeSegment != originatingSegment))) {
                            return;
                        }
                        carriedAccounting = state.carriedCompactionAccounting.get(runKey.runId());
                        if (state.activeRun != null
                                && state.activeRun.runId().equals(runKey.runId())
                                && state.activeSegment != null) {
                            RunAccounting segCarried = state.activeSegment.carriedAccounting() != null
                                    ? state.activeSegment.carriedAccounting()
                                    : state.activeSegment.seededInitialAccounting();
                            carriedAccounting = ExecutionSegment.mergeCarriedAccounting(
                                    carriedAccounting, segCarried);
                        }
                    }
                    RunAccounting finalAccounting = ExecutionSegment.mergeCarriedAccounting(
                            stored.accounting(), carriedAccounting);
                    StoredRun terminal = new StoredRun(
                            runKey,
                            RunState.CANCELLED,
                            ExecutionPhase.FINALIZE_RUN,
                            Math.addExact(stored.revision(), 1L),
                            null,
                            stored.firstEntryId(),
                            stored.finalEntryId(),
                            stored.profile(),
                            finalAccounting,
                            stored.outputContractId(),
                            stored.outputContractFingerprint(),
                            stored.parentSessionId(),
                            stored.parentRunId(),
                            stored.subrunDepth(),
                            JaException.cancelled(safeReason).code(),
                            safeReason,
                            null,
                            stored.createdAt(),
                            now,
                            now,
                            stored.cancellation());
                    CommitResult finishCommit = session.deps.runStore().commit(new RunCommit.FinishRun(
                            runKey,
                            stored.revision(),
                            tipEntryId,
                            effectiveFence,
                            EntryBatch.of(List.of()),
                            terminal,
                            terminal.errorCode(),
                            safeReason,
                            null,
                            List.of(RunTransitionRules.terminalMilestoneDraft(
                                    RunState.CANCELLED,
                                    JaErrorCode.CANCELLED.code(),
                                    safeReason,
                                    safeReason,
                                    "user:abort",
                                    cancelOpKey))));
                    run.onCommittedEvents(finishCommit.appendedEvents());
                    AgentResult<Object> result = new AgentResult<>(
                            runKey,
                            RunState.CANCELLED,
                            null,
                            null,
                            finalAccounting.consumedUsage(),
                            finalAccounting,
                            finalAccounting.turnCount(),
                            finalAccounting.activeDuration(),
                            JaException.cancelled(safeReason),
                            safeReason);
                    state.completeAllObservers(runKey, result, run, finishCommit.appendedEvents());
                    return;
                } catch (SessionConflictException conflict) {
                    Optional<StoredRun> latestOpt = session.deps.runStore().findRun(runKey);
                    if (latestOpt.isEmpty()) {
                        session.deps.executionAdmission().releaseRun(runKey);
                        return;
                    }
                    StoredRun latest = latestOpt.get();
                    if (latest.state().isTerminal()) {
                        completeFromStoredTerminal(run, latest, safeReason);
                        return;
                    }
                    if (convergedAfterAbortConflict(latest, effectiveFence)) {
                        LOGGER.debug(
                                "Abort converged cleanly after conflict for run {} in session {}",
                                run.runId(),
                                session.sessionId());
                        return;
                    }
                    if (attempt + 1 >= AgentSession.MAX_ABORT_CAS_ATTEMPTS) {
                        LOGGER.debug(
                                "Abort exhausted CAS retries for run {} in session {}: {}",
                                run.runId(),
                                session.sessionId(),
                                SensitiveDataSanitizer.sanitizeDiagnostic(
                                        SessionLifecycleCoordinator.extractMessage(conflict), AgentSession.MAX_DIAGNOSTIC_CHARS));
                    }
                }
            }
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.RUN_OUTCOME_UNKNOWN) {
                throw error;
            }
            LOGGER.warn(
                    "Failed to durably abort run {} in session {}: {}",
                    run.runId(),
                    session.sessionId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Failed to durably abort run {} in session {}: {}",
                    run.runId(),
                    session.sessionId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
        }
    }

    /** Cancels an open (or ready when locally owned) suspension batch prior to abort convergence. */
    void cancelSuspensionIfPresent(
            RunKey runKey, String safeReason, Instant now, boolean openOnly) {
        Optional<SuspensionBatch> openBatch = session.deps.suspensionStore().findOpen(runKey);
        if (openBatch.isEmpty()) {
            return;
        }
        SuspensionState state = openBatch.get().state();
        if (state == SuspensionState.OPEN || (!openOnly && state == SuspensionState.READY)) {
            session.deps.suspensionStore().cancelOpen(runKey, "user:abort", safeReason, now);
        }
    }

    /** Catalog and effective approval policy captured together for one durable abort attempt. */
    record AbortToolContext(ToolCatalog toolCatalog, ApprovalPolicy approvalPolicy) {
    }

    /**
     * Resolves the pinned profile, active authorization, and merged catalog once per abort attempt.
     * Lookup failure returns {@code null} so callers fail closed and treat running intents as ambiguous.
     */
    AbortToolContext resolveToolCatalogOrNull(RunCheckpoint checkpoint, StoredRun stored) {
        try {
            RunProfileSnapshot snapshot = checkpoint != null
                    ? checkpoint.profile()
                    : stored.profile();
            ResolvedRunProfile resolvedProfile = session.profileSupport.resolvedProfileFor(snapshot);
            RunEngine.TurnCatalogSnapshot catalogSnapshot =
                    session.deps.turnCatalogSnapshotSupplier().apply(resolvedProfile.definition());
            return catalogSnapshot == null
                    ? null
                    : new AbortToolContext(
                            catalogSnapshot.toolCatalog(),
                            resolvedProfile.effectiveApprovalPolicy());
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Failed to resolve tool catalog during durable abort for run {}: {}",
                    stored.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
            return null;
        }
    }

    /**
     * Returns whether an intent must block direct cancellation using the shared
     * {@link ToolIntent#canSafeReplay} contract; missing catalogs, missing tools, or drifted
     * fingerprints fail closed as ambiguous.
     */
    boolean isAmbiguousSideEffectIntent(
            ToolIntent intent, ToolCatalog toolCatalog, ApprovalPolicy approvalPolicy) {
        if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
            return true;
        }
        if (intent.state() != ToolIntentState.RUNNING) {
            return false;
        }
        if (intent.replayPolicy() != ReplayPolicy.SAFE) {
            return true;
        }
        AgentTool tool = toolCatalog == null
                ? null
                : toolCatalog.find(intent.toolName()).orElse(null);
        if (tool == null) {
            return true;
        }
        if (approvalPolicy == null) {
            return true;
        }
        String fingerprint = ToolBatchPreflight.computeToolFingerprint(tool, approvalPolicy);
        return !intent.canSafeReplay(tool.flags().replayPolicy(), fingerprint, true);
    }

    /** Returns the first tool intent that is {@code OUTCOME_UNKNOWN} or not replay-safe. */
    ToolIntent findAmbiguousSideEffectIntent(
            RunKey runKey,
            RunCheckpoint checkpoint,
            ToolCatalog toolCatalog,
            ApprovalPolicy approvalPolicy) {
        if (checkpoint == null || checkpoint.batchId() == null) {
            return null;
        }
        for (ToolIntent intent : session.deps.runStore().findIntents(runKey, checkpoint.batchId())) {
            if (isAmbiguousSideEffectIntent(intent, toolCatalog, approvalPolicy)) {
                return intent;
            }
        }
        return null;
    }

    /**
     * Parks a run with ambiguous side effects in {@code OUTCOME_UNKNOWN} using a held fence,
     * transitioning any ambiguous {@code RUNNING} intents to {@code OUTCOME_UNKNOWN} first so
     * operator reconciliation can legally resolve them against the exact same catalog snapshot.
     */
    void parkAsOutcomeUnknown(
            DefaultAgentRun<?> run,
            StoredRun stored,
            RunCheckpoint existingCp,
            String tipEntryId,
            ExecutionFence effectiveFence,
            ToolCatalog toolCatalog,
            ApprovalPolicy approvalPolicy) {
        StoredRun current = stored;
        String batchId = existingCp != null ? existingCp.batchId() : null;
        List<ToolIntent> unknownIntents = new ArrayList<>();
        List<PendingToolUnknownEvent> pendingToolEvents = new ArrayList<>();
        if (batchId != null) {
            String reason = "Non-replay-safe tool intent cannot be cancelled automatically";
            for (ToolIntent intent : session.deps.runStore().findIntents(current.key(), batchId)) {
                if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                    unknownIntents.add(intent);
                    continue;
                }
                if (intent.state() == ToolIntentState.RUNNING
                        && isAmbiguousSideEffectIntent(intent, toolCatalog, approvalPolicy)) {
                    CommitResult intentCommit = session.deps.runStore().commit(
                            new RunCommit.CommitToolIntentResult(
                                    current.key(),
                                    current.revision(),
                                    tipEntryId,
                                    effectiveFence,
                                    intent.batchId(),
                                    intent.callIndex(),
                                    ToolIntentState.OUTCOME_UNKNOWN,
                                    null,
                                    List.of(RunTransitionRules.toolOutcomeUnknownDraft(
                                            intent.batchId(),
                                            intent.callIndex(),
                                            intent.toolCallId(),
                                            intent.toolName(),
                                            intent.executionKey(),
                                            reason)), null));
                    current = intentCommit.run();
                    unknownIntents.add(intent);
                    Long toolCursor = findEventCursor(
                            intentCommit.appendedEvents(), "tool.outcome_unknown");
                    pendingToolEvents.add(new PendingToolUnknownEvent(
                            new AgentEvent.ToolOutcomeUnknown(
                                    current.key(),
                                    intent.batchId(),
                                    intent.callIndex(),
                                    intent.toolCallId(),
                                    intent.toolName(),
                                    intent.executionKey(),
                                    reason),
                            toolCursor));
                }
            }
        }
        ExecutionPhase targetPhase = existingCp != null ? existingCp.phase() : current.phase();
        if (!current.state().canTransitionTo(RunState.OUTCOME_UNKNOWN)
                && current.state().canTransitionTo(RunState.CANCEL_REQUESTED)) {
            RunCheckpoint cancelCp = buildTransitionCheckpoint(
                    current.key(), current, existingCp, tipEntryId, targetPhase);
            current = session.deps.runStore().commit(new RunCommit.AdvancePhase(
                    current.key(),
                    current.revision(),
                    tipEntryId,
                    effectiveFence,
                    targetPhase,
                    RunState.CANCEL_REQUESTED,
                    cancelCp,
                    List.of(), List.of())).run();
        }
        RunCheckpoint unknownCp = buildTransitionCheckpoint(
                current.key(), current, existingCp, tipEntryId, targetPhase);
        CommitResult runUnknownCommit = session.deps.runStore().commit(new RunCommit.AdvancePhase(
                current.key(),
                current.revision(),
                tipEntryId,
                effectiveFence,
                targetPhase,
                RunState.OUTCOME_UNKNOWN,
                unknownCp,
                List.of(RunTransitionRules.runOutcomeUnknownDraft(batchId, unknownIntents)), List.of()));
        transitionHandleToOutcomeUnknown(run);
        for (PendingToolUnknownEvent pending : pendingToolEvents) {
            state.publishRunEvent(current.key(), pending.event(), pending.cursor());
        }
        if (batchId != null && !batchId.isBlank()) {
            List<String> toolCallIds = unknownIntents.stream()
                    .map(ToolIntent::toolCallId)
                    .toList();
            Long runUnknownCursor = findEventCursor(
                    runUnknownCommit.appendedEvents(), RunTransitionRules.EVENT_RUN_OUTCOME_UNKNOWN);
            state.publishRunEvent(
                    current.key(),
                    new AgentEvent.RunOutcomeUnknown(current.key(), batchId, toolCallIds),
                    runUnknownCursor);
        }
    }

    /** Finds the committed journal cursor for the first event matching {@code eventType}. */
    static Long findEventCursor(List<JournalEvent> appendedEvents, String eventType) {
        if (appendedEvents == null || appendedEvents.isEmpty()) {
            return null;
        }
        for (JournalEvent appended : appendedEvents) {
            if (eventType.equals(appended.eventType())) {
                return appended.cursor();
            }
        }
        return null;
    }

    /** Buffers a committed {@code ToolOutcomeUnknown} event until run parking succeeds. */
    record PendingToolUnknownEvent(AgentEvent.ToolOutcomeUnknown event, Long cursor) {
    }

    /** Builds the next checkpoint snapshot aligned with {@code stored.revision() + 1}. */
    static RunCheckpoint buildTransitionCheckpoint(
            RunKey runKey,
            StoredRun stored,
            RunCheckpoint existingCp,
            String tipEntryId,
            ExecutionPhase phase) {
        long nextRevision = Math.addExact(stored.revision(), 1L);
        if (existingCp != null) {
            return new RunCheckpoint(
                    existingCp.key(),
                    nextRevision,
                    phase,
                    existingCp.turnIndex(),
                    existingCp.expectedTipEntryId(),
                    existingCp.assistantEntryId(),
                    existingCp.batchId(),
                    existingCp.profile(),
                    existingCp.turn(),
                    existingCp.accounting(),
                    existingCp.output(),
                    existingCp.queues(),
                    existingCp.discoveredTools());
        }
        return new RunCheckpoint(
                runKey,
                nextRevision,
                phase,
                0,
                tipEntryId,
                null,
                null,
                stored.profile(),
                TurnSnapshot.initial(0),
                stored.accounting(),
                OutputProgress.none(),
                PendingQueues.empty(),
                List.of());
    }

    /** Completes all local observer handles from an already-terminal durable record and releases admission state. */
    void completeFromStoredTerminal(
            DefaultAgentRun<?> run, StoredRun stored, String fallbackReason) {
        AgentResult<?> existing = run != null ? run.terminalResult() : null;
        AgentResult<?> resolved;
        if (existing != null) {
            resolved = existing;
        } else {
            AgentResult<?> fromStore = session.deps.resultResolver().resolveWithRegisteredContract(stored);
            if (stored.state() != RunState.COMPLETED
                    && (stored.errorMessage() == null || stored.errorMessage().isBlank())
                    && fallbackReason != null
                    && !fallbackReason.isBlank()) {
                JaException baseFailure = fromStore.failure();
                JaException failure = baseFailure != null
                        ? JaException.of(
                                baseFailure.errorCode(),
                                baseFailure.retryable(),
                                baseFailure.httpStatus(),
                                baseFailure.retryAfter(),
                                fallbackReason,
                                null)
                        : (stored.state() == RunState.CANCELLED
                                ? JaException.cancelled(fallbackReason)
                                : JaException.internalError(fallbackReason, null));
                resolved = new AgentResult<>(
                        fromStore.runKey(),
                        fromStore.state(),
                        null,
                        null,
                        fromStore.usage(),
                        fromStore.accounting(),
                        fromStore.turnCount(),
                        fromStore.activeDuration(),
                        failure,
                        fallbackReason);
            } else {
                resolved = fromStore;
            }
        }
        if (existing == null && stored.state() == RunState.COMPLETED) {
            state.completeAllObserversFromStored(stored, resolved, run);
        } else {
            state.completeAllObservers(stored.key(), resolved, run);
        }
    }

    /** Transitions a local handle safely to {@code OUTCOME_UNKNOWN}, stepping via {@code CANCEL_REQUESTED} when required. */
    static void transitionHandleToOutcomeUnknown(DefaultAgentRun<?> run) {
        RunState current = run.state();
        if (current.isTerminal() || current == RunState.OUTCOME_UNKNOWN) {
            return;
        }
        if (!current.canTransitionTo(RunState.OUTCOME_UNKNOWN)
                && current.canTransitionTo(RunState.CANCEL_REQUESTED)) {
            run.transitionState(RunState.CANCEL_REQUESTED);
        }
        run.transitionState(RunState.OUTCOME_UNKNOWN);
    }

    /** Normalizes blank cancellation reasons to a safe non-blank diagnostic string. */
    static String normalizeAbortReason(String reason) {
        return reason == null || reason.isBlank() ? "Cancelled" : reason;
    }

    /** Returns whether a re-read after abort CAS conflict indicates another owner owns convergence. */
    boolean convergedAfterAbortConflict(StoredRun latest, ExecutionFence attemptedFence) {
        if (latest.state().isTerminal() || latest.state() == RunState.CANCEL_REQUESTED) {
            return true;
        }
        ExecutionFence currentFence = latest.fence();
        if (currentFence == null) {
            return false;
        }
        return !session.deps.instanceId().equals(currentFence.ownerId())
                || currentFence.generation() > attemptedFence.generation();
    }

    /** Completes observers using the real durable compensation commit accounting and journal cursors. */
    void completeFromCompensationCommit(
            DefaultAgentRun<?> run, CommitResult commit, Throwable error) {
        if (run.state().isTerminal()) {
            return;
        }
        StoredRun committed = commit.run();
        JaException failure = resolveCompensationFailure(committed, error);
        String safeReason = committed.errorMessage() != null
                ? SensitiveDataSanitizer.sanitizeDiagnostic(
                        committed.errorMessage(), AgentSession.MAX_DIAGNOSTIC_CHARS)
                : SensitiveDataSanitizer.sanitizeDiagnostic(
                        SessionLifecycleCoordinator.extractMessage(failure), AgentSession.MAX_DIAGNOSTIC_CHARS);
        RunAccounting accounting = committed.accounting() != null
                ? committed.accounting()
                : RunAccounting.ZERO;
        AgentResult<Object> result = new AgentResult<>(
                committed.key(),
                committed.state(),
                null,
                null,
                accounting.consumedUsage(),
                accounting,
                accounting.turnCount(),
                accounting.activeDuration(),
                failure,
                safeReason);
        state.completeAllObservers(committed.key(), result, run, commit.appendedEvents());
    }

    /** Preserves the durable error code committed by dispatch compensation instead of masking it as internal. */
    static JaException resolveCompensationFailure(StoredRun committed, Throwable error) {
        if (error instanceof JaException jaError) {
            return jaError;
        }
        String message = committed.errorMessage() != null
                ? committed.errorMessage()
                : SessionLifecycleCoordinator.extractMessage(error);
        String code = committed.errorCode();
        if (code != null && !code.isBlank()) {
            for (JaErrorCode value : JaErrorCode.values()) {
                if (value.code().equals(code) || value.name().equals(code)) {
                    Integer status = value == JaErrorCode.EXECUTION_REJECTED ? 403 : null;
                    return JaException.of(value, false, status, null, message, error);
                }
            }
        }
        return JaException.internalError(message, error);
    }

    /** Completes all local observers as failed when durable failure is confirmed. */
    void completeFailedUnexpectedly(DefaultAgentRun<?> run, Throwable error) {
        if (run.state().isTerminal()) {
            return;
        }
        JaException failure = error instanceof JaException jaError
                ? jaError
                : JaException.internalError(SessionLifecycleCoordinator.extractMessage(error), error);
        String safeReason = SensitiveDataSanitizer.sanitizeDiagnostic(
                SessionLifecycleCoordinator.extractMessage(failure), AgentSession.MAX_DIAGNOSTIC_CHARS);
        AgentResult<Object> result = new AgentResult<>(
                run.runKey(),
                RunState.FAILED,
                null,
                null,
                Usage.ZERO,
                RunAccounting.ZERO,
                0,
                Duration.ZERO,
                failure,
                safeReason);
        state.completeAllObservers(run.runKey(), result, run);
    }
}
