/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.execution.RecoveryValidationResult;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.execution.internal.RecoveryValidator;
import io.github.kongweiguang.ja.agent.execution.internal.RunDispatcher;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.trace.TraceContext;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates resuming suspended/ready/claimed runs, fenced segment dispatch, transient
 * initialization failure retries, and pre-admission cancellation cleanup.
 *
 * @author kongweiguang
 */
final class SessionResumeCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionResumeCoordinator.class);
    private static final int MAX_PENDING_RESUMES_PER_CLAIM = 16;

    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionResumeCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /**
     * Resumes a recoverable or {@code READY}-suspended run after pre-claim validation via
     * {@link RecoveryValidator}, dispatching onto the shared executor under a fresh permit.
     */
    void resumeRun(RunKey runKey) {
        executeResume(ResumeMode.EXPLICIT, runKey, null, null);
    }

    /**
     * Resumes a {@link RunState#PAUSED} run after a durable {@code RESUME} command has been
     * persisted. Uses {@code validateActiveAuthorization} so paused runs pass validation without
     * relaxing {@code RecoveryValidator}'s auto-recovery block on paused runs.
     */
    void resumePausedRun(RunKey runKey) {
        executeResume(ResumeMode.PAUSED, runKey, null, null);
    }

    /**
     * Resumes a {@code READY}-suspended run using permit-before-claim ordering and non-blocking
     * admission so a fast external answer arriving while the previous segment holds the session
     * slot defers cleanly and saturated nodes never waste leases.
     */
    void resumeReadyRun(RunKey runKey) {
        executeResume(ResumeMode.READY, runKey, null, null);
    }

    /**
     * Resumes a deferred {@code READY}-suspended or operator-resolved run transferring ownership of
     * a pre-acquired {@code runPermit} without re-enqueuing on contention.
     */
    void resumeWithPreAcquiredPermit(
            RunKey runKey, ExecutionAdmission.AdmissionPermit runPermit) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(runPermit, "runPermit");
        if (!session.key.equals(runKey.sessionKey()) || !session.deps.acceptsNewWork().getAsBoolean()) {
            runPermit.close();
            return;
        }
        executeResume(ResumeMode.PRE_ACQUIRED, runKey, null, runPermit);
    }

    /**
     * Dispatches an already-claimed execution fence (for example from {@code RunRecoveryScanner})
     * under a fresh local session permit and optional pre-acquired run permit.
     */
    void advanceClaimedRun(RunKey runKey, ExecutionFence fence) {
        advanceClaimedRun(runKey, fence, null);
    }

    /**
     * Dispatches an already-claimed execution fence transferring ownership of {@code runPermit}
     * (when provided by the recovery scanner) into {@link ExecutionSegment}.
     */
    void advanceClaimedRun(
            RunKey runKey,
            ExecutionFence fence,
            ExecutionAdmission.AdmissionPermit runPermit) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        if (!session.key.equals(runKey.sessionKey())) {
            if (runPermit != null) {
                runPermit.close();
            }
            throw JaException.invalidArgument("Run key does not belong to session " + session.sessionId());
        }
        executeResume(ResumeMode.CLAIMED, runKey, fence, runPermit);
    }

    /**
     * Unified resume choreography preserving each mode's exact admission, permit-acquisition order,
     * fence-claim, command-consumption, and lost-wakeup deferral semantics.
     */
    private void executeResume(
            ResumeMode mode,
            RunKey runKey,
            ExecutionFence suppliedFence,
            ExecutionAdmission.AdmissionPermit preAcquiredRunPermit) {
        if (mode.usesAdmissionGate) {
            validateRunKey(runKey);
            session.deps.beginAdmission().run();
            try {
                runResumePipeline(mode, runKey, suppliedFence, preAcquiredRunPermit);
            } finally {
                session.deps.endAdmission().run();
            }
            return;
        }
        runResumePipeline(mode, runKey, suppliedFence, preAcquiredRunPermit);
    }

    private void runResumePipeline(
            ResumeMode mode,
            RunKey runKey,
            ExecutionFence suppliedFence,
            ExecutionAdmission.AdmissionPermit preAcquiredRunPermit) {
        ExecutionAdmission.AdmissionPermit runPermit = preAcquiredRunPermit;
        SessionLifecycle.SessionPermit sessionPermit = null;
        boolean transferred = false;
        boolean deferForPermit = false;
        boolean redispatchAfterEviction = false;
        try {
            if (mode == ResumeMode.PAUSED || mode == ResumeMode.READY) {
                if (!session.deps.acceptsNewWork().getAsBoolean()) {
                    return;
                }
            }

            if (mode == ResumeMode.READY) {
                PermitOutcome outcome = tryAcquireSessionPermit(runKey, false, true, true);
                if (outcome instanceof PermitOutcome.Evicted) {
                    redispatchAfterEviction = true;
                    return;
                }
                if (outcome instanceof PermitOutcome.Busy) {
                    return;
                }
                sessionPermit = ((PermitOutcome.Acquired) outcome).permit();
            }

            if (mode == ResumeMode.PRE_ACQUIRED) {
                PermitOutcome outcome = tryAcquireSessionPermit(runKey, true, true, true);
                if (outcome instanceof PermitOutcome.Evicted) {
                    redispatchAfterEviction = true;
                    return;
                }
                if (outcome instanceof PermitOutcome.Busy) {
                    return;
                }
                sessionPermit = ((PermitOutcome.Acquired) outcome).permit();
            }

            ResolvedTarget target = resolveAndValidateTarget(mode, runKey, suppliedFence);
            if (target == null) {
                return;
            }

            if (mode == ResumeMode.EXPLICIT && !session.deps.acceptsNewWork().getAsBoolean()) {
                throw JaException.executionRejected(
                        "Agent runtime is not accepting run resumes (draining or closing)");
            }
            if (mode == ResumeMode.READY && !session.deps.acceptsNewWork().getAsBoolean()) {
                return;
            }

            if (runPermit == null) {
                Optional<ExecutionAdmission.AdmissionPermit> acquired =
                        session.deps.runDispatcher().tryAcquireNonBlockingRunPermit(session.key.tenantId());
                if (acquired.isEmpty()) {
                    if (mode == ResumeMode.EXPLICIT) {
                        throw JaException.executionRejected(
                                "No run admission permit available to resume run '" + runKey.runId() + "'");
                    }
                    if (mode == ResumeMode.PAUSED) {
                        session.deps.pendingResumeScheduler().enqueue(runKey);
                        return;
                    }
                    LOGGER.debug(
                            "Deferring {} for {} because no run permit is available",
                            mode.logLabel,
                            runKey);
                    deferForPermit = true;
                    return;
                }
                runPermit = acquired.get();
            }

            if (sessionPermit == null) {
                PermitOutcome outcome = tryAcquireSessionPermit(
                        runKey,
                        mode == ResumeMode.CLAIMED,
                        mode != ResumeMode.EXPLICIT,
                        mode == ResumeMode.CLAIMED);
                if (outcome instanceof PermitOutcome.Evicted) {
                    redispatchAfterEviction = true;
                    return;
                }
                if (outcome instanceof PermitOutcome.Busy) {
                    return;
                }
                sessionPermit = ((PermitOutcome.Acquired) outcome).permit();
                if (mode == ResumeMode.EXPLICIT && !session.deps.acceptsNewWork().getAsBoolean()) {
                    throw JaException.executionRejected(
                            "Agent runtime is not accepting run resumes (draining or closing)");
                }
            }

            Instant now = session.deps.clock().instant();
            ClaimedRun claimed = resolveFence(mode, runKey, target.stored(), suppliedFence, now);
            if (claimed == null) {
                return;
            }

            List<RunCommand> pendingResumes = mode == ResumeMode.PAUSED
                    ? pollPendingResumes(runKey)
                    : target.pendingResumes();
            consumePendingResumes(runKey, claimed.fence(), pendingResumes, now);

            transferred = publishAndDispatchSegment(
                    claimed.stored(), claimed.fence(), sessionPermit, runPermit);
        } finally {
            if (!transferred) {
                session.lifecycleCoordinator.closePermitsSafely(sessionPermit, runPermit);
                // Enqueue strictly AFTER releasing sessionPermit so the lost-wakeup probe in
                // AgentRuntime.enqueuePendingResume can acquire it without hitting SessionBusy.
                boolean shouldEnqueueDefer = mode == ResumeMode.READY && deferForPermit;
                boolean shouldEnqueueRetry = (deferForPermit || redispatchAfterEviction)
                        && session.deps.acceptsNewWork().getAsBoolean();
                if (shouldEnqueueDefer || shouldEnqueueRetry) {
                    session.deps.pendingResumeScheduler().enqueue(runKey);
                }
            }
        }
    }

    private void validateRunKey(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        if (!session.key.equals(runKey.sessionKey())) {
            throw JaException.invalidArgument("Run key does not belong to session " + session.sessionId());
        }
    }

    private PermitOutcome tryAcquireSessionPermit(
            RunKey runKey,
            boolean checkActiveRun,
            boolean markBusyOnContention,
            boolean redispatchOnEviction) {
        synchronized (state.stateLock) {
            if (checkActiveRun && state.activeRun != null && state.activeRun.runId().equals(runKey.runId())) {
                state.markPendingSignalLocked(runKey.runId(), SessionObserverRegistry.PendingSignal.RESUME_READY);
                return PermitOutcome.BUSY;
            }
            try {
                return new PermitOutcome.Acquired(session.lifecycle.acquire(SessionLifecycle.Operation.RUN));
            } catch (SessionBusyException busy) {
                if (!markBusyOnContention) {
                    throw busy;
                }
                state.markPendingSignalLocked(runKey.runId(), SessionObserverRegistry.PendingSignal.RESUME_READY);
                return PermitOutcome.BUSY;
            } catch (JaException closed) {
                if (redispatchOnEviction
                        && (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed())) {
                    return PermitOutcome.EVICTED;
                }
                throw closed;
            }
        }
    }

    private ResolvedTarget resolveAndValidateTarget(
            ResumeMode mode, RunKey runKey, ExecutionFence suppliedFence) {
        if (mode == ResumeMode.EXPLICIT || mode == ResumeMode.PAUSED) {
            StoredRun stored = session.deps.runStore().findRun(runKey)
                    .orElseThrow(() -> JaException.invalidArgument("Unknown run: " + runKey.runId()));
            if (mode == ResumeMode.PAUSED && stored.state() != RunState.PAUSED) {
                return null;
            }
            RunCheckpoint checkpoint = session.deps.runStore().findCheckpoint(runKey).orElse(null);
            RecoveryValidationResult validation;
            if (mode == ResumeMode.EXPLICIT) {
                SessionSnapshot header = session.profileSupport.snapshot();
                SuspensionBatch openSuspension = session.deps.suspensionStore().findOpen(runKey).orElse(null);
                validation = session.profileSupport.validateRecovery(
                        stored, checkpoint, header, openSuspension, runKey);
            } else {
                validation = session.deps.recoveryValidator()
                        .validateActiveAuthorization(stored, stored.profile(), checkpoint);
            }
            if (validation instanceof RecoveryValidationResult.Rejected rejected) {
                session.profileSupport.reportRecoveryRejection(runKey, stored, rejected, mode.rejectionLabel);
                throw SessionProfileSupport.recoveryRejectionException(runKey, rejected);
            }
            return new ResolvedTarget(stored, List.of());
        }

        Optional<StoredRun> storedOpt = session.deps.runStore().findRun(runKey);
        if (storedOpt.isEmpty() || storedOpt.get().state().isTerminal()) {
            return null;
        }
        StoredRun stored = storedOpt.get();
        if (mode == ResumeMode.CLAIMED) {
            Instant now = session.deps.clock().instant();
            if (!isValidClaimedFence(stored, suppliedFence, now)) {
                LOGGER.debug(
                        "Skipping stale advanceClaimedRun for {} (suppliedFence={}, durableFence={})",
                        runKey,
                        suppliedFence,
                        stored.fence());
                return null;
            }
            return new ResolvedTarget(stored, List.of());
        }

        if (mode == ResumeMode.PRE_ACQUIRED && stored.state() == RunState.OUTCOME_UNKNOWN) {
            return null;
        }
        Optional<SessionSnapshot> headerOpt = session.deps.sessionStore().find(session.key);
        if (headerOpt.isEmpty()) {
            return null;
        }
        RunCheckpoint checkpoint = session.deps.runStore().findCheckpoint(runKey).orElse(null);
        SuspensionBatch openSuspension = session.deps.suspensionStore().findOpen(runKey).orElse(null);
        if (mode == ResumeMode.PRE_ACQUIRED
                && stored.state() == RunState.SUSPENDED
                && (openSuspension == null || openSuspension.state() != SuspensionState.READY)) {
            return null;
        }
        List<RunCommand> pendingResumes = mode == ResumeMode.PRE_ACQUIRED && stored.state() == RunState.PAUSED
                ? pollPendingResumes(runKey)
                : List.of();
        RecoveryValidationResult validation = mode == ResumeMode.PRE_ACQUIRED
                ? session.profileSupport.validateRecovery(
                        stored, checkpoint, headerOpt.get(), openSuspension, runKey, !pendingResumes.isEmpty())
                : session.profileSupport.validateRecovery(
                        stored, checkpoint, headerOpt.get(), openSuspension, runKey);
        if (validation instanceof RecoveryValidationResult.Rejected rejected) {
            session.profileSupport.reportRecoveryRejection(runKey, stored, rejected, mode.rejectionLabel);
            return null;
        }
        return new ResolvedTarget(stored, pendingResumes);
    }

    private boolean isValidClaimedFence(StoredRun stored, ExecutionFence fence, Instant now) {
        return !fence.isExpiredAt(now)
                && session.deps.instanceId().equals(fence.ownerId())
                && stored.fence() != null
                && session.deps.instanceId().equals(stored.fence().ownerId())
                && stored.fence().generation() == fence.generation()
                && !stored.fence().isExpiredAt(now);
    }

    private ClaimedRun resolveFence(
            ResumeMode mode,
            RunKey runKey,
            StoredRun stored,
            ExecutionFence suppliedFence,
            Instant now) {
        if (mode == ResumeMode.CLAIMED) {
            return new ClaimedRun(stored, suppliedFence);
        }
        boolean allowLocalReuse = mode == ResumeMode.READY || mode == ResumeMode.PRE_ACQUIRED;
        if (allowLocalReuse && isLocallyReusableFence(stored, now)) {
            return new ClaimedRun(stored, stored.fence());
        }
        if (mode == ResumeMode.READY && !session.deps.acceptsNewWork().getAsBoolean()) {
            return null;
        }
        Optional<ExecutionFence> claimed = session.deps.runStore().claim(
                runKey, session.deps.instanceId(), now, now.plus(session.deps.leaseDuration()));
        if (claimed.isPresent()) {
            return new ClaimedRun(stored, claimed.get());
        }
        if (!allowLocalReuse) {
            return null;
        }
        return reconcileOwnedFenceAfterEmptyClaim(runKey, now)
                .map(owned -> new ClaimedRun(owned, owned.fence()))
                .orElse(null);
    }

    private List<RunCommand> pollPendingResumes(RunKey runKey) {
        return session.deps.runStore()
                .pollPendingCommands(runKey, RunCommandKind.RESUME, MAX_PENDING_RESUMES_PER_CLAIM);
    }

    private void consumePendingResumes(
            RunKey runKey, ExecutionFence fence, List<RunCommand> pendingResumes, Instant now) {
        if (pendingResumes.isEmpty()) {
            return;
        }
        List<String> resumeIds = pendingResumes.stream().map(RunCommand::commandId).toList();
        session.deps.runStore().markCommandsConsumed(runKey, fence, resumeIds, now);
    }

    private boolean publishAndDispatchSegment(
            StoredRun stored,
            ExecutionFence fence,
            SessionLifecycle.SessionPermit permit,
            ExecutionAdmission.AdmissionPermit runPermit) {
        TraceContext traceContext = session.deps.runDispatcher().captureTraceContext();
        DefaultAgentRun<?> run = state.reuseOrCreateLiveRun(stored, permit.cancellation());
        run.fence(fence);
        run.registerObservers();
        ExecutionSegment segment = new ExecutionSegment(
                run, fence, permit, runPermit, traceContext);
        boolean published;
        synchronized (state.stateLock) {
            published = state.tryPublishRunSegmentLocked(run, segment, permit, false);
        }
        if (!published) {
            SessionLifecycleCoordinator.settleUnpublishedRunForShutdown(run);
            return false;
        }
        dispatchSegment(run, segment);
        return true;
    }

    /** Re-checks fresh durable ownership after an empty claim to adopt an unexpired local fence. */
    Optional<StoredRun> reconcileOwnedFenceAfterEmptyClaim(RunKey runKey, Instant now) {
        return session.deps.runStore().findRun(runKey)
                .filter(refreshed -> isLocallyReusableFence(refreshed, now));
    }

    /** Returns whether {@code stored} is runnable and holds an unexpired fence owned by this runtime. */
    boolean isLocallyReusableFence(StoredRun stored, Instant now) {
        return stored != null
                && (stored.state() == RunState.ACCEPTED
                        || stored.state() == RunState.RUNNING
                        || stored.state() == RunState.CANCEL_REQUESTED)
                && stored.fence() != null
                && session.deps.instanceId().equals(stored.fence().ownerId())
                && !stored.fence().isExpiredAt(now);
    }

    /**
     * Schedules a run transitioned back to {@code RUNNING}/{@code CANCEL_REQUESTED} after manual
     * resolution through the retry-capable pending-resume pump so permit contention, active-segment
     * overlap, session eviction, and transient post-commit store errors all recover automatically.
     */
    void dispatchResolvedRun(StoredRun run) {
        if (!session.deps.acceptsNewWork().getAsBoolean()) {
            return;
        }
        session.deps.pendingResumeScheduler().enqueue(run.key());
    }

    /**
     * Submits one fenced {@link ExecutionSegment} through {@link RunDispatcher}, converging
     * pre-admission or during-park cancellation and only publishing local terminal state when
     * durable state confirms it.
     */
    void dispatchSegment(DefaultAgentRun<?> run, ExecutionSegment segment) {
        session.deps.runDispatcher().dispatch(
                segment,
                held -> {
                    boolean isLatestSegment;
                    synchronized (state.stateLock) {
                        isLatestSegment = state.latestPublishedSegmentByRunId.get(run.runId()) == held;
                        if (isLatestSegment) {
                            if (!held.isLeaseReacquireRequested() || held.hasDurableProgressCommitted()) {
                                state.initFailureRetryCounts.remove(run.runId());
                            }
                            if (held.carriedAccounting() != null) {
                                state.carriedCompactionAccounting.put(
                                        run.runId(),
                                        ExecutionSegment.mergeCarriedAccounting(
                                                state.carriedCompactionAccounting.get(run.runId()),
                                                held.carriedAccounting()));
                            } else if (held.isCarriedAccountingPersisted()) {
                                state.carriedCompactionAccounting.remove(run.runId());
                            }
                        }
                    }
                    if (!isLatestSegment) {
                        return;
                    }
                    boolean pendingCancel = run.consumePendingCancelWhileParking();
                    if (run.terminalResult() == null
                            && !run.state().isTerminal()
                            && (pendingCancel
                                    || run.state() == RunState.CANCEL_REQUESTED
                                    || run.cancellation().isCancelled())) {
                        finalizePreAdmissionCancel(run, held);
                    }
                },
                (held, error) -> reconcileUnexpectedExecutionFailure(held, run, error),
                (held, error, report) -> handlePostPersistDispatchFailure(run, error, report),
                held -> session.segmentCoordinator.onSegmentExited(run, held));
    }

    /**
     * Handles post-persist executor rejection according to the authoritative durable outcome,
     * preserving compensation commit accounting and keeping unresolved handles reconcilable.
     */
    void handlePostPersistDispatchFailure(
            DefaultAgentRun<?> run,
            Throwable error,
            RunDispatcher.DispatchFailureReport report) {
        RunDispatcher.DispatchFailureOutcome outcome = report.outcome();
        switch (outcome) {
            case DURABLY_FAILED -> {
                if (report.compensationCommit() != null) {
                    session.abortCoordinator.completeFromCompensationCommit(run, report.compensationCommit(), error);
                } else {
                    session.abortCoordinator.completeFailedUnexpectedly(run, error);
                }
            }
            case ALREADY_TERMINAL -> reconcileOrCompleteTerminal(run, error);
            case RECOVERABLE, OWNERSHIP_LOST, OUTCOME_UNKNOWN -> {
                boolean settled = retainReconcilableOrFailForShutdown(run);
                if (!settled) {
                    LOGGER.warn(
                            "Retaining reconcilable non-terminal handle for run {} after dispatch failure (outcome={})",
                            run.runId(),
                            outcome);
                }
            }
            default -> throw new IllegalStateException(
                    "Unhandled dispatch failure outcome: " + outcome);
        }
    }

    /** Reconciles an unexpected exception escaping {@code RunEngine.advance} against store state. */
    void reconcileUnexpectedExecutionFailure(
            ExecutionSegment segment, DefaultAgentRun<?> run, Throwable error) {
        try {
            Optional<StoredRun> storedOpt = session.deps.runStore().findRun(run.runKey());
            if (storedOpt.isPresent()) {
                StoredRun stored = storedOpt.get();
                if (stored.state().isTerminal()) {
                    synchronized (state.stateLock) {
                        state.initFailureRetryCounts.remove(run.runId());
                    }
                    session.abortCoordinator.completeFromStoredTerminal(
                            run, stored, SessionLifecycleCoordinator.extractMessage(error));
                    return;
                }
                if (!retainReconcilableOrFailForShutdown(run)) {
                    if (shouldScheduleInitFailureRetry(segment, stored.state(), error)) {
                        scheduleSegmentInitRetry(segment, run.runKey(), error);
                    } else {
                        LOGGER.warn(
                                "Unexpected execution error for non-terminal run {} (durable state={}); retaining reconcilable handle",
                                run.runId(),
                                stored.state());
                    }
                }
                return;
            }
        } catch (RuntimeException readError) {
            if (!retainReconcilableOrFailForShutdown(run)
                    && shouldScheduleInitFailureRetry(segment, null, error)) {
                scheduleSegmentInitRetry(segment, run.runKey(), error);
            }
            LOGGER.warn(
                    "Unable to verify durable state after execution error for run {}: {}",
                    run.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(readError), AgentSession.MAX_DIAGNOSTIC_CHARS));
            return;
        }
        // Durable row is absent: never fabricate local FAILED; end observation with C0409.
        JaException unknown = JaException.runAdmissionOutcomeUnknown(
                "Durable run record not found after unexpected execution failure for run '"
                        + run.runId() + "'; reconcile before retrying",
                error);
        state.completeExceptionallyAllObservers(run.runKey(), unknown, run);
    }

    /** Returns true when a failure happened strictly before side effects and may be retried safely. */
    boolean shouldScheduleInitFailureRetry(
            ExecutionSegment segment, RunState durableState, Throwable error) {
        if (segment == null
                || segment.isInitializationCompleted()
                || !session.deps.acceptsNewWork().getAsBoolean()) {
            return false;
        }
        if (durableState != null
                && durableState != RunState.ACCEPTED
                && durableState != RunState.RUNNING
                && durableState != RunState.CANCEL_REQUESTED) {
            return false;
        }
        return isTransientInitializationFailure(error);
    }

    /** Classifies transient pre-side-effect errors while excluding programming or conflict errors. */
    static boolean isTransientInitializationFailure(Throwable error) {
        if (error == null || error instanceof Error) {
            return false;
        }
        if (error instanceof SessionStorageException) {
            return true;
        }
        if (error instanceof JaException ja) {
            Throwable cause = ja.getCause();
            return cause instanceof RuntimeException runtimeCause
                    && isRetryableRuntimeCause(runtimeCause);
        }
        return error instanceof RuntimeException runtimeError && isRetryableRuntimeCause(runtimeError);
    }

    /** Excludes deterministic invalid-state, invalid-argument, missing-row, and conflict failures. */
    static boolean isRetryableRuntimeCause(RuntimeException cause) {
        return !(cause instanceof IllegalArgumentException)
                && !(cause instanceof IllegalStateException)
                && !(cause instanceof NullPointerException)
                && !(cause instanceof SessionNotFoundException)
                && !(cause instanceof SessionConflictException);
    }

    /** Schedules a bounded backoff retry after segment exit for a transient initialization failure. */
    void scheduleSegmentInitRetry(
            ExecutionSegment segment, RunKey runKey, Throwable error) {
        int attempt;
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                return;
            }
            attempt = state.initFailureRetryCounts.getOrDefault(runKey.runId(), 0);
            if (attempt >= AgentSession.MAX_INIT_FAILURE_RETRIES) {
                state.initFailureRetryCounts.remove(runKey.runId());
                LOGGER.warn(
                        "Segment initialization retry exhausted ({}) for run {}: {}",
                        AgentSession.MAX_INIT_FAILURE_RETRIES,
                        runKey.runId(),
                        SensitiveDataSanitizer.sanitizeDiagnostic(
                                SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
                return;
            }
            state.initFailureRetryCounts.put(runKey.runId(), attempt + 1);
        }
        long delayMillis = Math.min(
                AgentSession.INIT_FAILURE_RETRY_MAX_MILLIS,
                AgentSession.INIT_FAILURE_RETRY_BASE_MILLIS << Math.min(attempt, 5));
        LOGGER.debug(
                "Scheduling initialization retry for run {} (attempt {}/{}) in {}ms: {}",
                runKey.runId(),
                attempt + 1,
                AgentSession.MAX_INIT_FAILURE_RETRIES,
                delayMillis,
                SensitiveDataSanitizer.sanitizeDiagnostic(
                        SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
        segment.afterExit(() -> {
            if (session.deps.acceptsNewWork().getAsBoolean()) {
                session.deps.pendingResumeScheduler().scheduleRetry(runKey, delayMillis);
            }
        });
    }

    /** Completes a run from its actual durable terminal record when already terminal on store. */
    void reconcileOrCompleteTerminal(DefaultAgentRun<?> run, Throwable error) {
        try {
            Optional<StoredRun> storedOpt = session.deps.runStore().findRun(run.runKey());
            if (storedOpt.isPresent() && storedOpt.get().state().isTerminal()) {
                session.abortCoordinator.completeFromStoredTerminal(
                        run, storedOpt.get(), SessionLifecycleCoordinator.extractMessage(error));
                return;
            }
        } catch (RuntimeException readError) {
            retainReconcilableOrFailForShutdown(run);
            LOGGER.debug(
                    "Failed loading already-terminal run {} after dispatch failure: {}",
                    run.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(readError), AgentSession.MAX_DIAGNOSTIC_CHARS));
            return;
        }
        retainReconcilableOrFailForShutdown(run);
    }

    /**
     * Retains a non-terminal handle for reconciliation, or immediately settles it with {@code C0409}
     * if session shutdown has already started.
     */
    boolean retainReconcilableOrFailForShutdown(DefaultAgentRun<?> run) {
        boolean settleForShutdown;
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosed()) {
                settleForShutdown = true;
            } else {
                settleForShutdown = false;
                state.reconcilableRunsById.put(run.runId(), run);
                state.registerObserverLocked(run);
            }
        }
        if (settleForShutdown) {
            run.failObservation(SessionLifecycleCoordinator.shutdownObservationError());
        }
        return settleForShutdown;
    }

    /** Returns whether {@code originatingSegment} no longer owns execution for {@code runId}. */
    boolean isSegmentSuperseded(String runId, ExecutionSegment originatingSegment) {
        if (originatingSegment == null) {
            return false;
        }
        synchronized (state.stateLock) {
            return state.latestPublishedSegmentByRunId.get(runId) != originatingSegment
                    || (state.activeRun != null
                            && state.activeRun.runId().equals(runId)
                            && state.activeSegment != null
                            && state.activeSegment != originatingSegment);
        }
    }

    /**
     * Durably finalizes cancellation when {@link RunEngine#advance} returned before completing a
     * handle (for example cancelled while blocked on execution admission or during
     * {@code PrepareToolBatch}).
     */
    void finalizePreAdmissionCancel(DefaultAgentRun<?> run, ExecutionSegment originatingSegment) {
        if (isSegmentSuperseded(run.runId(), originatingSegment)) {
            return;
        }
        String safeReason = SessionAbortCoordinator.normalizeAbortReason(run.cancellation().reason());
        Optional<StoredRun> storedOpt = session.deps.runStore().findRun(run.runKey());
        if (storedOpt.isEmpty()) {
            // Durable row is absent: never fabricate local CANCELLED; end observation with C0409.
            JaException unknown = JaException.runAdmissionOutcomeUnknown(
                    "Durable run record not found while finalizing cancellation for run '"
                            + run.runId() + "'; reconcile before retrying",
                    null);
            state.completeExceptionallyAllObservers(run.runKey(), unknown, run);
            return;
        }
        StoredRun stored = storedOpt.get();
        if (stored.state().isTerminal()) {
            session.abortCoordinator.completeFromStoredTerminal(run, stored, safeReason);
            return;
        }
        if (stored.state() == RunState.OUTCOME_UNKNOWN) {
            if (!run.isShutdownRequested() && stored.cancellation() == null) {
                try {
                    CancelResult requested = session.deps.runStore().requestCancel(new CancelRequest(
                            run.runKey(),
                            "abort:" + run.runId(),
                            "user:abort",
                            safeReason));
                    if (requested.terminal()) {
                        session.deps.runStore().findRun(run.runKey())
                                .filter(terminal -> terminal.state().isTerminal())
                                .ifPresent(terminal -> session.abortCoordinator.completeFromStoredTerminal(run, terminal, safeReason));
                        return;
                    }
                    Optional<StoredRun> latest = session.deps.runStore().findRun(run.runKey());
                    if (latest.isPresent()) {
                        stored = latest.get();
                        if (stored.state().isTerminal()) {
                            session.abortCoordinator.completeFromStoredTerminal(run, stored, safeReason);
                            return;
                        }
                        if (stored.state() != RunState.OUTCOME_UNKNOWN) {
                            session.abortCoordinator.commitDurableAbort(run, safeReason, false, originatingSegment);
                            return;
                        }
                    }
                } catch (RuntimeException error) {
                    LOGGER.warn(
                            "Failed to preserve cancel intent for outcome-unknown run {}: {}",
                            run.runId(),
                            SensitiveDataSanitizer.sanitizeDiagnostic(
                                    SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
                }
            }
            SessionAbortCoordinator.transitionHandleToOutcomeUnknown(run);
            return;
        }
        if (run.isShutdownRequested()
                || (stored.state() == RunState.SUSPENDED
                        && (session.lifecycle.isClosing() || session.lifecycle.isClosed()))) {
            return;
        }
        try {
            session.abortCoordinator.commitDurableAbort(run, safeReason, false, originatingSegment);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.RUN_OUTCOME_UNKNOWN) {
                LOGGER.warn(
                        "Refused pre-admission cancel for run {} due to unresolved side effect: {}",
                        run.runId(),
                        SensitiveDataSanitizer.sanitizeDiagnostic(
                                SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
                return;
            }
            throw error;
        }
    }

    private enum ResumeMode {
        EXPLICIT(true, "explicit resume", "explicit resume"),
        PAUSED(true, "paused resume", "paused resume"),
        READY(true, "READY resume", "READY resume"),
        PRE_ACQUIRED(false, "deferred resume", "deferred resume"),
        CLAIMED(false, "advanceClaimedRun", "advanceClaimedRun");

        private final boolean usesAdmissionGate;
        private final String logLabel;
        private final String rejectionLabel;

        ResumeMode(boolean usesAdmissionGate, String logLabel, String rejectionLabel) {
            this.usesAdmissionGate = usesAdmissionGate;
            this.logLabel = logLabel;
            this.rejectionLabel = rejectionLabel;
        }
    }

    private sealed interface PermitOutcome {
        PermitOutcome BUSY = new Busy();
        PermitOutcome EVICTED = new Evicted();

        record Acquired(SessionLifecycle.SessionPermit permit) implements PermitOutcome {
        }

        record Busy() implements PermitOutcome {
        }

        record Evicted() implements PermitOutcome {
        }
    }

    private record ResolvedTarget(StoredRun stored, List<RunCommand> pendingResumes) {
    }

    private record ClaimedRun(StoredRun stored, ExecutionFence fence) {
    }
}
