/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles segment exit cleanup, lease reacquisition scheduling, run park/terminal transitions, and deferred pending-signal replay.
 *
 * @author kongweiguang
 */
final class SessionSegmentCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionSegmentCoordinator.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionSegmentCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /** Updates active/suspended tracking when an execution segment leaves its worker thread. */
    void onSegmentExited(DefaultAgentRun<?> run, ExecutionSegment segment) {
        SessionLifecycle.SessionPermit permit = segment.sessionPermit();
        SessionLifecycle.SessionPermit toRelease = null;
        boolean terminal;
        boolean observationFailed;
        boolean shuttingDown = session.lifecycle.isClosing() || session.lifecycle.isClosed();
        synchronized (state.stateLock) {
            if (state.activeRun == run && state.activePermit != permit) {
                // A newer execution segment already resumed this handle; leave its state intact.
                return;
            }
            ExecutionSegment latestSegment = state.latestPublishedSegmentByRunId.get(run.runId());
            if (latestSegment != null && latestSegment != segment) {
                return;
            }
            boolean ownsCommandQueues = state.activeRun == run;
            observationFailed = run.isObservationFailed();
            terminal = run.state().isTerminal();
            boolean deferredTerminal = run.isTerminalPublicationPending();
            if ((terminal || observationFailed || deferredTerminal) && ownsCommandQueues) {
                session.commandCoordinator.finishRunCommandQueuesLocked(run.runId());
            }
            if (state.activeRun == run && state.activePermit == permit) {
                toRelease = state.detachActivePermitLocked(run);
            }
            if (observationFailed) {
                if (state.suspendedRunsById.get(run.runId()) == run) {
                    state.suspendedRunsById.remove(run.runId());
                }
                if (state.reconcilableRunsById.get(run.runId()) == run) {
                    state.reconcilableRunsById.remove(run.runId());
                }
                List<DefaultAgentRun<?>> registered = state.observersByRunId.get(run.runId());
                if (registered != null) {
                    registered.removeIf(observer -> observer == run);
                    if (registered.isEmpty()) {
                        state.observersByRunId.remove(run.runId());
                    }
                }
                if (!state.hasTrackedHandleLocked(run.runId())) {
                    state.pendingSignals.remove(run.runId());
                    state.pendingAbortReasons.remove(run.runId());
                    state.initFailureRetryCounts.remove(run.runId());
                    state.carriedCompactionAccounting.remove(run.runId());
                    state.latestPublishedSegmentByRunId.remove(run.runId());
                }
            } else if (terminal || deferredTerminal) {
                state.suspendedRunsById.remove(run.runId());
                state.reconcilableRunsById.remove(run.runId());
                state.pendingSignals.remove(run.runId());
                state.pendingAbortReasons.remove(run.runId());
                state.initFailureRetryCounts.remove(run.runId());
                state.carriedCompactionAccounting.remove(run.runId());
                state.latestPublishedSegmentByRunId.remove(run.runId());
                if (terminal && run.terminalResult() != null) {
                    state.cacheTerminalLocked(run);
                }
            } else if (!shuttingDown && !state.closingOrClosed) {
                if (run.state() == RunState.SUSPENDED
                        || run.state() == RunState.PAUSED
                        || run.state() == RunState.OUTCOME_UNKNOWN) {
                    state.suspendedRunsById.put(run.runId(), run);
                    state.reconcilableRunsById.remove(run.runId());
                } else {
                    // Retain non-terminal fence-loss / ownership-transfer handles so reconciliation
                    // converges them once the new owner reaches a durable terminal state.
                    state.reconcilableRunsById.put(run.runId(), run);
                }
                state.registerObserverLocked(run);
                if (segment.carriedAccounting() != null) {
                    state.carriedCompactionAccounting.put(
                            run.runId(),
                            ExecutionSegment.mergeCarriedAccounting(
                                    state.carriedCompactionAccounting.get(run.runId()),
                                    segment.carriedAccounting()));
                } else if (segment.isCarriedAccountingPersisted()) {
                    state.carriedCompactionAccounting.remove(run.runId());
                }
            }
            if (!terminal && !observationFailed && run.consumePendingCancelWhileParking()) {
                state.markPendingSignalLocked(run.runId(), SessionObserverRegistry.PendingSignal.ABORT_AFTER_PARK);
                state.pendingAbortReasons.putIfAbsent(
                        run.runId(), SessionAbortCoordinator.normalizeAbortReason(run.cancellation().reason()));
            }
        }
        if (toRelease != null) {
            toRelease.close();
        }
        if (terminal || observationFailed) {
            if (toRelease != null) {
                drainPendingSignalsAfterPermitRelease();
            }
            session.deps.admissionController().releaseRun(run.runKey());
            return;
        }
        drainAndDispatchPendingSignals(run, permit);
        if (toRelease != null) {
            drainPendingSignalsAfterPermitRelease();
        }
        if (!shuttingDown
                && !state.closingOrClosed
                && segment.isLeaseReacquireRequested()
                && session.deps.acceptsNewWork().getAsBoolean()) {
            scheduleLeaseReacquireAfterExit(segment, run.runKey());
        } else if (!shuttingDown
                && !state.closingOrClosed
                && run.state() == RunState.PAUSED
                && session.deps.acceptsNewWork().getAsBoolean()) {
            boolean hasResume = !session.deps.runStore()
                    .pollPendingCommands(run.runKey(), RunCommandKind.RESUME, 1)
                    .isEmpty();
            if (hasResume) {
                session.resumeCoordinator.resumePausedRun(run.runKey());
            }
        }
    }

    /** Schedules bounded reacquisition after a segment exited due to local lease expiry or loss. */
    void scheduleLeaseReacquireAfterExit(ExecutionSegment segment, RunKey runKey) {
        int attempt;
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                return;
            }
            if (segment.hasDurableProgressCommitted()) {
                state.initFailureRetryCounts.remove(runKey.runId());
            }
            attempt = state.initFailureRetryCounts.getOrDefault(runKey.runId(), 0);
            if (attempt >= AgentSession.MAX_INIT_FAILURE_RETRIES) {
                state.initFailureRetryCounts.remove(runKey.runId());
                LOGGER.warn(
                        "Lease reacquisition retry exhausted ({}) for run {}",
                        AgentSession.MAX_INIT_FAILURE_RETRIES,
                        runKey.runId());
                return;
            }
            state.initFailureRetryCounts.put(runKey.runId(), attempt + 1);
        }
        long delayMillis = Math.min(
                AgentSession.INIT_FAILURE_RETRY_MAX_MILLIS,
                AgentSession.INIT_FAILURE_RETRY_BASE_MILLIS << Math.min(attempt, 5));
        segment.afterExit(() -> {
            if (session.deps.acceptsNewWork().getAsBoolean()) {
                reconcileAndScheduleLeaseReacquire(runKey, delayMillis);
            }
        });
    }

    /** Re-checks durable ownership before retrying an expired-lease segment so peers are respected. */
    void reconcileAndScheduleLeaseReacquire(RunKey runKey, long delayMillis) {
        try {
            Optional<StoredRun> storedOpt = session.deps.runStore().findRun(runKey);
            if (storedOpt.isEmpty()) {
                synchronized (state.stateLock) {
                    state.initFailureRetryCounts.remove(runKey.runId());
                }
                return;
            }
            StoredRun stored = storedOpt.get();
            if (stored.state().isTerminal()
                    || stored.state() == RunState.SUSPENDED
                    || stored.state() == RunState.PAUSED
                    || stored.state() == RunState.OUTCOME_UNKNOWN) {
                synchronized (state.stateLock) {
                    state.initFailureRetryCounts.remove(runKey.runId());
                }
                return;
            }
            if (stored.fence() != null
                    && !stored.fence().isExpiredAt(session.deps.clock().instant())
                    && !session.deps.instanceId().equals(stored.fence().ownerId())) {
                synchronized (state.stateLock) {
                    state.initFailureRetryCounts.remove(runKey.runId());
                }
                return;
            }
        } catch (RuntimeException readError) {
            LOGGER.debug(
                    "Unable to inspect durable ownership before lease reacquisition for {}: {}",
                    runKey,
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(readError), AgentSession.MAX_DIAGNOSTIC_CHARS));
        }
        if (session.deps.acceptsNewWork().getAsBoolean()) {
            session.deps.pendingResumeScheduler().scheduleRetry(runKey, delayMillis);
        }
    }

    /**
     * Releases the session write slot before publishing {@code SUSPENDED} or
     * {@code OUTCOME_UNKNOWN} so callers waking up on state changes never hit {@code SessionBusy}.
     * Drains any deferred wakeup signals after releasing the permit and notifies the runtime
     * post-park hook to close the park-vs-complete race for durable {@code CHILD_WAIT} suspensions.
     */
    void onRunParked(DefaultAgentRun<?> run) {
        ExecutionSegment segmentToRelease;
        SessionLifecycle.SessionPermit toRelease;
        boolean suspended;
        boolean paused;
        boolean shuttingDown = session.lifecycle.isClosing() || session.lifecycle.isClosed();
        synchronized (state.stateLock) {
            segmentToRelease = state.activeRun == run ? state.activeSegment : null;
            toRelease = state.detachActivePermitLocked(run);
            suspended = run.state() == RunState.SUSPENDED;
            paused = run.state() == RunState.PAUSED;
            state.initFailureRetryCounts.remove(run.runId());
            if (!shuttingDown && !state.closingOrClosed && (suspended || paused || !run.state().isTerminal())) {
                state.suspendedRunsById.put(run.runId(), run);
                state.registerObserverLocked(run);
            }
        }
        if (segmentToRelease != null) {
            segmentToRelease.releaseSessionPermit();
        } else if (toRelease != null) {
            toRelease.close();
        }
        if (segmentToRelease != null || toRelease != null) {
            drainPendingSignalsAfterPermitRelease();
        } else {
            drainAndDispatchPendingSignals(run, null);
        }
        if (suspended) {
            session.deps.onRunParkedCallback().accept(run.runKey());
        } else if (paused && !shuttingDown && !state.closingOrClosed) {
            // Close the PAUSE-vs-RESUME race where a RESUME command was enqueued before pausing parked.
            boolean hasResume = !session.deps.runStore()
                    .pollPendingCommands(run.runKey(), RunCommandKind.RESUME, 1)
                    .isEmpty();
            if (hasResume) {
                session.resumeCoordinator.resumePausedRun(run.runKey());
            }
        }
    }

    /** Moves terminal runs into the bounded LRU cache and notifies any sibling observer handles. */
    void onRunTerminal(DefaultAgentRun<?> run) {
        SessionLifecycle.SessionPermit toRelease;
        List<DefaultAgentRun<?>> remainingObservers = null;
        AgentResult<?> terminal = run.terminalResult();
        synchronized (state.stateLock) {
            if (terminal == null) {
                boolean ownsActivePermit = state.activeRun == run;
                if (ownsActivePermit) {
                    session.commandCoordinator.finishRunCommandQueuesLocked(run.runId());
                }
                toRelease = state.detachActivePermitLocked(run);
                if (state.suspendedRunsById.get(run.runId()) == run) {
                    state.suspendedRunsById.remove(run.runId());
                }
                if (state.reconcilableRunsById.get(run.runId()) == run) {
                    state.reconcilableRunsById.remove(run.runId());
                }
                List<DefaultAgentRun<?>> registered = state.observersByRunId.get(run.runId());
                if (registered != null) {
                    registered.removeIf(observer -> observer == run);
                    if (registered.isEmpty()) {
                        state.observersByRunId.remove(run.runId());
                    }
                }
                if (!ownsActivePermit && state.noTrackedLiveRunsLocked()) {
                    session.commandCoordinator.transferDeferredCommandsLocked();
                }
                if (!state.hasTrackedHandleLocked(run.runId())) {
                    state.pendingSignals.remove(run.runId());
                    state.pendingAbortReasons.remove(run.runId());
                    state.initFailureRetryCounts.remove(run.runId());
                    state.carriedCompactionAccounting.remove(run.runId());
                    state.latestPublishedSegmentByRunId.remove(run.runId());
                }
            } else {
                boolean ownsCommandQueues = session.commandCoordinator.ownsCommandQueuesLocked(run.runId());
                if (ownsCommandQueues) {
                    session.commandCoordinator.finishRunCommandQueuesLocked(run.runId());
                }
                toRelease = state.detachActivePermitLocked(run);
                state.suspendedRunsById.remove(run.runId());
                state.reconcilableRunsById.remove(run.runId());
                if (!ownsCommandQueues && state.noTrackedLiveRunsLocked()) {
                    session.commandCoordinator.transferDeferredCommandsLocked();
                }
                state.pendingSignals.remove(run.runId());
                state.pendingAbortReasons.remove(run.runId());
                state.initFailureRetryCounts.remove(run.runId());
                state.carriedCompactionAccounting.remove(run.runId());
                state.latestPublishedSegmentByRunId.remove(run.runId());
                remainingObservers = state.observersByRunId.remove(run.runId());
                state.cacheTerminalLocked(run);
            }
        }
        if (toRelease != null) {
            toRelease.close();
            drainPendingSignalsAfterPermitRelease();
        }
        if (terminal != null) {
            session.deps.cancelScheduledDeadlines().accept(run.runKey());
        }
        if (terminal != null && remainingObservers != null) {
            for (DefaultAgentRun<?> observer : remainingObservers) {
                if (observer != run) {
                    observer.completeSilently(terminal);
                }
            }
        }
        session.deps.admissionController().releaseRun(run.runKey());
    }

    /**
     * Drains signals recorded before {@code permit.close()} completed and schedules follow-up
     * handling against authoritative store state so wake-ups and cancels are never lost.
     */
    void drainAndDispatchPendingSignals(
            DefaultAgentRun<?> run, SessionLifecycle.SessionPermit exitedPermit) {
        EnumSet<SessionObserverRegistry.PendingSignal> signals;
        String abortReason;
        boolean pinned = false;
        synchronized (state.stateLock) {
            if (exitedPermit != null && state.activeRun == run && state.activePermit != exitedPermit) {
                return;
            }
            if (run.state().isTerminal()) {
                state.pendingSignals.remove(run.runId());
                state.pendingAbortReasons.remove(run.runId());
                return;
            }
            signals = state.pendingSignals.remove(run.runId());
            abortReason = state.pendingAbortReasons.remove(run.runId());
            if (signals != null
                    && !signals.isEmpty()
                    && !state.closingOrClosed
                    && !session.lifecycle.isClosing()
                    && !session.lifecycle.isClosed()) {
                state.evictionPins++;
                pinned = true;
            }
        }
        if (!pinned) {
            return;
        }
        RunKey runKey = run.runKey();
        try {
            session.deps.executor().execute(() -> {
                try {
                    replayPendingSignals(runKey, signals, abortReason);
                } finally {
                    session.lifecycleCoordinator.unpinForAdmission();
                }
            });
        } catch (RuntimeException error) {
            session.lifecycleCoordinator.unpinForAdmission();
            LOGGER.debug(
                    "Unable to dispatch deferred signals for run {}: {}",
                    run.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
            if (signals.contains(SessionObserverRegistry.PendingSignal.RESUME_READY)
                    && !session.lifecycle.isClosing()
                    && !session.lifecycle.isClosed()
                    && session.deps.acceptsNewWork().getAsBoolean()) {
                session.deps.pendingResumeScheduler().enqueue(runKey);
            }
        }
    }

    /** Re-reads authoritative store state and executes deferred wakeup or abort signals. */
    void replayPendingSignals(
            RunKey runKey, EnumSet<SessionObserverRegistry.PendingSignal> signals, String abortReason) {
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            return;
        }
        try {
            Optional<StoredRun> storedOpt = session.deps.runStore().findRun(runKey);
            if (storedOpt.isEmpty() || storedOpt.get().state().isTerminal()) {
                return;
            }
            if (signals.contains(SessionObserverRegistry.PendingSignal.ABORT_AFTER_PARK)) {
                session.abortCoordinator.abortRun(runKey.runId(), SessionAbortCoordinator.normalizeAbortReason(abortReason));
                return;
            }
            Optional<SuspensionBatch> openOpt = session.deps.suspensionStore().findOpen(runKey);
            if (openOpt.isPresent()) {
                SuspensionState batchState = openOpt.get().state();
                if (batchState == SuspensionState.READY) {
                    session.resumeCoordinator.resumeReadyRun(runKey);
                    return;
                }
                if (batchState == SuspensionState.OPEN
                        && signals.contains(SessionObserverRegistry.PendingSignal.CHECK_CHILD_WAIT)) {
                    session.deps.onRunParkedCallback().accept(runKey);
                    return;
                }
            }
            if (signals.contains(SessionObserverRegistry.PendingSignal.RESUME_READY)
                    && storedOpt.get().state() == RunState.PAUSED) {
                if (!session.deps.runStore()
                        .pollPendingCommands(runKey, RunCommandKind.RESUME, 1)
                        .isEmpty()) {
                    session.resumeCoordinator.resumePausedRun(runKey);
                }
                return;
            }
            if (signals.contains(SessionObserverRegistry.PendingSignal.RESUME_READY)
                    && (storedOpt.get().state() == RunState.ACCEPTED
                            || storedOpt.get().state() == RunState.SUSPENDED
                            || storedOpt.get().state() == RunState.RUNNING
                            || storedOpt.get().state() == RunState.CANCEL_REQUESTED)) {
                session.resumeCoordinator.resumeReadyRun(runKey);
            }
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Deferred signal replay failed for run {}: {}",
                    runKey.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
            if (signals.contains(SessionObserverRegistry.PendingSignal.RESUME_READY)
                    && !session.lifecycle.isClosing()
                    && !session.lifecycle.isClosed()
                    && session.deps.acceptsNewWork().getAsBoolean()) {
                session.deps.pendingResumeScheduler().enqueue(runKey);
            }
        }
    }

    /** Replays deferred run signals recorded while an operation held the session permit, pinned against eviction. */
    void drainPendingSignalsAfterPermitRelease() {
        Map<String, EnumSet<SessionObserverRegistry.PendingSignal>> snapshot;
        Map<String, String> abortReasons;
        synchronized (state.stateLock) {
            if (state.closingOrClosed
                    || session.lifecycle.isClosing()
                    || session.lifecycle.isClosed()
                    || state.pendingSignals.isEmpty()) {
                return;
            }
            snapshot = new LinkedHashMap<>();
            for (Map.Entry<String, EnumSet<SessionObserverRegistry.PendingSignal>> entry : state.pendingSignals.entrySet()) {
                snapshot.put(entry.getKey(), EnumSet.copyOf(entry.getValue()));
            }
            state.pendingSignals.clear();
            abortReasons = new LinkedHashMap<>(state.pendingAbortReasons);
            state.pendingAbortReasons.clear();
            state.evictionPins += snapshot.size();
        }
        for (Map.Entry<String, EnumSet<SessionObserverRegistry.PendingSignal>> entry : snapshot.entrySet()) {
            String runId = entry.getKey();
            EnumSet<SessionObserverRegistry.PendingSignal> signals = entry.getValue();
            String abortReason = abortReasons.get(runId);
            RunKey runKey = RunKey.of(session.key, runId);
            try {
                session.deps.executor().execute(() -> {
                    try {
                        replayPendingSignals(runKey, signals, abortReason);
                    } finally {
                        session.lifecycleCoordinator.unpinForAdmission();
                    }
                });
            } catch (RuntimeException error) {
                session.lifecycleCoordinator.unpinForAdmission();
                LOGGER.debug(
                        "Unable to dispatch deferred signals after permit release for run {}: {}",
                        runId,
                        SensitiveDataSanitizer.sanitizeDiagnostic(
                                SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
                if (signals.contains(SessionObserverRegistry.PendingSignal.RESUME_READY)
                        && !session.lifecycle.isClosing()
                        && !session.lifecycle.isClosed()
                        && session.deps.acceptsNewWork().getAsBoolean()) {
                    session.deps.pendingResumeScheduler().enqueue(runKey);
                }
            }
        }
    }
}
