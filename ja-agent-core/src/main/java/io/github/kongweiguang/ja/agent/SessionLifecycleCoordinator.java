/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Manages session tree reads, branching, context usage snapshots, idle/eviction pinning, and bounded graceful session close.
 *
 * @author kongweiguang
 */
final class SessionLifecycleCoordinator {
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionLifecycleCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /** Switches this session's active tip to an existing entry without copying history. */
    public SessionSnapshot branch(String targetEntryId) {
        Objects.requireNonNull(targetEntryId, "targetEntryId");
        try {
            try (SessionLifecycle.SessionPermit ignored =
                    session.lifecycle.acquire(SessionLifecycle.Operation.COMPACT)) {
                session.runStarter.ensureNoOpenSuspension();
                SessionSnapshot current = session.profileSupport.snapshot();
                SessionSnapshot updated = session.deps.sessionStore().branch(session.key, current.version(), targetEntryId);
                session.contextManager.invalidateAnchor();
                return updated;
            }
        } finally {
            session.segmentCoordinator.drainPendingSignalsAfterPermitRelease();
        }
    }

    /** Reads the session header and active path back to its effective compaction boundary. */
    public SessionReadView readActive() {
        return session.deps.sessionStore().readActive(session.key);
    }

    /** Reads the complete session tree including inactive branches for inspection or maintenance. */
    public SessionTree readTree() {
        return session.deps.sessionStore().readTree(session.key);
    }

    /**
     * Measures the active path's token usage against the configured context policy using the
     * runtime's default profile, effective system prompt, and merged prompt sections so callers
     * stay calibrated with the engine's planner instead of duplicating token estimation.
     */
    public ContextUsage contextUsage() {
        SessionReadView readView = session.deps.sessionStore().readActive(session.key);
        ResolvedRunProfile operationProfile = session.profileSupport.activeOrDefaultResolvedProfile();
        RunProfile profile = operationProfile.definition();
        RunProfileSnapshot snapshot = operationProfile.snapshot();
        List<ToolDefinition> tools = session.deps.toolCatalogSupplier().get().tools().stream()
                .filter(snapshot::permits)
                .map(AgentTool::definition)
                .toList();
        return session.contextManager.measure(
                readView,
                operationProfile.effectiveContextPolicy(),
                snapshot.defaultModel(),
                session.profileSupport.effectiveSystemPrompt(profile),
                session.profileSupport.resolvePromptSections(profile),
                tools,
                0L,
                null);
    }

    /**
     * Returns whether the session has no active run, no pinned suspended or unknown-outcome run,
     * no pending steering or follow-up queue messages, no active permit, and is still open.
     */
    public boolean isIdle() {
        synchronized (state.stateLock) {
            if (state.activeRun != null
                    || !state.suspendedRunsById.isEmpty()
                    || !state.reconcilableRunsById.isEmpty()
                    || session.steeringQueue.size() > 0
                    || session.followUpQueue.size() > 0
                    || session.deferredSteeringQueue.size() > 0
                    || session.deferredFollowUpQueue.size() > 0) {
                return false;
            }
        }
        return session.lifecycle.isIdle();
    }

    /**
     * Atomically verifies that this session has no active runs, observers, compactions, queued
     * commands, or active permits, and transitions it to closing so eviction cannot race with
     * concurrent {@code steer}, {@code followUp}, or run admission.
     */
    /**
     * Pins this open session facade against idle cache eviction during admitted-child handoff.
     *
     * @return {@code true} if pinned while still open, {@code false} if already closing or closed
     */
    boolean tryPinForAdmission() {
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                return false;
            }
            state.evictionPins++;
            return true;
        }
    }

    /** Releases one admission pin previously acquired via {@link #tryPinForAdmission()}. */
    void unpinForAdmission() {
        synchronized (state.stateLock) {
            if (state.evictionPins > 0) {
                state.evictionPins--;
            }
        }
    }

    /** Atomically verifies idle state and transitions to closing for cache eviction. */
    boolean tryClaimIdleForEviction() {
        synchronized (state.stateLock) {
            if (state.closingOrClosed
                    || state.evictionPins > 0
                    || state.activeRun != null
                    || !state.suspendedRunsById.isEmpty()
                    || !state.reconcilableRunsById.isEmpty()
                    || !state.observersByRunId.isEmpty()
                    || !state.activeCompactShutdowns.isEmpty()
                    || !state.pendingSignals.isEmpty()
                    || session.steeringQueue.size() > 0
                    || session.followUpQueue.size() > 0
                    || session.deferredSteeringQueue.size() > 0
                    || session.deferredFollowUpQueue.size() > 0) {
                return false;
            }
            if (!session.lifecycle.tryBeginCloseIfIdle()) {
                return false;
            }
            state.closingOrClosed = true;
            return true;
        }
    }

    /** Returns the timestamp of the most recent lifecycle transition on this session. */
    public Instant lastActivityAt() {
        return session.lifecycle.lastActivityAt();
    }

    /** Cancels active local work and waits up to the configured runtime shutdown timeout. */
    public void close() {
        close(session.deps.shutdownTimeout());
    }

    /** Cancels active local work and waits up to {@code timeout} before releasing session state. */
    public void close(Duration timeout) {
        closeForShutdown(timeout, "Session closed");
    }

    /**
     * Bounded shutdown path detaching suspended handles and cancelling only the local segment
     * token without issuing a durable business {@code requestCancel}, so peer runtime instances
     * or restarts can recover in-flight runs cleanly.
     */
    void closeForShutdown(Duration timeout, String abortReason) {
        closeInternal(timeout, abortReason, false);
    }

    /** Completes shutdown for a session already claimed closing by {@link #tryClaimIdleForEviction()}. */
    void finishEvictedClose() {
        closeInternal(session.deps.shutdownTimeout(), "Session evicted", true);
    }

    /** Shared bounded shutdown path; skips {@code tryBeginClose} only when eviction already claimed it. */
    void closeInternal(Duration timeout, String abortReason, boolean alreadyClaimedClosing) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw JaException.invalidArgument("timeout cannot be negative");
        }
        long deadlineNanos = computeShutdownDeadlineNanos(timeout);
        if (!alreadyClaimedClosing && !session.lifecycle.tryBeginClose()) {
            return;
        }
        DefaultAgentRun<?> active;
        List<DefaultAgentRun<?>> suspended;
        List<DefaultAgentRun<?>> reconcilable;
        List<DefaultAgentRun<?>> observers = new ArrayList<>();
        synchronized (state.stateLock) {
            state.closingOrClosed = true;
            for (AtomicBoolean compactShutdown : state.activeCompactShutdowns) {
                compactShutdown.set(true);
            }
            active = state.activeRun;
            suspended = new ArrayList<>(state.suspendedRunsById.values());
            state.suspendedRunsById.clear();
            reconcilable = new ArrayList<>(state.reconcilableRunsById.values());
            state.reconcilableRunsById.clear();
            for (List<DefaultAgentRun<?>> list : state.observersByRunId.values()) {
                for (DefaultAgentRun<?> observer : list) {
                    if (!SessionObserverRegistry.containsIdentity(observers, observer)) {
                        observers.add(observer);
                    }
                }
            }
            state.observersByRunId.clear();
        }
        try {
            // Mark shutdown BEFORE cancelling active permit tokens so RunEngine and post-advance
            // hooks distinguish graceful rolling shutdown from business cancellation.
            if (active != null) {
                active.markShutdownRequested();
            }
            for (DefaultAgentRun<?> run : suspended) {
                run.markShutdownRequested();
            }
            for (DefaultAgentRun<?> run : reconcilable) {
                run.markShutdownRequested();
            }
            for (DefaultAgentRun<?> run : observers) {
                run.markShutdownRequested();
            }
            session.lifecycle.cancelActive(abortReason);
            for (DefaultAgentRun<?> run : suspended) {
                if (run != active) {
                    run.detachForShutdown();
                }
            }
            for (DefaultAgentRun<?> run : reconcilable) {
                if (run != active) {
                    run.detachForShutdown();
                }
            }
            for (DefaultAgentRun<?> run : observers) {
                if (run != active) {
                    run.detachForShutdown();
                }
            }
            if (active != null) {
                // Cancel only local execution cooperatively; never invoke business abort/requestCancel.
                active.cancellationSource().cancel(abortReason);
                active.detachForShutdown();
            }
            session.lifecycle.awaitIdle(timeout);
        } finally {
            session.lifecycle.markClosed();
            synchronized (state.stateLock) {
                if (state.activeRun != null && state.activeRun != active) {
                    if (active == null) {
                        active = state.activeRun;
                    } else if (!SessionObserverRegistry.containsIdentity(observers, state.activeRun)) {
                        observers.add(state.activeRun);
                    }
                }
                for (DefaultAgentRun<?> run : state.suspendedRunsById.values()) {
                    if (!SessionObserverRegistry.containsIdentity(suspended, run)) {
                        suspended.add(run);
                    }
                }
                for (DefaultAgentRun<?> run : state.reconcilableRunsById.values()) {
                    if (!SessionObserverRegistry.containsIdentity(reconcilable, run)) {
                        reconcilable.add(run);
                    }
                }
                for (List<DefaultAgentRun<?>> list : state.observersByRunId.values()) {
                    for (DefaultAgentRun<?> observer : list) {
                        if (!SessionObserverRegistry.containsIdentity(observers, observer)) {
                            observers.add(observer);
                        }
                    }
                }
                state.activeRun = null;
                state.commandQueuesOwnerRunId = null;
                state.activePermit = null;
                state.activeSegment = null;
                state.suspendedRunsById.clear();
                state.reconcilableRunsById.clear();
                state.carriedCompactionAccounting.clear();
                state.latestPublishedSegmentByRunId.clear();
                state.pendingCommandAck = null;
                state.observersByRunId.clear();
                state.pendingSignals.clear();
                state.pendingAbortReasons.clear();
                state.terminalCache.clear();
            }
            settleUnresolvedHandlesForShutdown(active, suspended, reconcilable, observers);
            closeDetachedObservers(deadlineNanos, active, suspended, reconcilable, observers);
            session.deps.closeListener().accept(session);
        }
    }

    /** Creates the standard {@code C0409} error used when shutdown ends local observation. */
    static JaException shutdownObservationError() {
        return JaException.runAdmissionOutcomeUnknown(
                "Runtime shut down while run remained non-terminal; recover or query durable state",
                null);
    }

    /** Marks an unpublished run handle as shutdown-interrupted and settles observers with C0409. */
    static void settleUnpublishedRunForShutdown(DefaultAgentRun<?> run) {
        run.markShutdownRequested();
        run.detachForShutdown();
        settleUnresolvedHandlesForShutdown(run, List.of(), List.of(), List.of());
        run.closeDetachedObservers(System.nanoTime());
    }

    /** Computes a monotonic shutdown deadline in nanoseconds without overflowing large durations. */
    static long computeShutdownDeadlineNanos(Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            return System.nanoTime();
        }
        long nanos;
        try {
            nanos = timeout.toNanos();
        } catch (ArithmeticException overflow) {
            nanos = Long.MAX_VALUE / 2L;
        }
        return System.nanoTime() + nanos;
    }

    /** Closes detached observer resources across all shutdown-settled handles within {@code deadlineNanos}. */
    static void closeDetachedObservers(
            long deadlineNanos,
            DefaultAgentRun<?> active,
            List<DefaultAgentRun<?>> suspended,
            List<DefaultAgentRun<?>> reconcilable,
            List<DefaultAgentRun<?>> observers) {
        if (active != null) {
            active.closeDetachedObservers(deadlineNanos);
        }
        for (DefaultAgentRun<?> run : suspended) {
            run.closeDetachedObservers(deadlineNanos);
        }
        for (DefaultAgentRun<?> run : reconcilable) {
            run.closeDetachedObservers(deadlineNanos);
        }
        for (DefaultAgentRun<?> run : observers) {
            run.closeDetachedObservers(deadlineNanos);
        }
    }

    /** Closes both session and admission permits independently and replays deferred signals if held. */
    void closePermitsSafely(
            SessionLifecycle.SessionPermit permit,
            ExecutionAdmissionController.AdmissionPermit runPermit) {
        try {
            if (permit != null) {
                permit.close();
            }
        } finally {
            try {
                if (runPermit != null) {
                    runPermit.close();
                }
            } finally {
                if (permit != null) {
                    session.segmentCoordinator.drainPendingSignalsAfterPermitRelease();
                }
            }
        }
    }

    /**
     * Fails every remaining non-terminal local observer handle with {@code C0409} during shutdown
     * so public {@code result()} and child futures settle cleanly while durable rows remain intact.
     */
    static void settleUnresolvedHandlesForShutdown(
            DefaultAgentRun<?> active,
            List<DefaultAgentRun<?>> suspended,
            List<DefaultAgentRun<?>> reconcilable,
            List<DefaultAgentRun<?>> observers) {
        JaException shutdownError = shutdownObservationError();
        List<DefaultAgentRun<?>> all = new ArrayList<>();
        if (active != null) {
            all.add(active);
        }
        for (DefaultAgentRun<?> run : suspended) {
            if (!SessionObserverRegistry.containsIdentity(all, run)) {
                all.add(run);
            }
        }
        for (DefaultAgentRun<?> run : reconcilable) {
            if (!SessionObserverRegistry.containsIdentity(all, run)) {
                all.add(run);
            }
        }
        for (DefaultAgentRun<?> run : observers) {
            if (!SessionObserverRegistry.containsIdentity(all, run)) {
                all.add(run);
            }
        }
        for (DefaultAgentRun<?> run : all) {
            if (!run.state().isTerminal()) {
                run.failObservation(shutdownError);
            }
        }
    }

    /** Extracts a non-blank safe message for diagnostics. */
    static String extractMessage(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null
                && (current instanceof ExecutionException || current instanceof CancellationException)) {
            current = current.getCause();
        }
        return current.getMessage() == null || current.getMessage().isBlank()
                ? current.getClass().getSimpleName()
                : current.getMessage();
    }
}
