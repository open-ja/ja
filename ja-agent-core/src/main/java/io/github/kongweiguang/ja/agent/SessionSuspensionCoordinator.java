/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.subrun.ChildRunHandle;
import io.github.kongweiguang.ja.agent.subrun.ChildRunRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.trace.TraceContext;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Handles suspension batch lookup/submission, child-run spawning/resuming, and {@code CHILD_WAIT} deferral while the parent run holds the session permit.
 *
 * @author kongweiguang
 */
final class SessionSuspensionCoordinator {
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionSuspensionCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /** Returns the currently open or ready suspension batch for {@code runId}, if any. */
    public Optional<SuspensionBatch> openSuspension(String runId) {
        Objects.requireNonNull(runId, "runId");
        return session.deps.suspensionStore().findOpen(RunKey.of(session.key, runId));
    }

    /**
     * Submits a validated user answer or approval decision against a unified suspension batch.
     *
     * <p>When the final item settles, {@link SuspensionService} triggers the runtime resume
     * callback to claim and advance the run through {@link RunEngine}.
     */
    public SuspensionSubmitResult submitSuspension(
            String runId, String batchId, SuspensionSubmission submission) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(submission, "submission");
        return session.deps.suspensionService().submit(RunKey.of(session.key, runId), batchId, submission);
    }

    /** Spawns one isolated child run inheriting narrowed permissions from {@code parentRunId}. */
    public <T> ChildRunHandle<T> spawnChild(String parentRunId, ChildRunRequest<T> request) {
        Objects.requireNonNull(parentRunId, "parentRunId");
        Objects.requireNonNull(request, "request");
        // Share the runtime admission barrier with startResolved so drain() rejects spawnChild
        // before any durable child session or run record is written.
        session.deps.beginAdmission().run();
        try {
            if (!session.deps.acceptsNewWork().getAsBoolean()) {
                throw JaException.executionRejected(
                        "Agent runtime is not accepting new child runs (draining or closing)");
            }
            RunKey parentKey = RunKey.of(session.key, parentRunId);
            StoredRun parent = session.deps.runStore().findRun(parentKey)
                    .orElseThrow(() -> JaException.invalidArgument("Unknown parent run: " + parentRunId));
            CancellationToken parentCancellation = state.liveCancellation(parentRunId);
            return session.deps.subRunExecutor().spawn(
                    parentKey, parent.profile(), parent.subrunDepth(), request, parentCancellation);
        } finally {
            session.deps.endAdmission().run();
        }
    }

    /** Waits up to {@code timeout} for child runs owned by {@code parentRunId}. */
    public ChildWaitResult waitForChildren(
            String parentRunId, List<RunKey> children, boolean requireAll, Duration timeout) {
        Objects.requireNonNull(parentRunId, "parentRunId");
        Objects.requireNonNull(children, "children");
        RunKey parentKey = RunKey.of(session.key, parentRunId);
        CancellationToken parentCancellation = state.liveCancellation(parentRunId);
        return session.deps.subRunExecutor().waitForChildren(
                parentKey, children, requireAll, timeout, parentCancellation);
    }

    /**
     * Records a pending {@code CHILD_WAIT} re-check when a child terminates while this session
     * still holds an active execution permit, avoiding claim/check races during parking.
     *
     * @return {@code true} when deferred until permit release, {@code false} when safe to check now
     */
    boolean deferChildWaitIfBusy(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        synchronized (state.stateLock) {
            if (state.activePermit != null) {
                state.markPendingSignalLocked(runKey.runId(), SessionObserverRegistry.PendingSignal.CHECK_CHILD_WAIT);
                return true;
            }
            return false;
        }
    }

    /**
     * Starts an already-admitted child session run using non-blocking admission so single-permit
     * runtimes never deadlock parent-child execution.
     */
    <T> CompletionStage<io.github.kongweiguang.ja.agent.subrun.ChildRunResult<T>> startChildRun(
            io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission admission,
            UserMessage taskMessage,
            RunProfileSnapshot effectiveProfile,
            OutputContract<T> output,
            CancellationTokenSource childCancellation) {
        Objects.requireNonNull(admission, "admission");
        Objects.requireNonNull(taskMessage, "taskMessage");
        Objects.requireNonNull(effectiveProfile, "effectiveProfile");
        Objects.requireNonNull(childCancellation, "childCancellation");
        Optional<ExecutionAdmissionController.AdmissionPermit> permitOpt =
                session.deps.runDispatcher().tryAcquireNonBlockingRunPermit(session.key.tenantId());
        if (permitOpt.isEmpty() && session.deps.pendingChildScheduler() != null) {
            // Defer execution until an active segment releases its run permit so maxGlobal=1 never deadlocks.
            return session.deps.pendingChildScheduler().enqueue(
                    admission, effectiveProfile, output, childCancellation);
        }
        ExecutionAdmissionController.AdmissionPermit runPermit = permitOpt.orElseThrow(() ->
                JaException.executionRejected(
                        "No run admission permit available to start child run '"
                                + admission.initialRun().runId() + "'"));
        return startChildRunWithPermit(admission, effectiveProfile, output, childCancellation, runPermit);
    }

    /**
     * Starts an already-admitted child run transferring ownership of a pre-acquired
     * {@code runPermit} into {@link ExecutionSegment}.
     */
    <T> CompletionStage<io.github.kongweiguang.ja.agent.subrun.ChildRunResult<T>> startChildRunWithPermit(
            io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission admission,
            RunProfileSnapshot effectiveProfile,
            OutputContract<T> output,
            CancellationTokenSource childCancellation,
            ExecutionAdmissionController.AdmissionPermit runPermit) {
        Objects.requireNonNull(admission, "admission");
        Objects.requireNonNull(effectiveProfile, "effectiveProfile");
        Objects.requireNonNull(childCancellation, "childCancellation");
        Objects.requireNonNull(runPermit, "runPermit");
        StoredRun stored = admission.initialRun();
        RunKey runKey = stored.key();
        ExecutionFence fence = admission.fence();
        SessionLifecycle.SessionPermit permit = null;
        boolean transferred = false;
        try {
            Instant now = session.deps.clock().instant();
            if (fence == null || fence.isExpiredAt(now)) {
                Optional<ExecutionFence> claimed = session.deps.runStore().claim(
                        runKey, session.deps.instanceId(), now, now.plus(session.deps.leaseDuration()));
                if (claimed.isEmpty()) {
                    return reconcileUnclaimedChildOutcome(runKey, output);
                }
                fence = claimed.get();
            }
            try {
                permit = session.lifecycle.acquire(SessionLifecycle.Operation.RUN);
            } catch (JaException closed) {
                if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                    throw SessionLifecycleCoordinator.shutdownObservationError();
                }
                throw closed;
            }
            TraceContext traceContext = session.deps.runDispatcher().captureTraceContext();
            ResolvedRunProfile resolvedProfile = session.profileSupport.resolvedProfileFor(effectiveProfile);
            RunProfile profile = resolvedProfile.definition();
            Integer effectiveMaxTokens = effectiveProfile.maxTokens() != null
                    ? effectiveProfile.maxTokens()
                    : session.deps.maxTokens();
            Double effectiveTemperature = effectiveProfile.temperature() != null
                    ? effectiveProfile.temperature()
                    : session.deps.temperature();
            DefaultAgentRun<T> run = state.createLiveRun(
                    runKey,
                    RunState.ACCEPTED,
                    childCancellation,
                    output,
                    profile,
                    effectiveMaxTokens,
                    effectiveTemperature);
            run.resolvedProfile(resolvedProfile);
            run.fence(fence);
            run.registerObservers();
            ExecutionSegment segment = new ExecutionSegment(
                    run, fence, permit, runPermit, traceContext);
            boolean published;
            synchronized (state.stateLock) {
                published = state.tryPublishRunSegmentLocked(run, segment, permit, true);
            }
            if (!published) {
                SessionLifecycleCoordinator.settleUnpublishedRunForShutdown(run);
                throw SessionLifecycleCoordinator.shutdownObservationError();
            }
            transferred = true;
            session.resumeCoordinator.dispatchSegment(run, segment);
            return run.result().thenApply(result -> new io.github.kongweiguang.ja.agent.subrun.ChildRunResult<>(
                    runKey,
                    result.state(),
                    result.finalMessage() == null ? "" : result.finalMessage().text(),
                    result.value(),
                    result.usage(),
                    result.failure()));
        } finally {
            if (!transferred) {
                session.lifecycleCoordinator.closePermitsSafely(permit, runPermit);
            }
        }
    }

    /**
     * Reattaches an idempotent child retry to its original run, resuming durable work only when
     * no live owner already exists. This avoids creating a second child after a profile hot-update.
     */
    <T> CompletionStage<io.github.kongweiguang.ja.agent.subrun.ChildRunResult<T>> resumeChildRun(
            RunKey runKey,
            OutputContract<T> output,
            CancellationTokenSource childCancellation) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(childCancellation, "childCancellation");
        if (!session.key.equals(runKey.sessionKey())) {
            throw JaException.invalidArgument("Child run key does not belong to this session");
        }
        StoredRun stored = session.deps.runStore().findRun(runKey)
                .orElseThrow(() -> JaException.invalidArgument("Unknown child run: " + runKey.runId()));
        if (stored.state().isTerminal()) {
            AgentResult<T> result = session.deps.resultResolver().resolveStrict(stored, output);
            return CompletableFuture.completedFuture(new io.github.kongweiguang.ja.agent.subrun.ChildRunResult<>(
                    runKey,
                    result.state(),
                    result.finalMessage() == null ? "" : result.finalMessage().text(),
                    result.value(),
                    result.usage(),
                    result.failure()));
        }
        if (stored.state() == RunState.OUTCOME_UNKNOWN) {
            throw JaException.runOutcomeUnknown(
                    "Child run '" + runKey.runId() + "' requires operator resolution before retry");
        }

        Optional<AgentRun<?>> existing = state.findRun(runKey.runId());
        if (existing.isPresent()
                && existing.get() instanceof DefaultAgentRun<?> handle
                && !handle.isRestoredSnapshot()
                && !handle.state().isTerminal()) {
            if (stored.state() != RunState.SUSPENDED) {
                return childResultStage(runKey, existing.get());
            }
            // An OPEN wait still belongs to the original handle. READY/CANCELLED and missing
            // batches go through the validator instead of being hidden by a live facade.
            if (session.deps.suspensionStore().findOpen(runKey)
                    .map(batch -> batch.state() == SuspensionState.OPEN)
                    .orElse(false)) {
                return childResultStage(runKey, existing.get());
            }
        }

        try {
            if (stored.state() == RunState.SUSPENDED) {
                session.resumeCoordinator.resumeReadyRun(runKey);
            } else {
                session.resumeCoordinator.resumeRun(runKey);
            }
        } catch (SessionBusyException busy) {
            // The winning admission may have acquired the child session permit between our
            // durable replay read and this resume. Reattach to its observer rather than turning
            // an idempotent retry into a second execution or a spurious conflict.
            AgentRun<?> busyHandle = state.findRun(runKey.runId())
                    .orElseGet(() -> existing.orElseThrow());
            return childResultStage(runKey, busyHandle);
        }
        AgentRun<?> resumed = state.findRun(runKey.runId())
                .orElseThrow(() -> JaException.runAdmissionOutcomeUnknown(
                        "Child run '" + runKey.runId() + "' disappeared during retry reattachment",
                        null));
        return childResultStage(runKey, resumed);
    }

    /** Maps a typed or wildcard run result onto the child facade without losing its identity. */
    @SuppressWarnings("unchecked")
    <T> CompletionStage<io.github.kongweiguang.ja.agent.subrun.ChildRunResult<T>> childResultStage(
            RunKey runKey, AgentRun<?> run) {
        return run.result().thenApply(result -> new io.github.kongweiguang.ja.agent.subrun.ChildRunResult<>(
                runKey,
                result.state(),
                result.finalMessage() == null ? "" : result.finalMessage().text(),
                (T) result.value(),
                result.usage(),
                result.failure()));
    }

    /**
     * Nudges only a locally resident run handle's cancellation token without issuing a duplicate
     * durable {@code requestCancel} store write.
     */
    void cancelLocalHandle(String runId, String reason) {
        Objects.requireNonNull(runId, "runId");
        String safeReason = SessionAbortCoordinator.normalizeAbortReason(reason);
        DefaultAgentRun<?> target;
        synchronized (state.stateLock) {
            target = state.liveOrSuspendedLocked(runId);
        }
        if (target != null && !target.state().isTerminal()) {
            target.cancellationSource().cancel(safeReason);
        }
    }

    /**
     * Reconciles a queued child run's authoritative durable state when claiming its expired lease
     * fails, preventing fabricated {@code CANCELLED} outcomes when another worker owns or finished it.
     */
    <T> CompletionStage<io.github.kongweiguang.ja.agent.subrun.ChildRunResult<T>>
            reconcileUnclaimedChildOutcome(RunKey childKey, OutputContract<T> output) {
        try {
            Optional<StoredRun> storedOpt = session.deps.runStore().findRun(childKey);
            if (storedOpt.isEmpty()) {
                return CompletableFuture.failedFuture(
                        JaException.runAdmissionOutcomeUnknown(
                                "Child run '" + childKey.runId()
                                        + "' durable record is missing and cannot be claimed; "
                                        + "reconcile before retrying",
                                null));
            }
            StoredRun stored = storedOpt.get();
            if (stored.state().isTerminal()) {
                @SuppressWarnings("unchecked")
                AgentResult<T> resolved = output != null
                        ? session.deps.resultResolver().resolveStrict(stored, output)
                        : (AgentResult<T>) session.deps.resultResolver().resolveWithRegisteredContract(stored);
                return CompletableFuture.completedFuture(
                        new io.github.kongweiguang.ja.agent.subrun.ChildRunResult<>(
                                childKey,
                                resolved.state(),
                                resolved.finalMessage() == null ? "" : resolved.finalMessage().text(),
                                resolved.value(),
                                resolved.usage(),
                                resolved.failure()));
            }
            return CompletableFuture.failedFuture(
                    JaException.runAdmissionOutcomeUnknown(
                            "Child run '" + childKey.runId()
                                    + "' could not be claimed and remains non-terminal (state="
                                    + stored.state() + ")",
                            null));
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(
                    JaException.runAdmissionOutcomeUnknown(
                            "Child run '" + childKey.runId()
                                    + "' could not be claimed or reconciled",
                            error));
        }
    }
}
