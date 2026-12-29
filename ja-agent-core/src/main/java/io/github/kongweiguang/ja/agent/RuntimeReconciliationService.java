/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.RecoveryValidationResult;
import io.github.kongweiguang.ja.agent.execution.internal.RunDispatcher;
import io.github.kongweiguang.ja.agent.execution.internal.StoredRunResultResolver;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.subrun.ChildRunResult;
import io.github.kongweiguang.ja.agent.subrun.DefaultSubRunExecutor;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates periodic cached-session reconciliation, deduplicated pending-resume scheduling,
 * admitted-child dispatch queueing, durable {@code CHILD_WAIT} wakeup/reconciliation, and
 * recovery rejection reporting for {@link AgentRuntime}.
 *
 * <p>Keeps {@code outstandingPendingChildDispatches} incremented across dequeue and permit
 * acquisition so {@link RuntimeLifecycleManager#drain} never observes a transient zero gap before
 * {@code activeGlobalRuns} increments.
 *
 * @author kongweiguang
 */
final class RuntimeReconciliationService {
    private static final Logger LOGGER = LoggerFactory.getLogger(RuntimeReconciliationService.class);
    private static final Duration DEFAULT_RECONCILE_INTERVAL = Duration.ofSeconds(5L);
    private static final int MAX_DIAGNOSTIC_CHARS = 256;
    private static final int MAX_CHILD_WAIT_RETRIES = 3;
    private static final int RECONCILE_PAGE_SIZE = 128;
    private static final String SYSTEM_CHILD_WAIT_ACTOR = "system:child-wait";
    private static final String CHILD_WAIT_OP_PREFIX = "child-wait:";

    private final AgentStore store;
    private final SuspensionService suspensionService;
    private final StoredRunResultResolver resultResolver;
    private final DefaultSubRunExecutor subRunExecutor;
    private final RunDispatcher runDispatcher;
    private final ExecutorService executor;
    private final ScheduledExecutorService reconcileScheduler;
    private final Clock clock;
    private final RuntimeLifecycleManager lifecycle;
    private final RuntimeSessionCache sessionCache;
    private final RuntimeDeadlineScheduler deadlineScheduler;
    private final RunEventSink runEventSink;
    private final Supplier<Runnable> pendingChildPollHookSupplier;

    private final ConcurrentLinkedQueue<PendingChildDispatch<?>> pendingChildDispatches =
            new ConcurrentLinkedQueue<>();
    private final Object pendingChildLock = new Object();
    private boolean pendingChildQueueClosed;
    private int outstandingPendingChildDispatches;
    private final Set<RunKey> pendingResumeKeys = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<Boolean> inPendingResumeDispatch =
            ThreadLocal.withInitial(() -> Boolean.FALSE);
    private final ConcurrentLinkedQueue<RunKey> pendingResumeQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean workPumpRunning = new AtomicBoolean();
    private final AtomicBoolean workPumpRescan = new AtomicBoolean();

    /** Callback delivering runtime-originated lifecycle events through the session or live channel. */
    @FunctionalInterface
    interface RunEventSink {
        void publish(RunKey runKey, AgentEvent event);
    }

    /** Creates the reconciliation and pending-work coordinator. */
    RuntimeReconciliationService(
            AgentStore store,
            SuspensionService suspensionService,
            StoredRunResultResolver resultResolver,
            DefaultSubRunExecutor subRunExecutor,
            RunDispatcher runDispatcher,
            ExecutorService executor,
            ScheduledExecutorService reconcileScheduler,
            Clock clock,
            RuntimeLifecycleManager lifecycle,
            RuntimeSessionCache sessionCache,
            RuntimeDeadlineScheduler deadlineScheduler,
            RunEventSink runEventSink,
            Supplier<Runnable> pendingChildPollHookSupplier) {
        this.store = Objects.requireNonNull(store, "store");
        this.suspensionService = Objects.requireNonNull(suspensionService, "suspensionService");
        this.resultResolver = Objects.requireNonNull(resultResolver, "resultResolver");
        this.subRunExecutor = Objects.requireNonNull(subRunExecutor, "subRunExecutor");
        this.runDispatcher = Objects.requireNonNull(runDispatcher, "runDispatcher");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.reconcileScheduler = Objects.requireNonNull(reconcileScheduler, "reconcileScheduler");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
        this.sessionCache = Objects.requireNonNull(sessionCache, "sessionCache");
        this.deadlineScheduler = Objects.requireNonNull(deadlineScheduler, "deadlineScheduler");
        this.runEventSink = Objects.requireNonNull(runEventSink, "runEventSink");
        this.pendingChildPollHookSupplier =
                Objects.requireNonNull(pendingChildPollHookSupplier, "pendingChildPollHookSupplier");
    }

    /** Returns the number of durably admitted child dispatches awaiting a run permit. */
    int outstandingPendingChildDispatches() {
        synchronized (pendingChildLock) {
            return outstandingPendingChildDispatches;
        }
    }

    /**
     * Starts a lightweight periodic reconciler inspecting only cached sessions that hold pinned
     * non-terminal handles, imposing zero store IO when all cached sessions are idle.
     */
    void startReconcileLoop() {
        long periodMillis = Math.max(100L, DEFAULT_RECONCILE_INTERVAL.toMillis());
        try {
            reconcileScheduler.scheduleWithFixedDelay(
                    this::reconcileCachedSessionsQuietly,
                    periodMillis,
                    periodMillis,
                    TimeUnit.MILLISECONDS);
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Unable to start periodic run reconciler: {}",
                    RuntimeLifecycleManager.safeMessage(error));
        }
    }

    /** Reconciles cached sessions with locally pinned non-terminal handles and drains pending work. */
    private void reconcileCachedSessionsQuietly() {
        if (lifecycle.isClosingOrClosed()) {
            return;
        }
        for (AgentSession session : sessionCache.values()) {
            try {
                session.reconcileLocalHandles();
            } catch (RuntimeException error) {
                LOGGER.debug(
                        "Periodic reconciliation failed for session {}: {}",
                        session.key().sessionId(),
                        RuntimeLifecycleManager.safeMessage(error));
            }
        }
        drainPendingWork();
    }

    /** Queues a durably admitted child run to start as soon as a run permit is released. */
    <T> CompletionStage<ChildRunResult<T>> enqueuePendingChild(
            ChildRunAdmission admission,
            RunProfileSnapshot effectiveProfile,
            OutputContract<T> output,
            CancellationTokenSource childCancellation) {
        CompletableFuture<ChildRunResult<T>> future = new CompletableFuture<>();
        PendingChildDispatch<T> dispatch = new PendingChildDispatch<>(
                admission, effectiveProfile, output, childCancellation, future);
        boolean settleNow;
        synchronized (pendingChildLock) {
            if (pendingChildQueueClosed || lifecycle.isClosingOrClosed()) {
                settleNow = true;
            } else {
                pendingChildDispatches.add(dispatch);
                outstandingPendingChildDispatches++;
                settleNow = false;
            }
        }
        if (settleNow) {
            completePendingChildOnShutdown(dispatch);
            return future;
        }
        drainPendingWork();
        return future;
    }

    /**
     * Enqueues a deferred READY suspension or operator-resolved run into the deduplicated
     * pending-resume set and performs one non-recursive probe to close lost-wakeup races.
     */
    void enqueuePendingResume(RunKey runKey) {
        if (runKey == null || lifecycle.isNotAccepting()) {
            return;
        }
        if (pendingResumeKeys.add(runKey)) {
            pendingResumeQueue.add(runKey);
        }
        if (Boolean.TRUE.equals(inPendingResumeDispatch.get())) {
            workPumpRescan.set(true);
            return;
        }
        Optional<ExecutionAdmissionController.AdmissionPermit> retry =
                runDispatcher.tryAcquireNonBlockingRunPermit(runKey.tenantId());
        if (retry.isPresent()) {
            if (!pendingResumeKeys.remove(runKey)) {
                retry.get().close();
                return;
            }
            dispatchPendingResumeWithPermit(runKey, retry.get());
        }
    }

    /** Handles any returned run permit by waking deferred resumes and queued child runs. */
    void onRunPermitReleased() {
        if (lifecycle.isClosingOrClosed()) {
            return;
        }
        workPumpRescan.set(true);
        drainPendingWork();
    }

    /**
     * Drains deduplicated pending resumes (while {@code RUNNING}) and already-admitted queued child
     * dispatches (until {@code CLOSING}/{@code CLOSED}) with a re-scan loop so permit releases
     * arriving during an active drain never lose a wakeup, even when {@code autoRecovery=false}.
     */
    void drainPendingWork() {
        if (lifecycle.isClosingOrClosed() || !workPumpRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            do {
                workPumpRescan.set(false);
                if (!lifecycle.isNotAccepting()) {
                    drainPendingResumesOnce();
                }
                drainPendingChildDispatchesOnce();
            } while (workPumpRescan.get() && !lifecycle.isClosingOrClosed());
        } finally {
            workPumpRunning.set(false);
            if (workPumpRescan.get() && !lifecycle.isClosingOrClosed()) {
                drainPendingWork();
            }
        }
    }

    /** Clears pending resume queues and reconciles queued child dispatches on shutdown. */
    void clearOnShutdown() {
        pendingResumeKeys.clear();
        pendingResumeQueue.clear();
        cancelPendingChildDispatches();
    }

    /**
     * Emits {@link AgentEvent.SubRunEnded} on the parent run timeline before checking whether an
     * open durable {@code CHILD_WAIT} suspension can now be resolved or deferred until the parent
     * releases its local session permit.
     */
    void onChildRunEnded(
            RunKey parentRun, RunKey childRun, RunState terminalState, String errorCode) {
        if (terminalState != null && terminalState.isTerminal()) {
            String safeCode = errorCode == null || errorCode.isBlank() ? null : errorCode;
            runEventSink.publish(
                    parentRun,
                    new AgentEvent.SubRunEnded(parentRun, childRun, terminalState, safeCode));
        }
        AgentSession cached = sessionCache.getCached(parentRun.sessionKey());
        if (cached != null && cached.deferChildWaitIfBusy(parentRun)) {
            return;
        }
        tryWakeChildWait(parentRun);
    }

    /**
     * Re-checks open durable {@code CHILD_WAIT} suspensions after a parent parks in
     * {@code SUSPENDED} asynchronously so a child completing during parking can never strand it.
     */
    void onRunParked(RunKey runKey) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        try {
            executor.execute(() -> {
                try {
                    tryWakeChildWait(runKey);
                } catch (RuntimeException error) {
                    LOGGER.debug(
                            "Post-park child-wait check failed for {}: {}",
                            runKey,
                            RuntimeLifecycleManager.safeMessage(error));
                }
                deadlineScheduler.scheduleInInstanceSuspensionDeadlines(runKey, 0);
            });
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Unable to schedule post-park check for {}: {}",
                    runKey,
                    RuntimeLifecycleManager.safeMessage(error));
            deadlineScheduler.retryScheduleGenericSuspensionDeadlines(runKey, 0, error);
        }
    }

    /**
     * Scans durable sessions for {@code SUSPENDED} runs holding open {@code CHILD_WAIT} items so
     * children completed on another instance immediately wake restarted parents and still-pending
     * waits receive deadline timers even when {@code autoRecovery()} is disabled.
     *
     * @return number of open {@code CHILD_WAIT} runs inspected
     */
    int reconcileOpenChildWaits() {
        if (lifecycle.isNotAccepting()) {
            return 0;
        }
        int inspected = 0;
        int offset = 0;
        while (!lifecycle.isNotAccepting()) {
            List<SessionSnapshot> page;
            try {
                page = store.listAllSessions(RECONCILE_PAGE_SIZE, offset);
            } catch (RuntimeException error) {
                LOGGER.debug(
                        "Open child-wait scan failed: {}",
                        RuntimeLifecycleManager.safeMessage(error));
                break;
            }
            if (page.isEmpty()) {
                break;
            }
            for (SessionSnapshot session : page) {
                if (lifecycle.isNotAccepting()) {
                    break;
                }
                try {
                    for (StoredRun run : store.listRuns(session.key())) {
                        if (run.state() != RunState.SUSPENDED) {
                            continue;
                        }
                        Optional<SuspensionBatch> openOpt = store.findOpen(run.key());
                        if (openOpt.isEmpty() || openOpt.get().state() != SuspensionState.OPEN) {
                            continue;
                        }
                        if (hasPendingChildWait(openOpt.get())) {
                            inspected++;
                            tryWakeChildWait(run.key());
                        }
                    }
                } catch (RuntimeException error) {
                    LOGGER.debug(
                            "Skipping open child-wait reconciliation for session {}: {}",
                            session.sessionId(),
                            RuntimeLifecycleManager.safeMessage(error));
                }
            }
            if (page.size() < RECONCILE_PAGE_SIZE) {
                break;
            }
            offset += page.size();
        }
        return inspected;
    }

    /**
     * Evaluates any pending {@code CHILD_WAIT} items on {@code parentRun}'s open suspension batch,
     * advancing the tracked batch revision after every accepted submission so multiple items in
     * one batch complete in a single wake pass.
     */
    void tryWakeChildWait(RunKey parentRun) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        for (int attempt = 0; attempt < MAX_CHILD_WAIT_RETRIES; attempt++) {
            Optional<SuspensionBatch> openOpt = store.findOpen(parentRun);
            if (openOpt.isEmpty() || openOpt.get().state() != SuspensionState.OPEN) {
                deadlineScheduler.cancelScheduledDeadlinesForRun(parentRun);
                return;
            }
            SuspensionBatch batch = openOpt.get();
            boolean retried = false;
            List<PendingChildWaitDeadline> pendingDeadlines = new ArrayList<>();
            for (SuspensionItem item : batch.items()) {
                if (item.state() != ItemState.PENDING
                        || !(item.request() instanceof ChildWaitRequest waitRequest)) {
                    continue;
                }
                Instant now = clock.instant();
                Instant effectiveDeadline = item.effectiveExpiresAt();
                if (effectiveDeadline != null && !effectiveDeadline.isAfter(now)) {
                    if (!expireOverdueChildWait(parentRun, item, now)) {
                        deadlineScheduler.scheduleSiblingChildWaitDeadlines(
                                parentRun, batch, item.itemId(), now);
                        return;
                    }
                    retried = true;
                    break;
                }
                Optional<ChildWaitResult> satisfied =
                        subRunExecutor.evaluateChildWait(parentRun, waitRequest);
                if (satisfied.isEmpty()) {
                    if (effectiveDeadline != null) {
                        pendingDeadlines.add(
                                new PendingChildWaitDeadline(item.itemId(), effectiveDeadline));
                    }
                    continue;
                }
                SuspensionSubmission submission = new SuspensionSubmission(
                        item.itemId(),
                        batch.revision(),
                        CHILD_WAIT_OP_PREFIX + batch.batchId() + ":" + item.itemId(),
                        SYSTEM_CHILD_WAIT_ACTOR,
                        satisfied.get());
                try {
                    SuspensionSubmitResult result = suspensionService.submitChildWaitResult(
                            parentRun, batch.batchId(), submission);
                    deadlineScheduler.cancelScheduledDeadline(
                            RuntimeDeadlineScheduler.childWaitDeadlineKey(parentRun, item.itemId()));
                    batch = result.batch();
                    if (result.becameReady() || batch.state() != SuspensionState.OPEN) {
                        deadlineScheduler.cancelScheduledDeadlinesForRun(parentRun);
                        return;
                    }
                } catch (SessionConflictException conflict) {
                    retried = true;
                    break;
                } catch (JaException error) {
                    if (error.errorCode() == JaErrorCode.SUSPENSION_CONFLICT) {
                        retried = true;
                        break;
                    }
                    if (error.errorCode() == JaErrorCode.SUSPENSION_EXPIRED) {
                        Instant expiryNow = clock.instant();
                        if (effectiveDeadline != null && effectiveDeadline.isAfter(expiryNow)) {
                            expiryNow = effectiveDeadline;
                        }
                        if (!expireOverdueChildWait(parentRun, item, expiryNow)) {
                            deadlineScheduler.scheduleSiblingChildWaitDeadlines(
                                    parentRun, batch, item.itemId(), expiryNow);
                            return;
                        }
                        retried = true;
                        break;
                    }
                    throw error;
                }
            }
            if (!retried) {
                for (PendingChildWaitDeadline pending : pendingDeadlines) {
                    deadlineScheduler.scheduleChildWaitDeadline(
                            parentRun, pending.itemId(), pending.deadline());
                }
                return;
            }
        }
    }

    /** Schedules a delayed pending-resume retry after a transient lookup or dispatch failure. */
    void schedulePendingResumeRetry(RunKey runKey) {
        schedulePendingResumeRetry(runKey, 100L);
    }

    /** Schedules a delayed pending-resume retry with a caller-supplied backoff delay. */
    void schedulePendingResumeRetry(RunKey runKey, long delayMillis) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        long boundedDelay = Math.max(10L, delayMillis);
        try {
            reconcileScheduler.schedule(
                    () -> {
                        if (!lifecycle.isNotAccepting()) {
                            enqueuePendingResume(runKey);
                        }
                    },
                    boundedDelay,
                    TimeUnit.MILLISECONDS);
        } catch (RuntimeException ignored) {
            // Runtime shutting down; durable state remains recoverable on restart.
        }
    }

    /** Routes a {@code READY} suspension wakeup with eviction pinning and transient retry. */
    void onSuspensionReady(RunKey runKey) {
        deadlineScheduler.cancelScheduledDeadlinesForRun(runKey);
        if (lifecycle.isNotAccepting()) {
            return;
        }
        try {
            Optional<AgentSession> sessionOpt =
                    sessionCache.openPinnedSessionForResume(runKey.sessionKey());
            if (sessionOpt.isEmpty()) {
                return;
            }
            AgentSession session = sessionOpt.get();
            try {
                session.resumeReadyRun(runKey);
            } finally {
                session.unpinForAdmission();
            }
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Initial READY wakeup failed for {}: {}",
                    runKey,
                    RuntimeLifecycleManager.safeMessage(error));
            schedulePendingResumeRetry(runKey);
        }
    }

    /** Submits one fenced {@code RunEngine.advance} execution transferring ownership of {@code runPermit}. */
    void dispatchAdvance(
            RunKey runKey,
            ExecutionFence fence,
            ExecutionAdmissionController.AdmissionPermit runPermit) {
        if (lifecycle.isNotAccepting()) {
            if (runPermit != null) {
                runPermit.close();
            }
            return;
        }
        boolean transferred = false;
        try {
            Optional<AgentSession> sessionOpt =
                    sessionCache.openPinnedSessionForResume(runKey.sessionKey());
            if (sessionOpt.isEmpty()) {
                return;
            }
            AgentSession session = sessionOpt.get();
            try {
                transferred = true;
                session.advanceClaimedRun(runKey, fence, runPermit);
            } finally {
                session.unpinForAdmission();
            }
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Run advance failed for {}: {}",
                    runKey,
                    RuntimeLifecycleManager.safeMessage(error));
            schedulePendingResumeRetry(runKey);
        } finally {
            if (!transferred && runPermit != null) {
                runPermit.close();
            }
        }
    }

    /** Logs pre-claim recovery rejections with sanitized diagnostics. */
    void logRecoveryRejection(RunKey runKey, RecoveryValidationResult.Rejected rejected) {
        String reason = SensitiveDataSanitizer.sanitizeDiagnostic(
                rejected.reason(), MAX_DIAGNOSTIC_CHARS);
        if (!rejected.terminal()) {
            LOGGER.debug(
                    "Skipping recovery for {}: code={}, reason={}", runKey, rejected.code(), reason);
            return;
        }
        String registrationHint = "OUTPUT_CONTRACT_MISSING".equals(rejected.code())
                        || "OUTPUT_CONTRACT_MISMATCH".equals(rejected.code())
                ? "; recoverable structured runs require a matching contract registered with AgentRuntime.Builder.outputContract(...)"
                : "";
        LOGGER.warn(
                "Recovery rejected for {}: code={}, reason={}{}",
                runKey,
                rejected.code(),
                reason,
                registrationHint);
        AgentSession localSession = sessionCache.getCached(runKey.sessionKey());
        if (localSession != null) {
            localSession.failLiveObserversForRecoveryRejection(runKey, rejected);
        }
    }

    /** Performs one bounded sweep over pending resumes so a saturated tenant cannot block others. */
    private void drainPendingResumesOnce() {
        int budget = pendingResumeQueue.size();
        for (int index = 0; index < budget && !lifecycle.isNotAccepting(); index++) {
            RunKey runKey = pendingResumeQueue.poll();
            if (runKey == null) {
                break;
            }
            if (!pendingResumeKeys.contains(runKey)) {
                continue;
            }
            Optional<ExecutionAdmissionController.AdmissionPermit> permitOpt =
                    runDispatcher.tryAcquireNonBlockingRunPermit(runKey.tenantId());
            if (permitOpt.isEmpty()) {
                if (pendingResumeKeys.contains(runKey)) {
                    pendingResumeQueue.add(runKey);
                }
                continue;
            }
            if (!pendingResumeKeys.remove(runKey)) {
                permitOpt.get().close();
                continue;
            }
            dispatchPendingResumeWithPermit(runKey, permitOpt.get());
        }
    }

    /** Transfers a pre-acquired permit to the owning session for a deferred READY or resolved resume. */
    private void dispatchPendingResumeWithPermit(
            RunKey runKey, ExecutionAdmissionController.AdmissionPermit runPermit) {
        boolean transferred = false;
        try {
            Optional<AgentSession> sessionOpt =
                    sessionCache.openPinnedSessionForResume(runKey.sessionKey());
            if (sessionOpt.isEmpty()) {
                return;
            }
            AgentSession session = sessionOpt.get();
            inPendingResumeDispatch.set(Boolean.TRUE);
            try {
                transferred = true;
                session.resumeWithPreAcquiredPermit(runKey, runPermit);
            } finally {
                inPendingResumeDispatch.remove();
                session.unpinForAdmission();
            }
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Pending resume dispatch failed for {}: {}",
                    runKey,
                    RuntimeLifecycleManager.safeMessage(error));
            schedulePendingResumeRetry(runKey);
        } finally {
            if (!transferred) {
                runPermit.close();
            }
        }
    }

    /** Performs one bounded sweep over queued child runs so a saturated tenant cannot block others. */
    private void drainPendingChildDispatchesOnce() {
        int budget;
        synchronized (pendingChildLock) {
            budget = pendingChildDispatches.size();
        }
        List<PendingChildDispatch<?>> rejectedForShutdown = null;
        for (int index = 0; index < budget && !lifecycle.isClosingOrClosed(); index++) {
            PendingChildDispatch<?> next;
            synchronized (pendingChildLock) {
                if (pendingChildQueueClosed || lifecycle.isClosingOrClosed()) {
                    break;
                }
                next = pendingChildDispatches.poll();
            }
            if (next == null) {
                break;
            }
            // Keep outstandingPendingChildDispatches incremented across dequeue and permit acquisition
            // so drain() never observes a transient zero gap before activeGlobalRuns increments.
            Runnable pollHook = pendingChildPollHookSupplier.get();
            if (pollHook != null) {
                pollHook.run();
            }
            String tenantId = next.admission().initialRun().sessionKey().tenantId();
            Optional<ExecutionAdmissionController.AdmissionPermit> permitOpt;
            try {
                permitOpt = runDispatcher.tryAcquireNonBlockingRunPermit(tenantId);
            } catch (RuntimeException error) {
                if (!requeueOrMarkShutdown(next)) {
                    if (rejectedForShutdown == null) {
                        rejectedForShutdown = new ArrayList<>();
                    }
                    rejectedForShutdown.add(next);
                }
                LOGGER.warn(
                        "Failed to probe run permit for queued child {}: {}",
                        next.admission().initialRun().key(),
                        RuntimeLifecycleManager.safeMessage(error));
                continue;
            }
            if (permitOpt.isEmpty()) {
                if (!requeueOrMarkShutdown(next)) {
                    if (rejectedForShutdown == null) {
                        rejectedForShutdown = new ArrayList<>();
                    }
                    rejectedForShutdown.add(next);
                }
                continue;
            }
            boolean shutdownAfterPermit;
            synchronized (pendingChildLock) {
                outstandingPendingChildDispatches--;
                shutdownAfterPermit = pendingChildQueueClosed || lifecycle.isClosingOrClosed();
            }
            if (shutdownAfterPermit) {
                permitOpt.get().close();
                if (rejectedForShutdown == null) {
                    rejectedForShutdown = new ArrayList<>();
                }
                rejectedForShutdown.add(next);
                continue;
            }
            dispatchPendingChild(next, permitOpt.get());
        }
        if (rejectedForShutdown != null) {
            for (PendingChildDispatch<?> pending : rejectedForShutdown) {
                completePendingChildOnShutdown(pending);
            }
        }
    }

    /** Requeues a child dispatch if open, otherwise decrements the outstanding counter for shutdown. */
    private boolean requeueOrMarkShutdown(PendingChildDispatch<?> next) {
        synchronized (pendingChildLock) {
            if (pendingChildQueueClosed || lifecycle.isClosingOrClosed()) {
                outstandingPendingChildDispatches--;
                return false;
            }
            pendingChildDispatches.add(next);
            return true;
        }
    }

    /** Bridges wildcard capture to launch one queued child run with its pre-acquired permit. */
    private <T> void dispatchPendingChild(
            PendingChildDispatch<T> pending,
            ExecutionAdmissionController.AdmissionPermit runPermit) {
        try {
            AgentSession childSession =
                    sessionCache.openPinnedSessionForAdmittedChild(pending.admission().snapshot().key());
            CompletionStage<ChildRunResult<T>> stage;
            try {
                stage = childSession.startChildRunWithPermit(
                        pending.admission(),
                        pending.effectiveProfile(),
                        pending.output(),
                        pending.childCancellation(),
                        runPermit);
            } finally {
                childSession.unpinForAdmission();
            }
            stage.whenComplete((result, error) -> {
                if (error != null) {
                    pending.future().completeExceptionally(error);
                } else {
                    pending.future().complete(result);
                }
            });
        } catch (RuntimeException error) {
            runPermit.close();
            pending.future().completeExceptionally(error);
        }
    }

    /** Reconciles still-queued child dispatches against durable state during runtime shutdown. */
    private void cancelPendingChildDispatches() {
        List<PendingChildDispatch<?>> drained = new ArrayList<>();
        synchronized (pendingChildLock) {
            pendingChildQueueClosed = true;
            PendingChildDispatch<?> pending;
            while ((pending = pendingChildDispatches.poll()) != null) {
                drained.add(pending);
            }
            outstandingPendingChildDispatches -= drained.size();
        }
        for (PendingChildDispatch<?> pending : drained) {
            completePendingChildOnShutdown(pending);
        }
    }

    /** Resolves one queued child future factually from {@link AgentStore#findRun(RunKey)} during shutdown. */
    private <T> void completePendingChildOnShutdown(PendingChildDispatch<T> pending) {
        RunKey childKey = pending.admission().initialRun().key();
        pending.childCancellation().cancel("Runtime shutting down");
        try {
            Optional<StoredRun> storedOpt = store.findRun(childKey);
            if (storedOpt.isEmpty()) {
                pending.future().completeExceptionally(JaException.runAdmissionOutcomeUnknown(
                        "Runtime shut down and durable record for queued child run '"
                                + childKey.runId() + "' is missing; reconcile before retrying",
                        null));
                return;
            }
            StoredRun stored = storedOpt.get();
            if (stored.state().isTerminal()) {
                @SuppressWarnings("unchecked")
                AgentResult<T> resolved = pending.output() != null
                        ? resultResolver.resolveStrict(stored, pending.output())
                        : (AgentResult<T>) resultResolver.resolveWithRegisteredContract(stored);
                pending.future().complete(new ChildRunResult<>(
                        childKey,
                        resolved.state(),
                        resolved.finalMessage() == null ? "" : resolved.finalMessage().text(),
                        resolved.value(),
                        resolved.usage(),
                        resolved.failure()));
                return;
            }
            pending.future().completeExceptionally(JaException.runAdmissionOutcomeUnknown(
                    "Runtime shut down before queued child run '" + childKey.runId()
                            + "' could be dispatched; durable state is " + stored.state(),
                    null));
        } catch (RuntimeException error) {
            pending.future().completeExceptionally(JaException.runAdmissionOutcomeUnknown(
                    "Runtime shut down while reconciling queued child run '" + childKey.runId() + "'",
                    error));
        }
    }

    /** Expires overdue suspension items for {@code parentRun} via {@link SuspensionService#expireOpenForRun}. */
    private boolean expireOverdueChildWait(RunKey parentRun, SuspensionItem item, Instant now) {
        try {
            suspensionService.expireOpenForRun(parentRun, now);
            return true;
        } catch (SessionNotFoundException notFound) {
            LOGGER.debug(
                    "Child-wait expiry skipped because run/session is missing for {}: {}",
                    parentRun,
                    RuntimeLifecycleManager.safeMessage(notFound));
            return false;
        } catch (SessionConflictException conflict) {
            return true;
        } catch (RuntimeException error) {
            if (lifecycle.isNotAccepting()) {
                return false;
            }
            if (error instanceof JaException ja
                    && ja.errorCode() == JaErrorCode.SUSPENSION_CONFLICT) {
                return true;
            }
            Instant retryDeadline = item.effectiveExpiresAt() != null ? item.effectiveExpiresAt() : now;
            deadlineScheduler.retryChildWaitDeadline(
                    RuntimeDeadlineScheduler.childWaitDeadlineKey(parentRun, item.itemId()),
                    parentRun,
                    item.itemId(),
                    retryDeadline,
                    1,
                    error);
            return false;
        }
    }

    /** Returns whether a suspension batch contains at least one pending {@code CHILD_WAIT} item. */
    private static boolean hasPendingChildWait(SuspensionBatch batch) {
        for (SuspensionItem item : batch.items()) {
            if (item.state() == ItemState.PENDING && item.request() instanceof ChildWaitRequest) {
                return true;
            }
        }
        return false;
    }

    /** Holds one durably admitted child run waiting for a released run permit. */
    private record PendingChildDispatch<T>(
            ChildRunAdmission admission,
            RunProfileSnapshot effectiveProfile,
            OutputContract<T> output,
            CancellationTokenSource childCancellation,
            CompletableFuture<ChildRunResult<T>> future) {
    }

    /** Tracks one unsatisfied {@code CHILD_WAIT} item needing a scheduled deadline expiry task. */
    private record PendingChildWaitDeadline(String itemId, Instant deadline) {
    }
}
