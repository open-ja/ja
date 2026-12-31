/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionRequest;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.internal.SegmentLease;
import io.github.kongweiguang.ja.agent.governance.BudgetTracker;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.OperationKeys;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates manual compaction permit acquisition, idempotent replay resolution, deadline scheduling, and shutdown linkage.
 *
 * @author kongweiguang
 */
final class SessionCompactionCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionCompactionCoordinator.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionCompactionCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /** Manually compacts an idle session, returning the committed boundary payload when applied. */
    public Optional<CompactionPayload> compact() {
        CompactionOutcome outcome = compact(CompactionRequest.manual());
        return outcome.isApplied() ? Optional.of(outcome.payload()) : Optional.empty();
    }

    /**
     * Manually compacts an idle session under a scoped {@link SessionLifecycle.SessionPermit} and
     * a durable entryless {@code StartRunCommand} reservation.
     *
     * <p>Reserving durable ownership before calling {@link CompactionStrategy#compact} guarantees
     * cross-node exclusivity, lease heartbeats, truthful crash recovery ({@code FAILED/C0409} with
     * {@code unknownUsagePresent=true}), and exact replay outcomes without re-invoking providers.
     */
    public CompactionOutcome compact(CompactionRequest request) {
        Objects.requireNonNull(request, "request");
        try {
            try (SessionLifecycle.SessionPermit permit =
                    session.lifecycle.acquire(SessionLifecycle.Operation.COMPACT)) {
                AtomicBoolean compactShutdown = new AtomicBoolean();
                synchronized (state.stateLock) {
                    if (SessionCoordinationSupport.isClosingOrClosedLocked(session, state)) {
                        compactShutdown.set(true);
                    } else {
                        state.activeCompactShutdowns.add(compactShutdown);
                    }
                }
                try {
                    return compactWithPermit(request, permit, compactShutdown);
                } finally {
                    synchronized (state.stateLock) {
                        state.activeCompactShutdowns.remove(compactShutdown);
                    }
                }
            }
        } finally {
            session.segmentCoordinator.drainPendingSignalsAfterPermitRelease();
        }
    }

    /** Executes manual compaction under an acquired session permit and runtime admission barrier. */
    CompactionOutcome compactWithPermit(
            CompactionRequest request,
            SessionLifecycle.SessionPermit permit,
            AtomicBoolean compactShutdown) {
        session.profileSupport.reconcileLocalHandles();
        session.runStarter.ensureNoOpenSuspension();
        String callerOperationKey = request.operationKey() != null
                ? OperationKeys.requireValidOperationKey(request.operationKey())
                : null;
        String fingerprint = SessionCompactionSupport.compactionRequestFingerprint(request);
        ResolvedRunProfile operationProfile = session.profileSupport.activeOrDefaultResolvedProfile();
        RunProfileSnapshot profileSnapshot = operationProfile.snapshot();
        ContextPolicy effectiveContextPolicy = operationProfile.effectiveContextPolicy();
        long startNanos = System.nanoTime();
        Instant operationStartedAt = session.deps.clock().instant();
        RunBudget budget = profileSnapshot.budget();
        Instant absoluteDeadline = SessionCompactionSupport.computeAbsoluteDeadline(budget, operationStartedAt);
        BudgetTracker budgetTracker = new BudgetTracker(
                budget,
                RunAccounting.ZERO,
                session.deps.costEstimator(),
                session.deps.clock(),
                operationStartedAt);
        if (callerOperationKey != null) {
            Optional<StoredOperation> existingOpOpt =
                    session.deps.runStore().findOperation(session.key, callerOperationKey);
            if (existingOpOpt.isPresent()) {
                StoredOperation bound = existingOpOpt.get();
                if (!bound.requestFingerprint().equals(fingerprint)) {
                    throw new SessionConflictException(
                            session.key.sessionId(),
                            "Compaction operation key '" + callerOperationKey
                                    + "' was already bound with a different request fingerprint");
                }
                StoredRun existingRun = session.deps.runStore()
                        .findRun(RunKey.of(session.key, bound.runId()))
                        .orElseThrow(() -> JaException.runAdmissionOutcomeUnknown(
                                "Compaction operation key '" + callerOperationKey
                                        + "' is bound to missing run '" + bound.runId() + "'",
                                null));
                return resolveReplayedManualCompaction(
                        existingRun, callerOperationKey, absoluteDeadline, permit.cancellation());
            }
        }
        SessionCompactionSupport.checkCompactionDeadline(absoluteDeadline, session.deps.clock().instant());

        session.deps.beginAdmission().run();
        boolean admissionReleased = false;
        ExecutionAdmission.AdmissionPermit runPermit = null;
        try {
            if (!session.deps.acceptsNewWork().getAsBoolean()) {
                throw SessionCoordinationSupport.notAcceptingWork("new compactions");
            }
            Duration remainingForAdmission =
                    SessionCompactionSupport.remainingDuration(absoluteDeadline, session.deps.clock().instant());
            if (isExpiredDuration(remainingForAdmission)) {
                throw JaException.budgetExceeded("Manual compaction exceeded budget deadline");
            }
            runPermit = session.deps.executionAdmission().acquireRun(
                    session.key.tenantId(), permit.cancellation(), remainingForAdmission);
            if (!session.deps.acceptsNewWork().getAsBoolean()) {
                throw SessionCoordinationSupport.notAcceptingWork("new compactions");
            }
            SessionReadView readView = session.deps.sessionStore().readActive(session.key);
            SessionTree tree = session.deps.sessionStore().readTree(session.key);
            SessionSnapshot expectedSnapshot = readView.session();
            SessionCoordinationSupport.ContextMeasurement measurement =
                    SessionCoordinationSupport.measureContextUsage(session, readView, operationProfile);
            ContextUsage usage = measurement.usage();
            long fixedRequestTokens = session.contextManager.fixedRequestTokens(
                    measurement.systemPrompt(),
                    measurement.promptSections(),
                    measurement.tools(),
                    0L);
            Instant nowBeforeReserve = session.deps.clock().instant();
            SessionCompactionSupport.checkCompactionDeadline(absoluteDeadline, nowBeforeReserve);
            if (!session.deps.acceptsNewWork().getAsBoolean()) {
                throw SessionCoordinationSupport.notAcceptingWork("new compactions");
            }
            String compactionRunId = UUID.randomUUID().toString();
            RunKey compactionRunKey = RunKey.of(session.key, compactionRunId);
            String operationKey = callerOperationKey != null
                    ? callerOperationKey
                    : AgentSession.COMPACT_OPERATION_PREFIX + compactionRunId;
            ExecutionFence initialFence = new ExecutionFence(
                    session.deps.instanceId(), 0L, nowBeforeReserve.plus(session.deps.leaseDuration()));
            RunAccounting initialAccounting = RunAccounting.ZERO.withUnknownUsage();
            Map<String, Object> inProgressMetadata = SessionCompactionSupport.encodeManualCompactionMetadata(
                    request.trigger(), "IN_PROGRESS", null, false);
            StoredRun startRun = new StoredRun(
                    compactionRunKey,
                    RunState.RUNNING,
                    ExecutionPhase.FINALIZE_RUN,
                    0L,
                    initialFence,
                    null,
                    null,
                    profileSnapshot,
                    initialAccounting,
                    null,
                    null,
                    null,
                    null,
                    0,
                    JaErrorCode.RUN_ADMISSION_OUTCOME_UNKNOWN.code(),
                    "Manual compaction interrupted before completion; outcome and usage unknown",
                    inProgressMetadata,
                    nowBeforeReserve,
                    nowBeforeReserve,
                    null);
            RunCheckpoint startCheckpoint = new RunCheckpoint(
                    compactionRunKey,
                    0L,
                    ExecutionPhase.FINALIZE_RUN,
                    0,
                    expectedSnapshot.tipEntryId(),
                    null,
                    null,
                    profileSnapshot,
                    TurnSnapshot.initial(0),
                    initialAccounting,
                    OutputProgress.none(),
                    PendingQueues.empty(),
                    List.of());
            Map<String, Object> startedPayload = JsonMaps.builder()
                    .put("trigger", request.trigger().name())
                    .put("status", "IN_PROGRESS")
                    .build();
            CommitResult started = session.deps.runStore().start(new StartRunCommand(
                    session.key,
                    expectedSnapshot.version(),
                    expectedSnapshot.tipEntryId(),
                    EntryBatch.of(List.of()),
                    startRun,
                    startCheckpoint,
                    operationKey,
                    fingerprint,
                    initialFence,
                    List.of(new JournalEventDraft(
                            "context.compaction_started",
                            null,
                            startedPayload))));
            admissionReleased = true;
            session.deps.endAdmission().run();
            if (started.idempotentReplay()) {
                runPermit.close();
                runPermit = null;
                return resolveReplayedManualCompaction(
                        started.run(), callerOperationKey, absoluteDeadline, permit.cancellation());
            }
            Instant nowAfterReserve = session.deps.clock().instant();
            if (started.run().fence() == null || started.run().fence().isExpiredAt(nowAfterReserve)) {
                throw JaException.runAdmissionOutcomeUnknown(
                        "Manual compaction reservation lease expired before summary invocation",
                        null);
            }
            Duration remainingForProvider = SessionCompactionSupport.remainingDuration(absoluteDeadline, nowAfterReserve);
            if (isExpiredDuration(remainingForProvider)) {
                throw failDeadlineExceeded(
                        started, startCheckpoint, request, startNanos, RunAccounting.ZERO, started.run().fence(), null);
            }
            if (isCompactShutdownTriggered(compactShutdown)) {
                throw SessionCompactionSupport.compactionShutdownOutcomeUnknown(null);
            }
            AtomicBoolean deadlineFired = new AtomicBoolean();
            int modelCallsBefore = budgetTracker.snapshot(Duration.ZERO).modelCalls();
            try (CancellationTokenSource compactionCancel = new CancellationTokenSource();
                    SegmentLease lease = SegmentLease.create(
                            session.deps.runStore(),
                            started.run().key(),
                            started.run().fence(),
                            session.deps.leaseDuration(),
                            session.deps.clock(),
                            () -> compactionCancel.cancel("Manual compaction lease lost"),
                            intent -> compactionCancel.cancel(SessionAbortCoordinator.normalizeAbortReason(intent.reason())),
                            session.deps.operationalMetrics(),
                            null)) {
                if (!lease.startEnsuringFreshLease()) {
                    throw JaException.runAdmissionOutcomeUnknown(
                            "Manual compaction lease could not be confirmed before summary invocation",
                            null);
                }
                remainingForProvider = SessionCompactionSupport.remainingDuration(absoluteDeadline, session.deps.clock().instant());
                if (isExpiredDuration(remainingForProvider)) {
                    throw failDeadlineExceeded(
                            started, startCheckpoint, request, startNanos, RunAccounting.ZERO, lease.currentFence(), null);
                }
                AutoCloseable parentLink = permit.cancellation().onCancel(
                        () -> compactionCancel.cancel(permit.cancellation().reason()));
                ScheduledFuture<?> deadlineTimer = scheduleCompactionDeadline(
                        remainingForProvider, deadlineFired, compactionCancel);
                CompactionOutcome outcome;
                budgetTracker.attachOwnershipGuard(() -> {
                    if (lease.isFenceLost()
                            || lease.currentFence().isExpiredAt(session.deps.clock().instant())) {
                        compactionCancel.cancel("Manual compaction lease lost or expired");
                        throw new SessionConflictException(
                                session.sessionId(),
                                "Manual compaction lease lost or expired for run "
                                        + started.run().runId());
                    }
                });
                try {
                    outcome = session.deps.compactionStrategy().compact(
                            tree,
                            effectiveContextPolicy,
                            request,
                            fixedRequestTokens,
                            usage.effectiveInputTokens(),
                            usage.source(),
                            budgetTracker,
                            absoluteDeadline,
                            session.deps.ttftTimeout(),
                            compactionCancel);
                } catch (SessionConflictException conflict) {
                    if (isCompactShutdownTriggered(compactShutdown)) {
                        throw SessionCompactionSupport.compactionShutdownOutcomeUnknown(conflict);
                    }
                    throw JaException.runAdmissionOutcomeUnknown(
                            "Manual compaction lease expired before completion; reconcile before retrying",
                            conflict);
                } catch (RuntimeException error) {
                    throw handleCompactionFailure(
                            error,
                            compactShutdown,
                            lease,
                            started,
                            startCheckpoint,
                            request,
                            budgetTracker,
                            startNanos,
                            modelCallsBefore,
                            deadlineFired.get(),
                            compactionCancel);
                } finally {
                    budgetTracker.attachOwnershipGuard(null);
                    if (deadlineTimer != null) {
                        deadlineTimer.cancel(false);
                    }
                    try {
                        parentLink.close();
                    } catch (Exception ignored) {
                        LOGGER.debug("Failed to close compaction cancellation link", ignored);
                    }
                }
                Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
                // Only record summary usage when the strategy did not already settle against the tracker.
                if (budgetTracker.snapshot(elapsed).modelCalls() == modelCallsBefore
                        && outcome.summaryUsage() != null
                        && outcome.summaryUsage().totalTokens() > 0) {
                    budgetTracker.recordCompactionUsage(
                            profileSnapshot.defaultModel(), outcome.summaryUsage());
                }
                RunAccounting accounting = SessionCompactionSupport.snapshotCompactionAccounting(
                        budgetTracker, elapsed, modelCallsBefore, deadlineFired.get());
                if (isCompactShutdownTriggered(compactShutdown)
                        && (outcome.status() == CompactionStatus.CANCELLED
                                || permit.cancellation().isCancelled()
                                || compactionCancel.isCancelled())) {
                    throw SessionCompactionSupport.compactionShutdownOutcomeUnknown(null);
                }
                ensureLeaseStillValid(lease, compactShutdown, null);
                if (deadlineFired.get()) {
                    throw failDeadlineExceeded(
                            started, startCheckpoint, request, startNanos, accounting, lease.currentFence(), null);
                }
                if (!outcome.isApplied()) {
                    try {
                        session.compactionSupport.finishManualCompactionAttempt(
                                started,
                                startCheckpoint,
                                request,
                                null,
                                outcome,
                                accounting,
                                false,
                                lease.currentFence());
                    } catch (SessionConflictException conflict) {
                        throw JaException.runAdmissionOutcomeUnknown(
                                "Manual compaction lease lost before finalization commit; reconcile before retrying",
                                conflict);
                    }
                    return outcome;
                }
                if (permit.cancellation().isCancelled()) {
                    if (isCompactShutdownTriggered(compactShutdown)) {
                        throw SessionCompactionSupport.compactionShutdownOutcomeUnknown(null);
                    }
                    String reason = SessionAbortCoordinator.normalizeAbortReason(permit.cancellation().reason());
                    JaException cancelled = JaException.cancelled(reason);
                    session.compactionSupport.finishManualCompactionSuppressingSecondary(
                            started,
                            startCheckpoint,
                            request,
                            null,
                            CompactionOutcome.cancelled(reason, Usage.ZERO, elapsed),
                            accounting,
                            false,
                            lease.currentFence(),
                            cancelled);
                    throw cancelled;
                }
                try {
                    session.compactionSupport.finishManualCompactionAttempt(
                            started,
                            startCheckpoint,
                            request,
                            outcome.payload(),
                            outcome,
                            accounting,
                            false,
                            lease.currentFence());
                } catch (SessionConflictException conflict) {
                    throw JaException.runAdmissionOutcomeUnknown(
                            "Manual compaction lease lost before finalization commit; reconcile before retrying",
                            conflict);
                }
                session.contextManager.invalidateAnchor();
                return outcome;
            }
        } finally {
            if (!admissionReleased) {
                session.deps.endAdmission().run();
            }
            if (runPermit != null) {
                runPermit.close();
            }
        }
    }

    /**
     * Resolves a replayed manual compaction operation strictly from durable state with zero
     * provider calls, waiting boundedly against the remaining {@code absoluteDeadline} only when
     * the owning attempt is still in progress.
     */
    CompactionOutcome resolveReplayedManualCompaction(
            StoredRun initialStored,
            String callerOperationKey,
            Instant absoluteDeadline,
            CancellationToken cancellation) {
        StoredRun stored = initialStored;
        boolean hasCompactionMeta = SessionCompactionSupport.isManualCompactionMetadata(stored.terminalResultJson());
        if (!hasCompactionMeta) {
            if (stored.finalEntryId() == null) {
                throw new SessionConflictException(
                        session.key.sessionId(),
                        "Operation key '" + callerOperationKey
                                + "' is already bound to a non-compaction run");
            }
            SessionTree tree = session.deps.sessionStore().readTree(session.key);
            Optional<SessionEntry> entryOpt = tree.findEntry(stored.finalEntryId());
            if (entryOpt.isEmpty() || entryOpt.get().type() != EntryType.COMPACTION) {
                throw new SessionConflictException(
                        session.key.sessionId(),
                        "Operation key '" + callerOperationKey
                                + "' is already bound to a non-compaction run");
            }
        }
        if (!stored.state().isTerminal()) {
            // Recompute remaining budget immediately before waiting so earlier stages shrink the cap.
            Duration remaining = SessionCompactionSupport.remainingDuration(absoluteDeadline, session.deps.clock().instant());
            if (remaining != null && (remaining.isZero() || remaining.isNegative())) {
                throw JaException.runAdmissionOutcomeUnknown(
                        "Manual compaction run '" + stored.runId()
                                + "' is still " + stored.state() + "; reconcile before retrying",
                        null);
            }
            Duration maxWait = remaining != null && remaining.compareTo(AgentSession.COMPACTION_REPLAY_WAIT_CAP) < 0
                    ? remaining
                    : AgentSession.COMPACTION_REPLAY_WAIT_CAP;
            long deadlineNanos = System.nanoTime() + Math.max(0L, SessionCompactionSupport.safeToNanos(maxWait));
            while (!stored.state().isTerminal()) {
                if (cancellation.isCancelled()) {
                    throw JaException.cancelled(SessionAbortCoordinator.normalizeAbortReason(cancellation.reason()));
                }
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    throw JaException.runAdmissionOutcomeUnknown(
                            "Manual compaction run '" + stored.runId()
                                    + "' is still " + stored.state() + "; reconcile before retrying",
                            null);
                }
                long sleepMillis = Math.min(
                        AgentSession.COMPACTION_REPLAY_POLL_MILLIS,
                        Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
                try {
                    Thread.sleep(sleepMillis);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw JaException.cancelled(
                            "Interrupted while waiting for manual compaction outcome", interrupted);
                }
                stored = session.deps.runStore().findRun(stored.key())
                        .orElseThrow(() -> JaException.runAdmissionOutcomeUnknown(
                                "Manual compaction run '" + initialStored.runId()
                                        + "' disappeared while awaiting completion",
                                null));
            }
        }
        Map<String, Object> meta = SessionCompactionSupport.isManualCompactionMetadata(stored.terminalResultJson())
                ? stored.terminalResultJson()
                : null;
        boolean deadlineExceeded = meta != null && SessionCompactionSupport.optionalJsonBoolean(meta, "deadlineExceeded");
        String status = meta != null ? SessionCompactionSupport.optionalJsonString(meta, "status") : null;
        String reason = meta != null ? SessionCompactionSupport.optionalJsonString(meta, "reason") : null;
        Usage usage = stored.accounting().consumedUsage();
        if (deadlineExceeded || JaErrorCode.BUDGET_EXCEEDED.code().equals(stored.errorCode())) {
            String message = reason != null
                    ? reason
                    : (stored.errorMessage() != null
                            ? stored.errorMessage()
                            : "Manual compaction exceeded budget deadline");
            throw JaException.budgetExceeded(message);
        }
        Duration activeDuration = stored.accounting().activeDuration() == null
                ? Duration.ZERO
                : stored.accounting().activeDuration();
        if ("APPLIED".equals(status) || (status == null && stored.finalEntryId() != null)) {
            if (stored.finalEntryId() == null) {
                throw JaException.runAdmissionOutcomeUnknown(
                        "Manual compaction run '" + stored.runId()
                                + "' reports APPLIED without a compaction entry",
                        null);
            }
            SessionTree tree = session.deps.sessionStore().readTree(session.key);
            Optional<SessionEntry> entryOpt = tree.findEntry(stored.finalEntryId());
            if (entryOpt.isEmpty()) {
                throw JaException.runAdmissionOutcomeUnknown(
                        "Manual compaction entry '" + stored.finalEntryId() + "' is missing",
                        null);
            }
            SessionEntry entry = entryOpt.get();
            if (entry.type() != EntryType.COMPACTION) {
                throw new SessionConflictException(
                        session.key.sessionId(),
                        "Operation key '" + callerOperationKey
                                + "' is already bound to a non-compaction run");
            }
            CompactionPayload payload = CompactionPayload.fromJson(entry.payload());
            return CompactionOutcome.applied(payload, usage, activeDuration);
        }
        if ("SKIPPED".equals(status)) {
            return CompactionOutcome.skipped(reason, usage, activeDuration);
        }
        if ("CANCELLED".equals(status) || stored.state() == RunState.CANCELLED) {
            String message = reason != null
                    ? reason
                    : (stored.errorMessage() != null
                            ? stored.errorMessage()
                            : "Manual compaction cancelled");
            return CompactionOutcome.cancelled(message, usage, activeDuration);
        }
        if ("FAILED".equals(status) || stored.state() == RunState.FAILED) {
            String message = reason != null
                    ? reason
                    : (stored.errorMessage() != null
                            ? stored.errorMessage()
                            : "Manual compaction failed");
            return CompactionOutcome.failed(message, usage, activeDuration);
        }
        throw JaException.runAdmissionOutcomeUnknown(
                "Manual compaction run '" + stored.runId()
                        + "' terminated with unrecognized status '" + status
                        + "' (state=" + stored.state() + ")",
                null);
    }

    /** Returns {@code true} when {@code remaining} is non-null and already elapsed. */
    private static boolean isExpiredDuration(Duration remaining) {
        return remaining != null && (remaining.isZero() || remaining.isNegative());
    }

    /** Finalizes a deadline-exceeded compaction attempt and returns the budget exception to throw. */
    private JaException failDeadlineExceeded(
            CommitResult started,
            RunCheckpoint startCheckpoint,
            CompactionRequest request,
            long startNanos,
            RunAccounting accounting,
            ExecutionFence fence,
            Throwable cause) {
        Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
        JaException budgetError = cause == null
                ? JaException.budgetExceeded("Manual compaction exceeded budget deadline")
                : JaException.of(
                        JaErrorCode.BUDGET_EXCEEDED,
                        false,
                        null,
                        null,
                        "Manual compaction exceeded budget deadline",
                        cause);
        session.compactionSupport.finishManualCompactionSuppressingSecondary(
                started,
                startCheckpoint,
                request,
                null,
                CompactionOutcome.failed("Manual compaction exceeded budget deadline", Usage.ZERO, elapsed),
                accounting,
                true,
                fence,
                budgetError);
        return budgetError;
    }

    /** Normalizes strategy failures (JaException or RuntimeException) while honoring shutdown/lease loss. */
    private RuntimeException handleCompactionFailure(
            RuntimeException error,
            AtomicBoolean compactShutdown,
            SegmentLease lease,
            CommitResult started,
            RunCheckpoint startCheckpoint,
            CompactionRequest request,
            BudgetTracker budgetTracker,
            long startNanos,
            int modelCallsBefore,
            boolean deadlineFired,
            CancellationTokenSource compactionCancel) {
        if (isCompactShutdownTriggered(compactShutdown)) {
            return SessionCompactionSupport.compactionShutdownOutcomeUnknown(error);
        }
        ensureLeaseStillValid(lease, compactShutdown, error);
        Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
        RunAccounting accounting = SessionCompactionSupport.snapshotCompactionAccounting(
                budgetTracker, elapsed, modelCallsBefore, deadlineFired);
        if (deadlineFired) {
            return failDeadlineExceeded(
                    started, startCheckpoint, request, startNanos, accounting, lease.currentFence(), error);
        }
        boolean cancelled = error instanceof JaException ja
                ? ja.errorCode() == JaErrorCode.CANCELLED
                : compactionCancel.isCancelled();
        String message = SessionLifecycleCoordinator.extractMessage(error);
        CompactionOutcome failureOutcome = cancelled
                ? CompactionOutcome.cancelled(message, Usage.ZERO, elapsed)
                : CompactionOutcome.failed(message, Usage.ZERO, elapsed);
        session.compactionSupport.finishManualCompactionSuppressingSecondary(
                started, startCheckpoint, request, null, failureOutcome, accounting, false, lease.currentFence(), error);
        return error;
    }

    /** Throws {@code C0409} if the compaction lease was lost or expired (preferring shutdown error). */
    private void ensureLeaseStillValid(
            SegmentLease lease, AtomicBoolean compactShutdown, Throwable cause) {
        if (lease.isFenceLost() || lease.currentFence().isExpiredAt(session.deps.clock().instant())) {
            if (isCompactShutdownTriggered(compactShutdown)) {
                throw SessionCompactionSupport.compactionShutdownOutcomeUnknown(cause);
            }
            throw JaException.runAdmissionOutcomeUnknown(
                    "Manual compaction lease lost or expired before completion; reconcile before retrying",
                    cause);
        }
    }

    /** Returns {@code true} when runtime or session shutdown interrupted this compaction attempt. */
    boolean isCompactShutdownTriggered(AtomicBoolean compactShutdown) {
        if (compactShutdown.get()) {
            return true;
        }
        synchronized (state.stateLock) {
            return SessionCoordinationSupport.isClosingOrClosedLocked(session, state);
        }
    }

    /** Schedules an active total-deadline timer cancelling manual compaction summary streams. */
    ScheduledFuture<?> scheduleCompactionDeadline(
            Duration remaining, AtomicBoolean deadlineFired, CancellationTokenSource cancellation) {
        if (remaining == null || session.deps.compactionDeadlineScheduler() == null) {
            return null;
        }
        long delayNanos;
        try {
            delayNanos = remaining.toNanos();
        } catch (ArithmeticException overflow) {
            return null;
        }
        try {
            return session.deps.compactionDeadlineScheduler().schedule(
                    () -> {
                        deadlineFired.set(true);
                        cancellation.cancel("Manual compaction exceeded budget deadline");
                    },
                    Math.max(1L, delayNanos),
                    TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException ignored) {
            return null;
        }
    }
}
