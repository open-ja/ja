/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.subrun;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.OperationKeys;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default sub-run coordinator enforcing monotonic permission narrowing, atomic durable admission,
 * linked cancellation propagation, and bounded waiting without depending on {@code AgentRuntime}.
 *
 * <p>Permission narrowing, context seeding, idempotent admission reconciliation, and active child
 * waiting are delegated to {@link ChildPermissionNarrower}, {@link ChildContextSeeder},
 * {@link ChildAdmissionCoordinator}, and {@link ChildWaitCoordinator}. Runtime-specific profile
 * resolution, child execution dispatch, live lookup, and cancellation are injected through
 * {@link SubRunRuntimeAdapter} to eliminate circular construction graphs.
 *
 * @author kongweiguang
 */
public final class DefaultSubRunExecutor implements SubRunExecutor {
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultSubRunExecutor.class);

    private final RunExecutionStore runStore;
    private final SubRunRuntimeAdapter adapter;
    private final Clock clock;
    private final String ownerId;
    private final Duration leaseDuration;
    private final ChildContextSeeder contextSeeder;
    private final ChildWaitCoordinator waitCoordinator;
    private final ChildAdmissionCoordinator admissionCoordinator;

    /**
     * Creates a sub-run executor backed by durable store ports and a narrow runtime adapter.
     *
     * @param runStore durable run execution, child-listing, and atomic child-admission store
     * @param sessionStore durable session read-view and attachment store
     * @param adapter narrow runtime port decoupling child dispatch from {@code AgentRuntime}
     * @param clock authoritative UTC clock for timestamps and lease expiration
     * @param ownerId runtime instance identifier placed in initial child execution fences
     * @param leaseDuration initial execution lease duration assigned to admitted children
     */
    public DefaultSubRunExecutor(
            RunExecutionStore runStore,
            SessionStore sessionStore,
            SubRunRuntimeAdapter adapter,
            Clock clock,
            String ownerId,
            Duration leaseDuration) {
        this.runStore = Objects.requireNonNull(runStore, "runStore");
        Objects.requireNonNull(sessionStore, "sessionStore");
        this.adapter = Objects.requireNonNull(adapter, "adapter");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (ownerId == null || ownerId.isBlank()) {
            throw JaException.invalidArgument("ownerId cannot be blank");
        }
        this.ownerId = ownerId;
        this.leaseDuration = Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw JaException.invalidArgument("leaseDuration must be positive");
        }
        this.contextSeeder = new ChildContextSeeder(sessionStore);
        this.waitCoordinator = new ChildWaitCoordinator(runStore, sessionStore, adapter);
        this.admissionCoordinator = new ChildAdmissionCoordinator(runStore, adapter, waitCoordinator, clock);
    }

    /**
     * Narrow adapter decoupling {@link DefaultSubRunExecutor} from {@code AgentRuntime}.
     *
     * @author kongweiguang
     */
    public interface SubRunRuntimeAdapter {
        /** Resolves a child profile in the parent's tenant/user/session scope. */
        default Optional<RunProfile> resolveProfile(SessionKey sessionKey, String profileId) {
            Objects.requireNonNull(sessionKey, "sessionKey");
            return resolveProfile(profileId);
        }

        /** Legacy id-only profile lookup retained for source compatibility. */
        default Optional<RunProfile> resolveProfile(String profileId) {
            return Optional.empty();
        }

        /** Returns the runtime-wide ceiling applied to the narrowed child snapshot. */
        default ProfileCeiling profileCeiling() {
            return ProfileCeiling.unrestricted();
        }

        /** Resolves a pinned parent definition when upgrading a legacy inherited snapshot to v3. */
        default Optional<RunProfile> resolveProfileForRecovery(
                SessionKey sessionKey,
                String profileId,
                String version,
                String expectedFingerprint) {
            Objects.requireNonNull(sessionKey, "sessionKey");
            return resolveProfile(sessionKey, profileId)
                    .filter(profile -> version.equals(profile.version())
                            && RunFingerprints.matches(profile, expectedFingerprint));
        }

        /** Starts execution of an already-admitted child run under its frozen effective profile. */
        <T> CompletionStage<ChildRunResult<T>> startChildSessionRun(
                ChildRunAdmission admission,
                UserMessage taskMessage,
                RunProfileSnapshot effectiveProfile,
                OutputContract<T> output,
                CancellationTokenSource childCancellation);

        /** Reattaches to an existing child after an idempotent retry, resuming it when necessary. */
        default <T> CompletionStage<ChildRunResult<T>> resumeChildSessionRun(
                RunKey childRun,
                OutputContract<T> output,
                CancellationTokenSource childCancellation) {
            throw JaException.runAdmissionOutcomeUnknown(
                    "Child run '" + childRun.runId()
                            + "' already exists and this runtime adapter cannot reattach to it",
                    null);
        }

        /** Reads the current durable or live snapshot of a run by full tenant-scoped key. */
        Optional<StoredRun> findRun(RunKey runKey);

        /** Reconstructs a typed terminal {@link AgentResult} from durable state. */
        <T> AgentResult<T> resolveTerminalRun(StoredRun stored, OutputContract<T> output);

        /** Returns the parent run's live cooperative cancellation token for long-lived async child runs. */
        default CancellationToken parentRunCancellation(RunKey parentRun) {
            return CancellationToken.none();
        }

        /** Computes the authoritative fingerprint for a registered {@link RunProfile}. */
        default String profileFingerprint(RunProfile profile) {
            return computeRegisteredProfileFingerprint(profile);
        }

        /** Notifies the runtime after a child run reaches a terminal state. */
        default void onChildRunEnded(
                RunKey parentRun, RunKey childRun, RunState terminalState, String errorCode) {
            // Optional hook implemented by AgentRuntime.
        }

        /**
         * Attaches an optional live-event relay forwarding child progress events to the parent's
         * transient live channel. Callers must close the returned handle when the child completes
         * or fails to start.
         */
        default AutoCloseable attachChildEventRelay(RunKey parentRun, RunKey childRun) {
            return () -> {
                // Optional live-event relay implemented by AgentRuntime.
            };
        }

        /** Requests cooperative cancellation of a run with a safe diagnostic reason. */
        void abortRun(RunKey runKey, String reason);

        /** Nudges only a locally resident run handle's cancellation token without durable write. */
        default void cancelLocalRun(RunKey runKey, String reason) {
            // Optional hook implemented by AgentRuntime.
        }

        /** Returns {@code true} when cancellation originates from graceful runtime shutdown. */
        default boolean isShutdownCancellation(RunKey parentRun) {
            return false;
        }

        /** Acquires the runtime's graceful-drain admission barrier before child admission begins. */
        default AutoCloseable beginChildAdmission() {
            return () -> {
                // Optional barrier implemented by AgentRuntime.
            };
        }

        /** Returns {@code true} while the runtime accepts new child runs (not draining or closing). */
        default boolean acceptsNewWork() {
            return true;
        }

        /** Returns {@code true} when forced runtime shutdown ({@code CLOSING}/{@code CLOSED}) has begun. */
        default boolean isRuntimeClosing() {
            return !acceptsNewWork();
        }

        /** Interrupts local child execution for graceful runtime shutdown. */
        default void interruptLocalForShutdown(RunKey runKey, String reason) {
            cancelLocalRun(runKey, reason);
        }
    }

    @Override
    public <T> ChildRunHandle<T> spawn(
            RunKey parentRun,
            RunProfileSnapshot parentProfile,
            int parentDepth,
            ChildRunRequest<T> request,
            CancellationToken parentCancellation) {
        Objects.requireNonNull(parentRun, "parentRun");
        Objects.requireNonNull(parentProfile, "parentProfile");
        if (parentDepth < 0) {
            throw JaException.invalidArgument("parentDepth cannot be negative");
        }
        Objects.requireNonNull(request, "request");
        if (!parentRun.sessionKey().equals(parentProfile.sessionKey())) {
            throw JaException.invalidArgument(
                    "parentProfile sessionKey must match parentRun sessionKey");
        }
        CancellationToken effectiveParentCancel =
                parentCancellation == null ? CancellationToken.none() : parentCancellation;
        if (effectiveParentCancel.isCancelled()) {
            throw JaException.cancelled(ChildWaitCoordinator.cancelMessage(effectiveParentCancel.reason()));
        }

        AutoCloseable admissionBarrier = Objects.requireNonNull(
                adapter.beginChildAdmission(), "beginChildAdmission returned null");
        try {
            if (!adapter.acceptsNewWork()) {
                throw JaException.executionRejected(
                        "Agent runtime is not accepting new child runs (draining or closing)");
            }
            return spawnWithAdmission(
                    parentRun, parentProfile, parentDepth, request, effectiveParentCancel);
        } finally {
            ChildWaitCoordinator.closeRegistration(admissionBarrier);
        }
    }

    @Override
    public ChildWaitResult waitForChildren(
            RunKey parentRun,
            List<RunKey> childRuns,
            boolean requireAll,
            Duration timeout,
            CancellationToken cancellation) {
        return waitCoordinator.waitForChildren(parentRun, childRuns, requireAll, timeout, cancellation);
    }

    @Override
    public CancelResult cancelChild(RunKey parent, CancelRequest request) {
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(request, "request");
        RunKey childRun = request.runKey();
        waitCoordinator.findOwnedChild(parent, childRun)
                .orElseThrow(() -> JaException.invalidArgument(
                        "Child run not found for parent run: " + childRun.runId()));
        String normalizedReason = SensitiveDataSanitizer.sanitizeDiagnostic(
                request.reason(), ChildWaitCoordinator.MAX_ERROR_LENGTH);
        CancelRequest sanitized = new CancelRequest(
                childRun, request.operationKey(), request.actor(), normalizedReason);
        CancelResult result = runStore.requestCancel(sanitized);
        waitCoordinator.cancelActiveIfOwned(parent, childRun, normalizedReason);
        adapter.cancelLocalRun(childRun, normalizedReason);
        return result;
    }

    @Override
    public Optional<ChildRunResult<?>> getChildResult(RunKey parentRun, RunKey childRun) {
        Objects.requireNonNull(parentRun, "parentRun");
        Objects.requireNonNull(childRun, "childRun");
        return waitCoordinator.findOwnedChild(parentRun, childRun)
                .map(waitCoordinator::toChildRunResult);
    }

    /**
     * Evaluates a durable {@code CHILD_WAIT} item against current owned child states, returning a
     * {@link ChildWaitResult} only once the wait condition is satisfied.
     */
    public Optional<ChildWaitResult> evaluateChildWait(RunKey parentRun, ChildWaitRequest request) {
        return waitCoordinator.evaluateChildWait(parentRun, request);
    }

    /**
     * Evaluates an expired durable {@code CHILD_WAIT} item and returns {@code timedOut = true}
     * carrying every owned child outcome observed so far so completed children are never dropped.
     */
    public ChildWaitResult evaluateChildWaitForTimeout(RunKey parentRun, ChildWaitRequest request) {
        return waitCoordinator.evaluateChildWaitForTimeout(parentRun, request);
    }

    /** Computes the deterministic SHA-256 fingerprint for a registered {@link RunProfile}. */
    static String computeRegisteredProfileFingerprint(RunProfile profile) {
        return ChildPermissionNarrower.computeRegisteredProfileFingerprint(profile);
    }

    /** Executes validated child admission and dispatch handoff while holding the drain barrier. */
    private <T> ChildRunHandle<T> spawnWithAdmission(
            RunKey parentRun,
            RunProfileSnapshot parentProfile,
            int parentDepth,
            ChildRunRequest<T> request,
            CancellationToken effectiveParentCancel) {
        Instant now = clock.instant();
        Optional<StoredRun> storedParent = waitCoordinator.lookupRun(parentRun);
        if (storedParent.isPresent()) {
            RunTransitionRules.verifyParentForChildAdmission(storedParent.get(), now);
        }

        SubRunPolicy policy = parentProfile.subRunPolicy();
        int childDepth = Math.addExact(parentDepth, 1);
        // Replay is checked before capacity admission: retrying an existing active child must not
        // be rejected merely because that child still consumes its own concurrency slot.
        Optional<ChildRunHandle<T>> replay = admissionCoordinator.findIdempotentReplay(parentRun, request);
        if (replay.isPresent()) {
            return replay.get();
        }
        int activeCount = admissionCoordinator.countDurableActiveChildren(parentRun);
        // Local check provides an early diagnostic; runStore.admitChildRun remains the atomic authority.
        policy.validateSpawn(childDepth, activeCount);

        SessionKey parentKey = parentRun.sessionKey();
        RunProfile childProfile = ChildPermissionNarrower.resolveTargetProfile(
                adapter, parentKey, request.profileId());
        SessionKey childKey = ChildAdmissionCoordinator.childKey(parentRun, request);
        RunProfileSnapshot effectiveProfile = ChildPermissionNarrower.buildEffectiveProfile(
                parentProfile, childProfile, policy, childKey, request.output(), adapter);

        InitialContextSeed seed = contextSeeder.buildContextSeed(
                parentRun, childDepth, request, policy.inheritAttachments(), now);
        UserMessage taskMessage = ChildContextSeeder.composeTaskMessage(request);
        String childRunId = UUID.randomUUID().toString();
        RunKey childRunKey = RunKey.of(childKey, childRunId);
        ExecutionFence fence = new ExecutionFence(ownerId, 0L, now.plus(leaseDuration));

        // Centralize effective output contract selection so (id == null) == (fingerprint == null).
        String outputContractId = request.output() != null ? request.output().id() : null;
        String outputContractFingerprint = request.output() != null
                ? request.output().fingerprint()
                : null;
        OutputProgress outputProgress = outputContractId == null
                ? OutputProgress.none()
                : new OutputProgress(
                        outputContractId,
                        outputContractFingerprint,
                        0,
                        null,
                        request.output().maxCorrectionAttempts());

        StoredRun initialRun = new StoredRun(
                childRunKey,
                RunState.ACCEPTED,
                ExecutionPhase.PREPARE_TURN,
                0L,
                fence,
                null,
                null,
                effectiveProfile,
                RunAccounting.ZERO,
                outputContractId,
                outputContractFingerprint,
                parentKey.sessionId(),
                parentRun.runId(),
                childDepth,
                null,
                null,
                null,
                now,
                now,
                null);
        Map<String, String> childMetadata = Map.of(
                "parentSessionId", parentKey.sessionId(),
                "parentRunId", parentRun.runId(),
                "profileId", effectiveProfile.profileId());
        // Caller identity is stable across profile hot-updates; legacy replay verifies the old
        // effective-snapshot fingerprint separately during reconciliation.
        String requestFingerprint = RunFingerprints.callerChild(parentRun, request);
        List<JournalEventDraft> events = List.of(new JournalEventDraft(
                "subrun.admitted",
                null,
                JsonObject.builder()
                        .put("parentSessionId", parentKey.sessionId())
                        .put("parentRunId", parentRun.runId())
                        .put("childSessionId", childKey.sessionId())
                        .put("childRunId", childRunId)
                        .put("profileId", effectiveProfile.profileId())
                        .put("depth", (long) childDepth)
                        .build()));

        String operationKey = request.operationKey() == null
                ? "ja-subrun:" + childRunId
                : OperationKeys.requireValidOperationKey(request.operationKey());
        ChildRunAdmission admission = ChildRunAdmission.prepare(
                parentRun,
                policy.maxConcurrentChildren(),
                childKey,
                ChildContextSeeder.childTitle(request.task()),
                childMetadata,
                seed,
                List.of(),
                List.of(taskMessage),
                initialRun,
                tipEntryId -> new RunCheckpoint(
                        childRunKey,
                        0L,
                        ExecutionPhase.PREPARE_TURN,
                        0,
                        tipEntryId,
                        null,
                        null,
                        effectiveProfile,
                        TurnSnapshot.initial(0),
                        RunAccounting.ZERO,
                        outputProgress,
                        PendingQueues.empty(),
                        List.of()),
                operationKey,
                requestFingerprint,
                fence,
                events,
                now,
                ChildRunAdmission::decodeBase64);

        ChildAdmissionCoordinator.ChildAdmissionOutcome admissionOutcome =
                admissionCoordinator.admitChildRunDurably(
                        admission, parentRun, childRunKey, operationKey, requestFingerprint, fence, request);
        if (admissionOutcome instanceof ChildAdmissionCoordinator.ChildAdmissionOutcome.CapacityRejected) {
            throw JaException.invalidArgument(
                    "Active child runs reached maxConcurrentChildren " + policy.maxConcurrentChildren());
        }
        if (admissionOutcome instanceof ChildAdmissionCoordinator.ChildAdmissionOutcome.AlreadyTerminal terminal) {
            ChildRunResult<T> resolved =
                    admissionCoordinator.resolveTerminalChildResult(terminal.run(), request.output());
            waitCoordinator.safeNotifyChildEnded(parentRun, resolved);
            return new ChildRunHandle<>(
                    terminal.run().key(),
                    CompletableFuture.completedFuture(resolved),
                    () -> {
                        // Child run is already terminal; cooperative abort is a no-op.
                    });
        }
        if (admissionOutcome instanceof ChildAdmissionCoordinator.ChildAdmissionOutcome.Replayed) {
            return admissionCoordinator.findIdempotentReplay(parentRun, request)
                    .orElseThrow(() -> JaException.runAdmissionOutcomeUnknown(
                            "Child admission replayed but its durable operation could not be reloaded",
                            null));
        }

        CancellationToken liveParentCancel = Optional.ofNullable(
                        adapter.parentRunCancellation(parentRun))
                .orElse(CancellationToken.none());
        CancellationTokenSource childCancellation = new CancellationTokenSource();
        AtomicBoolean cancelForwarded = new AtomicBoolean();
        AutoCloseable explicitCancelReg = null;
        AutoCloseable liveCancelReg = null;
        try {
            if (effectiveParentCancel != CancellationToken.none()) {
                explicitCancelReg = effectiveParentCancel.onCancel(() -> {
                    if (cancelForwarded.compareAndSet(false, true)) {
                        String reason = ChildWaitCoordinator.cancelMessage(effectiveParentCancel.reason());
                        waitCoordinator.forwardParentCancellation(parentRun, childRunKey, childCancellation, reason);
                    }
                });
            }
            if (liveParentCancel != CancellationToken.none() && liveParentCancel != effectiveParentCancel) {
                liveCancelReg = liveParentCancel.onCancel(() -> {
                    if (cancelForwarded.compareAndSet(false, true)) {
                        String reason = ChildWaitCoordinator.cancelMessage(liveParentCancel.reason());
                        waitCoordinator.forwardParentCancellation(parentRun, childRunKey, childCancellation, reason);
                    }
                });
            }
        } catch (RuntimeException error) {
            ChildWaitCoordinator.closeRegistration(liveCancelReg);
            ChildWaitCoordinator.closeRegistration(explicitCancelReg);
            ChildWaitCoordinator.closeCancellation(childCancellation);
            throw error;
        }
        CancellationToken triggered = effectiveParentCancel.isCancelled()
                ? effectiveParentCancel
                : (liveParentCancel.isCancelled() ? liveParentCancel : null);
        if (triggered != null) {
            ChildWaitCoordinator.closeRegistration(liveCancelReg);
            ChildWaitCoordinator.closeRegistration(explicitCancelReg);
            ChildWaitCoordinator.closeCancellation(childCancellation);
            String reason = ChildWaitCoordinator.cancelMessage(triggered.reason());
            if (adapter.isShutdownCancellation(parentRun) || adapter.isRuntimeClosing()) {
                if (cancelForwarded.compareAndSet(false, true)) {
                    adapter.interruptLocalForShutdown(childRunKey, reason);
                }
                throw JaException.runAdmissionOutcomeUnknown(
                        "Child run '" + childRunKey.runId()
                                + "' was durably admitted before forced shutdown; reconcile or recover before retrying",
                        null);
            }
            CancelResult cancelResult = null;
            if (cancelForwarded.compareAndSet(false, true)) {
                cancelResult = waitCoordinator.safeRequestCancel(
                        parentRun, childRunKey, "subrun-parent-cancel:" + childRunKey.runId(), reason);
                waitCoordinator.safeAbortRun(childRunKey, reason);
                adapter.cancelLocalRun(childRunKey, reason);
            }
            if (waitCoordinator.isConfirmedTerminalCancelled(childRunKey, cancelResult)) {
                throw JaException.cancelled(reason);
            }
            throw JaException.runAdmissionOutcomeUnknown(
                    "Child run '" + childRunKey.runId()
                            + "' was admitted and cancellation is pending or unconfirmed; reconcile before retrying",
                    null);
        }
        if (adapter.isRuntimeClosing() || adapter.isShutdownCancellation(parentRun)) {
            ChildWaitCoordinator.closeRegistration(liveCancelReg);
            ChildWaitCoordinator.closeRegistration(explicitCancelReg);
            ChildWaitCoordinator.closeCancellation(childCancellation);
            adapter.interruptLocalForShutdown(childRunKey, "Runtime shutting down before child dispatch");
            throw JaException.runAdmissionOutcomeUnknown(
                    "Child run '" + childRunKey.runId()
                            + "' was durably admitted before forced shutdown; reconcile or recover before retrying",
                    null);
        }

        ChildWaitCoordinator.ActiveChild active = waitCoordinator.register(
                childRunKey, parentRun, childCancellation, explicitCancelReg, liveCancelReg);
        AutoCloseable relayHandle = policy.forwardChildLiveEvents()
                ? adapter.attachChildEventRelay(parentRun, childRunKey)
                : null;

        CompletionStage<ChildRunResult<T>> rawStage;
        try {
            rawStage = Objects.requireNonNull(
                    adapter.startChildSessionRun(
                            admission, taskMessage, effectiveProfile, request.output(), childCancellation),
                    "startChildSessionRun returned null");
        } catch (RuntimeException error) {
            ChildWaitCoordinator.closeRegistration(relayHandle);
            waitCoordinator.cleanupChild(childRunKey, active);
            if (error instanceof JaException ja
                    && ja.errorCode() == JaErrorCode.RUN_ADMISSION_OUTCOME_UNKNOWN) {
                adapter.interruptLocalForShutdown(childRunKey, "Child session shut down before child dispatch");
                throw ja;
            }
            if (adapter.isShutdownCancellation(parentRun) || adapter.isRuntimeClosing()) {
                adapter.interruptLocalForShutdown(childRunKey, "Runtime shutting down before child dispatch");
                throw JaException.runAdmissionOutcomeUnknown(
                        "Child run '" + childRunKey.runId()
                                + "' was durably admitted before forced shutdown; reconcile or recover before retrying",
                        error);
            }
            waitCoordinator.safeAbortRun(childRunKey, "Failed to start child run");
            admissionCoordinator.verifyOrCancelFailedChildStart(parentRun, childRunKey, childRunId, error);
            throw error;
        }

        CompletableFuture<ChildRunResult<T>> managedStage = new CompletableFuture<>();
        rawStage.whenComplete((result, error) -> {
            try {
                if (error != null) {
                    handleChildStageFailure(
                            parentRun, childRunKey, active, request.output(), error, managedStage);
                    return;
                }
                if (result == null
                        || result.terminalState() == null
                        || !result.terminalState().isTerminal()) {
                    waitCoordinator.cleanupChild(childRunKey, active);
                    managedStage.completeExceptionally(JaException.runAdmissionOutcomeUnknown(
                            "Child run '" + childRunKey.runId()
                                    + "' ended without a confirmed terminal state",
                            null));
                    return;
                }
                waitCoordinator.cleanupChild(childRunKey, active);
                waitCoordinator.safeNotifyChildEnded(parentRun, result);
                managedStage.complete(result);
            } catch (Throwable unexpected) {
                waitCoordinator.cleanupChild(childRunKey, active);
                managedStage.completeExceptionally(unexpected);
            } finally {
                ChildWaitCoordinator.closeRegistration(relayHandle);
            }
        });

        Runnable abortAction = () -> {
            String reason = "Child run cancelled by parent run";
            childCancellation.cancel(reason);
            try {
                runStore.requestCancel(new CancelRequest(
                        childRunKey,
                        "subrun-handle:" + childRunId,
                        "subrun:" + parentRun.runId(),
                        reason));
            } catch (RuntimeException error) {
                LOGGER.warn(
                        "Failed durable cancel request for child run {}: {}",
                        childRunKey.runId(),
                        SensitiveDataSanitizer.sanitizeDiagnostic(
                                ChildWaitCoordinator.safeMessage(error), 256));
            }
            adapter.cancelLocalRun(childRunKey, reason);
        };
        return new ChildRunHandle<>(childRunKey, managedStage, abortAction);
    }

    /** Authoritatively resolves a failed child completion stage against durable state. */
    private <T> void handleChildStageFailure(
            RunKey parentRun,
            RunKey childRunKey,
            ChildWaitCoordinator.ActiveChild active,
            OutputContract<T> output,
            Throwable error,
            CompletableFuture<ChildRunResult<T>> managedStage) {
        Throwable root = ChildWaitCoordinator.unwrap(error);
        Optional<StoredRun> storedOpt;
        try {
            storedOpt = waitCoordinator.lookupRun(childRunKey);
        } catch (RuntimeException lookupError) {
            LOGGER.debug(
                    "Unable to verify durable terminal state for child run {}: {}",
                    childRunKey.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            ChildWaitCoordinator.safeMessage(lookupError), 256));
            waitCoordinator.cleanupChild(childRunKey, active);
            JaException unknown = ChildAdmissionCoordinator.toUnresolvedOutcomeException(childRunKey, root);
            unknown.addSuppressed(lookupError);
            managedStage.completeExceptionally(unknown);
            return;
        }
        if (storedOpt.isEmpty()) {
            waitCoordinator.cleanupChild(childRunKey, active);
            managedStage.completeExceptionally(JaException.runAdmissionOutcomeUnknown(
                    "Child run '" + childRunKey.runId()
                            + "' durable record is missing after failure; reconcile before retrying",
                    root));
            return;
        }
        StoredRun stored = storedOpt.get();
        if (!stored.state().isTerminal()) {
            waitCoordinator.cleanupChild(childRunKey, active);
            managedStage.completeExceptionally(
                    ChildAdmissionCoordinator.toUnresolvedOutcomeException(childRunKey, root));
            return;
        }
        ChildRunResult<T> resolved = admissionCoordinator.resolveTerminalChildResult(stored, output);
        waitCoordinator.cleanupChild(childRunKey, active);
        waitCoordinator.safeNotifyChildEnded(parentRun, resolved);
        managedStage.complete(resolved);
    }
}
