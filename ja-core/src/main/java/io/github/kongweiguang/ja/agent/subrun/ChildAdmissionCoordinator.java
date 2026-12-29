/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.subrun;

import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.OperationKeys;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles idempotent replay lookup, deterministic child partition derivation, durable admission
 * reconciliation on ambiguous storage errors, and failed-start verification for
 * {@link DefaultSubRunExecutor}.
 *
 * @author kongweiguang
 */
final class ChildAdmissionCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(ChildAdmissionCoordinator.class);

    private final RunExecutionStore runStore;
    private final DefaultSubRunExecutor.SubRunRuntimeAdapter adapter;
    private final ChildWaitCoordinator waitCoordinator;
    private final Clock clock;

    ChildAdmissionCoordinator(
            RunExecutionStore runStore,
            DefaultSubRunExecutor.SubRunRuntimeAdapter adapter,
            ChildWaitCoordinator waitCoordinator,
            Clock clock) {
        this.runStore = runStore;
        this.adapter = adapter;
        this.waitCoordinator = waitCoordinator;
        this.clock = clock;
    }

    /** Uses a deterministic child partition only when the caller supplied an idempotency key. */
    static SessionKey childKey(RunKey parentRun, ChildRunRequest<?> request) {
        SessionKey parentKey = parentRun.sessionKey();
        if (request.operationKey() == null) {
            return new SessionKey(
                    parentKey.tenantId(), parentKey.userId(), "sub-" + UUID.randomUUID());
        }
        String operationKey = OperationKeys.requireValidOperationKey(request.operationKey());
        String material = parentKey.tenantId() + "\\n" + parentKey.userId() + "\\n"
                + parentKey.sessionId() + "\\n" + parentRun.runId() + "\\n" + operationKey;
        return new SessionKey(
                parentKey.tenantId(),
                parentKey.userId(),
                "sub-" + UUID.nameUUIDFromBytes(material.getBytes(StandardCharsets.UTF_8)));
    }

    /** Counts durable non-terminal children consuming admission slots under {@code parentRun}. */
    int countDurableActiveChildren(RunKey parentRun) {
        int count = 0;
        for (StoredRun child : runStore.findChildren(parentRun)) {
            if (ChildRunAdmission.isAdmissionActive(child.state())) {
                count++;
            }
        }
        return count;
    }

    /** Returns the original child for a compatible retry, or empty for a first-time operation. */
    <T> Optional<ChildRunHandle<T>> findIdempotentReplay(
            RunKey parentRun, ChildRunRequest<T> request) {
        if (request.operationKey() == null) {
            return Optional.empty();
        }
        Optional<ChildOperationBinding> binding = findChildOperation(parentRun, request);
        if (binding.isEmpty()) {
            return Optional.empty();
        }
        StoredOperation existingOp = binding.get().operation();
        StoredRun existingRun = binding.get().run();
        RunKey existingKey = existingRun.key();
        SessionKey childKey = existingKey.sessionKey();
        String operationKey = existingOp.operationKey();
        if (!parentRun.sessionId().equals(existingRun.parentSessionId())
                || !parentRun.runId().equals(existingRun.parentRunId())) {
            throw new SessionConflictException(
                    childKey.sessionId(),
                    "Child operation key '" + operationKey
                            + "' is bound to a different parent run");
        }
        String callerFingerprint = RunFingerprints.callerChild(parentRun, request);
        if (!matchesChildRequest(parentRun, request, callerFingerprint, existingOp, existingRun)) {
            throw new SessionConflictException(
                    childKey.sessionId(),
                    "Operation key '" + operationKey
                            + "' was already bound with a different request fingerprint");
        }

        CancellationTokenSource childCancellation = new CancellationTokenSource();
        CompletionStage<ChildRunResult<T>> stage;
        if (existingRun.state().isTerminal()) {
            ChildWaitCoordinator.closeCancellation(childCancellation);
            stage = CompletableFuture.completedFuture(
                    resolveTerminalChildResult(existingRun, request.output()));
        } else {
            try {
                stage = Objects.requireNonNull(
                        adapter.resumeChildSessionRun(existingKey, request.output(), childCancellation),
                        "resumeChildSessionRun returned null");
            } catch (RuntimeException error) {
                ChildWaitCoordinator.closeCancellation(childCancellation);
                throw error;
            }
            stage.whenComplete((ignoredResult, ignoredError) ->
                    ChildWaitCoordinator.closeCancellation(childCancellation));
        }
        Runnable abortAction = () -> {
            if (existingRun.state().isTerminal()) {
                return;
            }
            String reason = "Child run cancelled by idempotent retry handle";
            childCancellation.cancel(reason);
            try {
                // Durable cancellation is required even when a restarted runtime has no cached
                // child facade; a local-only adapter callback would otherwise silently do nothing.
                runStore.requestCancel(new CancelRequest(
                        existingKey,
                        "subrun-handle:" + existingKey.runId(),
                        "subrun:" + parentRun.runId(),
                        reason));
            } catch (RuntimeException error) {
                LOGGER.warn(
                        "Failed durable cancel request for replayed child run {}: {}",
                        existingKey.runId(),
                        SensitiveDataSanitizer.sanitizeDiagnostic(
                                ChildWaitCoordinator.safeMessage(error), 256));
            }
            adapter.cancelLocalRun(existingKey, reason);
        };
        return Optional.of(new ChildRunHandle<>(existingKey, stage, abortAction));
    }

    /**
     * Persists a child admission while reconciling ambiguous post-write storage failures against
     * durable operation and run records so callers never blindly retry with a fresh key.
     */
    ChildAdmissionOutcome admitChildRunDurably(
            ChildRunAdmission admission,
            RunKey parentRun,
            RunKey childRunKey,
            String operationKey,
            String requestFingerprint,
            ExecutionFence fence,
            ChildRunRequest<?> request) {
        try {
            Optional<CommitResult> admitted = runStore.admitChildRun(admission);
            if (admitted.isEmpty()) {
                return ChildAdmissionOutcome.CAPACITY_REJECTED;
            }
            if (admitted.get().idempotentReplay()) {
                return new ChildAdmissionOutcome.Replayed(admitted.get().run());
            }
            return ChildAdmissionOutcome.ADMITTED_NOW;
        } catch (RuntimeException error) {
            if (isDefinitivePreCommitAdmissionFailure(error)) {
                throw error;
            }
            return reconcileAmbiguousAdmission(
                    admission,
                    parentRun,
                    childRunKey,
                    operationKey,
                    requestFingerprint,
                    fence,
                    request,
                    error);
        }
    }

    /**
     * Decodes a confirmed terminal durable run record into a typed {@link ChildRunResult},
     * tolerating absent final messages or usage snapshots.
     */
    <T> ChildRunResult<T> resolveTerminalChildResult(StoredRun stored, OutputContract<T> output) {
        AgentResult<T> resolvedResult = adapter.resolveTerminalRun(stored, output);
        String summary = resolvedResult.finalMessage() != null
                ? resolvedResult.finalMessage().text()
                : (stored.state() == RunState.COMPLETED ? waitCoordinator.extractSummaryText(stored) : null);
        Usage usage = resolvedResult.usage() != null
                ? resolvedResult.usage()
                : stored.accounting().consumedUsage();
        return new ChildRunResult<>(
                stored.key(),
                stored.state(),
                summary,
                resolvedResult.value(),
                usage,
                resolvedResult.failure());
    }

    /**
     * Falls back to a durable {@code requestCancel} when a non-shutdown start failure had no cached
     * child session, and converts any missing or non-terminal durable child into {@code C0409}.
     */
    void verifyOrCancelFailedChildStart(
            RunKey parentRun, RunKey childRunKey, String childRunId, RuntimeException error) {
        try {
            Optional<StoredRun> durable = waitCoordinator.lookupRun(childRunKey);
            if (durable.isPresent() && !durable.get().state().isTerminal()) {
                try {
                    runStore.requestCancel(new CancelRequest(
                            childRunKey,
                            "subrun-start-failed:" + childRunId,
                            "subrun:" + parentRun.runId(),
                            "Failed to start child run"));
                } catch (RuntimeException cancelError) {
                    LOGGER.warn(
                            "Failed fallback durable cancel for child run {}: {}",
                            childRunKey.runId(),
                            SensitiveDataSanitizer.sanitizeDiagnostic(
                                    ChildWaitCoordinator.safeMessage(cancelError), 256));
                    error.addSuppressed(cancelError);
                }
                durable = waitCoordinator.lookupRun(childRunKey);
            }
            if (durable.isEmpty() || !durable.get().state().isTerminal()) {
                throw JaException.runAdmissionOutcomeUnknown(
                        "Child run '" + childRunKey.runId()
                                + "' failed to start and remains non-terminal or missing; reconcile before retrying",
                        error);
            }
        } catch (JaException ja) {
            if (ja.errorCode() == JaErrorCode.RUN_ADMISSION_OUTCOME_UNKNOWN) {
                throw ja;
            }
            JaException unknown = JaException.runAdmissionOutcomeUnknown(
                    "Child run '" + childRunKey.runId()
                            + "' failed to start and durable outcome could not be verified; reconcile before retrying",
                    error);
            unknown.addSuppressed(ja);
            throw unknown;
        } catch (RuntimeException lookupError) {
            JaException unknown = JaException.runAdmissionOutcomeUnknown(
                    "Child run '" + childRunKey.runId()
                            + "' failed to start and durable outcome could not be verified; reconcile before retrying",
                    error);
            unknown.addSuppressed(lookupError);
            throw unknown;
        }
    }

    /** Preserves {@code C0409} directly or wraps other unresolved failures as {@code C0409}. */
    static JaException toUnresolvedOutcomeException(RunKey childRunKey, Throwable root) {
        if (root instanceof JaException ja
                && ja.errorCode() == JaErrorCode.RUN_ADMISSION_OUTCOME_UNKNOWN) {
            return ja;
        }
        return JaException.runAdmissionOutcomeUnknown(
                "Child run '" + childRunKey.runId()
                        + "' finished with unresolved outcome: "
                        + SensitiveDataSanitizer.sanitizeDiagnostic(
                                ChildWaitCoordinator.safeMessage(root),
                                ChildWaitCoordinator.MAX_ERROR_LENGTH),
                root);
    }

    /** Finds both deterministic new bindings and legacy random-partition child bindings. */
    private Optional<ChildOperationBinding> findChildOperation(
            RunKey parentRun, ChildRunRequest<?> request) {
        String operationKey = OperationKeys.requireValidOperationKey(request.operationKey());
        SessionKey deterministicKey = childKey(parentRun, request);
        Optional<StoredOperation> direct = runStore.findOperation(deterministicKey, operationKey);
        if (direct.isPresent()) {
            return Optional.of(loadChildOperation(deterministicKey, direct.get()));
        }
        List<StoredRun> children = runStore.findChildren(parentRun);
        if (children != null) {
            for (StoredRun child : children) {
                Optional<StoredOperation> legacy = runStore.findOperation(
                        child.sessionKey(), operationKey);
                if (legacy.isPresent() && child.runId().equals(legacy.get().runId())) {
                    return Optional.of(new ChildOperationBinding(legacy.get(), child));
                }
            }
        }
        return Optional.empty();
    }

    /** Loads the run referenced by an operation, failing closed if the binding is dangling. */
    private ChildOperationBinding loadChildOperation(SessionKey childKey, StoredOperation operation) {
        RunKey runKey = RunKey.of(childKey, operation.runId());
        StoredRun run = runStore.findRun(runKey)
                .orElseThrow(() -> JaException.runAdmissionOutcomeUnknown(
                        "Child operation key '" + operation.operationKey()
                                + "' is bound to missing run '" + runKey.runId() + "'",
                        null));
        return new ChildOperationBinding(operation, run);
    }

    /**
     * Reconciles an ambiguous {@code admitChildRun} failure by verifying idempotency fingerprint
     * and parent ownership; recovers only this attempt's live {@code ACCEPTED} fence or a confirmed
     * terminal child, failing closed with {@code C0409} for every other state.
     */
    private ChildAdmissionOutcome reconcileAmbiguousAdmission(
            ChildRunAdmission admission,
            RunKey parentRun,
            RunKey childRunKey,
            String operationKey,
            String requestFingerprint,
            ExecutionFence fence,
            ChildRunRequest<?> request,
            RuntimeException error) {
        Optional<StoredOperation> existingOp;
        Optional<StoredRun> foundOpt;
        try {
            existingOp = runStore.findOperation(admission.snapshot().key(), operationKey);
            foundOpt = waitCoordinator.lookupRun(childRunKey);
            if (request.operationKey() != null) {
                Optional<ChildOperationBinding> binding = findChildOperation(parentRun, request);
                if (binding.isPresent()) {
                    existingOp = Optional.of(binding.get().operation());
                    foundOpt = Optional.of(binding.get().run());
                }
            }
        } catch (RuntimeException lookupError) {
            throw admissionOutcomeUnknown(childRunKey, operationKey, error, lookupError);
        }
        if (existingOp.isPresent() && !matchesChildRequest(
                parentRun, request, requestFingerprint, existingOp.get(), foundOpt.orElse(null))) {
            throw new SessionConflictException(
                    admission.snapshot().key().sessionId(),
                    "Operation key '" + operationKey
                            + "' was already bound with a different request fingerprint");
        }
        if (existingOp.isPresent() && !childRunKey.runId().equals(existingOp.get().runId())) {
            throw admissionOutcomeUnknown(childRunKey, operationKey, error, null);
        }
        if (foundOpt.isPresent()) {
            StoredRun found = foundOpt.get();
            if (!parentRun.sessionId().equals(found.parentSessionId())
                    || !parentRun.runId().equals(found.parentRunId())) {
                throw new SessionConflictException(
                        admission.snapshot().key().sessionId(),
                        "Child run '" + childRunKey.runId()
                                + "' is bound to a different parent run");
            }
            ExecutionFence storedFence = found.fence();
            boolean ownedByThisAttempt = found.runId().equals(childRunKey.runId())
                    && found.state() == RunState.ACCEPTED
                    && storedFence != null
                    && storedFence.matches(fence.ownerId(), fence.generation())
                    && !storedFence.isExpiredAt(clock.instant());
            if (ownedByThisAttempt) {
                LOGGER.debug(
                        "Recovered ambiguously acknowledged admission for child run {} owned by this attempt; proceeding to handoff",
                        found.runId());
                return ChildAdmissionOutcome.ADMITTED_NOW;
            }
            if (found.state().isTerminal()) {
                return new ChildAdmissionOutcome.AlreadyTerminal(found);
            }
        }
        throw admissionOutcomeUnknown(childRunKey, operationKey, error, null);
    }

    /** Checks caller-only identity first, then the legacy effective-snapshot fingerprint. */
    private static boolean matchesChildRequest(
            RunKey parentRun,
            ChildRunRequest<?> request,
            String requestFingerprint,
            StoredOperation existingOp,
            StoredRun existingRun) {
        if (requestFingerprint.equals(existingOp.requestFingerprint())) {
            return true;
        }
        return existingRun != null
                && existingOp.requestFingerprint().equals(
                        RunFingerprints.child(parentRun, existingRun.profile(), request));
    }

    /** Builds a {@code C0409} exception preserving both the write failure and any lookup failure. */
    private static JaException admissionOutcomeUnknown(
            RunKey childRunKey,
            String operationKey,
            RuntimeException cause,
            RuntimeException suppressed) {
        JaException unknown = JaException.runAdmissionOutcomeUnknown(
                "Child run '" + childRunKey.runId()
                        + "' admission transaction outcome is unknown (operationKey='"
                        + operationKey + "'); reconcile before retrying",
                cause);
        if (suppressed != null) {
            unknown.addSuppressed(suppressed);
        }
        return unknown;
    }

    /** Identifies deterministic pre-commit rejection errors that cannot represent an ambiguous commit. */
    private static boolean isDefinitivePreCommitAdmissionFailure(RuntimeException error) {
        if (error instanceof SessionConflictException
                || error instanceof SessionNotFoundException
                || error instanceof SessionBusyException) {
            return true;
        }
        if (error instanceof JaException ja) {
            return switch (ja.errorCode()) {
                case INVALID_ARGUMENT,
                        EXECUTION_REJECTED,
                        SUSPENSION_CONFLICT,
                        BUDGET_EXCEEDED,
                        CANCELLED -> true;
                default -> false;
            };
        }
        return false;
    }

    /** Durable operation and its referenced child run. */
    private record ChildOperationBinding(StoredOperation operation, StoredRun run) {
    }

    /** Outcome of durable child admission after reconciling ambiguous store failures. */
    sealed interface ChildAdmissionOutcome
            permits ChildAdmissionOutcome.AdmittedNow,
                    ChildAdmissionOutcome.CapacityRejected,
                    ChildAdmissionOutcome.AlreadyTerminal,
                    ChildAdmissionOutcome.Replayed {
        ChildAdmissionOutcome ADMITTED_NOW = new AdmittedNow();
        ChildAdmissionOutcome CAPACITY_REJECTED = new CapacityRejected();

        record AdmittedNow() implements ChildAdmissionOutcome {
        }

        record CapacityRejected() implements ChildAdmissionOutcome {
        }

        record AlreadyTerminal(StoredRun run) implements ChildAdmissionOutcome {
        }

        record Replayed(StoredRun run) implements ChildAdmissionOutcome {
        }
    }
}
