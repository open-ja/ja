/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.subrun;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.suspension.ChildOutcomeSummary;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates active child tracking, wakeup listeners, bounded {@code CHILD_WAIT} evaluation,
 * ownership checks, linked cancellation forwarding, and terminal outcome projection.
 *
 * @author kongweiguang
 */
final class ChildWaitCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(ChildWaitCoordinator.class);
    static final int MAX_ERROR_LENGTH = 1_024;
    private static final Duration DEFAULT_WAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final long POLL_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(50L);

    private final RunExecutionStore runStore;
    private final SessionStore sessionStore;
    private final DefaultSubRunExecutor.SubRunRuntimeAdapter adapter;
    private final ConcurrentHashMap<RunKey, ActiveChild> activeChildren = new ConcurrentHashMap<>();

    ChildWaitCoordinator(
            RunExecutionStore runStore,
            SessionStore sessionStore,
            DefaultSubRunExecutor.SubRunRuntimeAdapter adapter) {
        this.runStore = runStore;
        this.sessionStore = sessionStore;
        this.adapter = adapter;
    }

    /** Registers a live child tracking entry owning linked cancellation registrations. */
    ActiveChild register(
            RunKey childRunKey,
            RunKey parentRun,
            CancellationTokenSource childCancellation,
            AutoCloseable explicitCancelReg,
            AutoCloseable liveCancelReg) {
        ActiveChild active = new ActiveChild(
                parentRun, childCancellation, explicitCancelReg, liveCancelReg);
        activeChildren.put(childRunKey, active);
        return active;
    }

    /** Cancels a live child handle's cancellation token if it belongs to {@code parent}. */
    void cancelActiveIfOwned(RunKey parent, RunKey childRun, String reason) {
        ActiveChild active = activeChildren.get(childRun);
        if (active != null && active.parentRun.equals(parent)) {
            active.childCancellation.cancel(reason);
        }
    }

    /** Removes active tracking and releases cancellation registrations exactly once. */
    void cleanupChild(RunKey childRunKey, ActiveChild active) {
        if (!active.cleaned.compareAndSet(false, true)) {
            return;
        }
        activeChildren.remove(childRunKey, active);
        closeRegistration(active.liveCancelRegistration);
        closeRegistration(active.explicitCancelRegistration);
        closeCancellation(active.childCancellation);
        active.notifyDone();
    }

    /** Waits for owned child runs up to {@code timeout} or cancellation. */
    ChildWaitResult waitForChildren(
            RunKey parentRun,
            List<RunKey> childRuns,
            boolean requireAll,
            Duration timeout,
            CancellationToken cancellation) {
        Objects.requireNonNull(parentRun, "parentRun");
        Objects.requireNonNull(childRuns, "childRuns");
        if (childRuns.isEmpty()) {
            throw JaException.invalidArgument("childRuns cannot be empty");
        }
        Duration effectiveTimeout = timeout == null ? DEFAULT_WAIT_TIMEOUT : timeout;
        if (effectiveTimeout.isNegative()) {
            throw JaException.invalidArgument("timeout cannot be negative");
        }
        CancellationToken effectiveCancel =
                cancellation == null ? CancellationToken.none() : cancellation;

        List<RunKey> uniqueChildren = deduplicateAndValidateOwnership(parentRun, childRuns);
        long timeoutNanos = safeToNanos(effectiveTimeout);
        long deadlineNanos = System.nanoTime() + timeoutNanos;

        while (true) {
            effectiveCancel.throwIfCancelled();
            List<ChildOutcomeSummary> outcomes = new ArrayList<>(uniqueChildren.size());
            int terminalCount = 0;
            for (RunKey childKey : uniqueChildren) {
                StoredRun stored = findOwnedChild(parentRun, childKey)
                        .orElseThrow(() -> JaException.invalidArgument(
                                "Child run not found for parent run: " + childKey.runId()));
                if (stored.state().isTerminal()) {
                    terminalCount++;
                }
                outcomes.add(toOutcomeSummary(stored));
            }
            boolean satisfied = requireAll
                    ? terminalCount == uniqueChildren.size()
                    : terminalCount > 0;
            if (satisfied) {
                return new ChildWaitResult(outcomes, false);
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                return new ChildWaitResult(outcomes, true);
            }
            awaitNextChange(uniqueChildren, Math.min(remainingNanos, POLL_INTERVAL_NANOS), effectiveCancel);
        }
    }

    /**
     * Evaluates a durable {@code CHILD_WAIT} item against current owned child states, returning a
     * {@link ChildWaitResult} only once the wait condition is satisfied.
     */
    Optional<ChildWaitResult> evaluateChildWait(RunKey parentRun, ChildWaitRequest request) {
        Objects.requireNonNull(parentRun, "parentRun");
        Objects.requireNonNull(request, "request");
        List<RunKey> uniqueChildren = deduplicateAndValidateOwnership(parentRun, request.childRuns());
        List<ChildOutcomeSummary> outcomes = new ArrayList<>(uniqueChildren.size());
        int terminalCount = 0;
        for (RunKey childKey : uniqueChildren) {
            Optional<StoredRun> found = findOwnedChild(parentRun, childKey);
            if (found.isEmpty()) {
                return Optional.empty();
            }
            StoredRun stored = found.get();
            if (stored.state().isTerminal()) {
                terminalCount++;
            }
            outcomes.add(toOutcomeSummary(stored));
        }
        boolean satisfied = request.requireAll()
                ? terminalCount == uniqueChildren.size()
                : terminalCount > 0;
        return satisfied ? Optional.of(new ChildWaitResult(outcomes, false)) : Optional.empty();
    }

    /**
     * Evaluates an expired durable {@code CHILD_WAIT} item and returns {@code timedOut = true}
     * carrying every owned child outcome observed so far so completed children are never dropped.
     */
    ChildWaitResult evaluateChildWaitForTimeout(RunKey parentRun, ChildWaitRequest request) {
        Objects.requireNonNull(parentRun, "parentRun");
        Objects.requireNonNull(request, "request");
        List<RunKey> uniqueChildren = deduplicateAndValidateOwnership(parentRun, request.childRuns());
        List<ChildOutcomeSummary> outcomes = new ArrayList<>(uniqueChildren.size());
        for (RunKey childKey : uniqueChildren) {
            findOwnedChild(parentRun, childKey)
                    .map(this::toOutcomeSummary)
                    .ifPresent(outcomes::add);
        }
        return new ChildWaitResult(outcomes, true);
    }

    /** Looks up a child run and verifies exact parent session and run ownership. */
    Optional<StoredRun> findOwnedChild(RunKey parentRun, RunKey childRun) {
        SessionKey parentKey = parentRun.sessionKey();
        SessionKey childKey = childRun.sessionKey();
        if (!parentKey.tenantId().equals(childKey.tenantId())
                || !parentKey.userId().equals(childKey.userId())) {
            return Optional.empty();
        }
        Optional<StoredRun> found = lookupRun(childRun);
        if (found.isEmpty()) {
            return Optional.empty();
        }
        StoredRun stored = found.get();
        if (!parentKey.sessionId().equals(stored.parentSessionId())
                || !parentRun.runId().equals(stored.parentRunId())) {
            return Optional.empty();
        }
        return found;
    }

    /** Queries the runtime adapter first so live in-memory transitions are visible before store fallback. */
    Optional<StoredRun> lookupRun(RunKey runKey) {
        return adapter.findRun(runKey).or(() -> runStore.findRun(runKey));
    }

    /** Maps a durable run record into a bounded public {@link ChildRunResult}. */
    ChildRunResult<?> toChildRunResult(StoredRun stored) {
        String summary = stored.state() == RunState.COMPLETED ? extractSummaryText(stored) : null;
        JaException failure = buildFailure(stored);
        return new ChildRunResult<>(
                stored.key(),
                stored.state(),
                summary,
                stored.terminalResultJson(),
                stored.accounting().consumedUsage(),
                failure);
    }

    /** Extracts only visible assistant text for the child's final entry without loading attachments. */
    String extractSummaryText(StoredRun stored) {
        String finalEntryId = stored.finalEntryId();
        if (finalEntryId == null) {
            return null;
        }
        try {
            SessionReadView view = sessionStore.readActive(stored.sessionKey());
            List<SessionEntry> entries = view.activeEntries();
            for (int index = entries.size() - 1; index >= 0; index--) {
                SessionEntry entry = entries.get(index);
                if (!finalEntryId.equals(entry.id()) || entry.type() != EntryType.MESSAGE) {
                    continue;
                }
                Message message = MessageCodec.fromJson(
                        ChildContextSeeder.omitAttachments(entry.payload()), null);
                if (message instanceof AssistantMessage assistant) {
                    return assistant.text();
                }
                return null;
            }
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Failed to decode summary text for child run {}: {}",
                    stored.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(error), 256));
        }
        return null;
    }

    /** Publishes child terminal completion to the runtime hook without masking the child result. */
    void safeNotifyChildEnded(RunKey parentRun, ChildRunResult<?> outcome) {
        if (outcome == null || !outcome.terminalState().isTerminal()) {
            return;
        }
        String rawCode = outcome.failure() == null ? null : outcome.failure().code();
        String errorCode = rawCode == null || rawCode.isBlank() ? null : rawCode;
        try {
            adapter.onChildRunEnded(parentRun, outcome.childRunKey(), outcome.terminalState(), errorCode);
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Child-run completion callback failed for child {}: {}",
                    outcome.childRunKey().runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(error), 256));
        }
    }

    /**
     * Separates graceful shutdown interruption from genuine durable business cancellation so
     * runtime shutdown leaves recoverable {@code ACCEPTED}/{@code RUNNING}/{@code SUSPENDED} child
     * records intact instead of persisting spurious {@code CANCELLED} states.
     */
    void forwardParentCancellation(
            RunKey parentRun,
            RunKey childRunKey,
            CancellationTokenSource childCancellation,
            String reason) {
        if (adapter.isShutdownCancellation(parentRun)) {
            adapter.interruptLocalForShutdown(childRunKey, reason);
            childCancellation.cancel(reason);
            return;
        }
        childCancellation.cancel(reason);
        safeRequestCancel(
                parentRun,
                childRunKey,
                "subrun-parent-cancel:" + childRunKey.runId(),
                reason);
        safeAbortRun(childRunKey, reason);
        adapter.cancelLocalRun(childRunKey, reason);
    }

    /**
     * Persists a durable cancellation request independent of whether the child session is locally
     * cached, logging and returning {@code null} if the store write fails.
     */
    CancelResult safeRequestCancel(
            RunKey parentRun, RunKey childRunKey, String operationKey, String reason) {
        try {
            return runStore.requestCancel(new CancelRequest(
                    childRunKey, operationKey, "subrun:" + parentRun.runId(), reason));
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Failed durable cancel request for child run {}: {}",
                    childRunKey.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(error), 256));
            return null;
        }
    }

    /** Returns {@code true} only when durable state confirms the child reached {@code CANCELLED}. */
    boolean isConfirmedTerminalCancelled(RunKey childRunKey, CancelResult cancelResult) {
        if (cancelResult != null && cancelResult.terminal()) {
            return cancelResult.state() == RunState.CANCELLED;
        }
        try {
            return lookupRun(childRunKey)
                    .map(stored -> stored.state() == RunState.CANCELLED)
                    .orElse(false);
        } catch (RuntimeException lookupError) {
            LOGGER.debug(
                    "Unable to confirm terminal cancellation for child run {}: {}",
                    childRunKey.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(lookupError), 256));
            return false;
        }
    }

    /** Requests durable cancellation without masking the caller's original failure path. */
    void safeAbortRun(RunKey childRunKey, String reason) {
        try {
            adapter.abortRun(childRunKey, reason);
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Failed to abort child run {}: {}",
                    childRunKey.runId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(error), 256));
        }
    }

    /** Deduplicates child keys and ensures each shares the parent tenant and user partitions. */
    private static List<RunKey> deduplicateAndValidateOwnership(RunKey parentRun, List<RunKey> childRuns) {
        LinkedHashSet<RunKey> unique = new LinkedHashSet<>();
        SessionKey parentKey = parentRun.sessionKey();
        for (RunKey childKey : childRuns) {
            Objects.requireNonNull(childKey, "childRuns element");
            if (!parentKey.tenantId().equals(childKey.tenantId())
                    || !parentKey.userId().equals(childKey.userId())) {
                throw JaException.invalidArgument(
                        "Child run does not belong to parent tenant/user partition: " + childKey.runId());
            }
            unique.add(childKey);
        }
        return List.copyOf(unique);
    }

    /** Blocks briefly until a tracked child changes, cancellation fires, or the poll slice elapses. */
    private void awaitNextChange(List<RunKey> childRuns, long waitNanos, CancellationToken cancellation) {
        CompletableFuture<Void> signal = new CompletableFuture<>();
        List<AutoCloseable> registrations = new ArrayList<>();
        registrations.add(cancellation.onCancel(() -> signal.complete(null)));
        for (RunKey childKey : childRuns) {
            ActiveChild active = activeChildren.get(childKey);
            if (active != null) {
                registrations.add(active.onDone(() -> signal.complete(null)));
            }
        }
        try {
            signal.get(waitNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException ignored) {
            // Expected poll boundary so durable-only children are re-checked cleanly.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw JaException.cancelled("Interrupted while waiting for child runs", interrupted);
        } catch (ExecutionException error) {
            throw JaException.internalError("Failed while waiting for child runs", error.getCause());
        } finally {
            for (AutoCloseable registration : registrations) {
                closeRegistration(registration);
            }
        }
    }

    /** Maps a durable run record into the public outcome summary stored inside {@link ChildWaitResult}. */
    private ChildOutcomeSummary toOutcomeSummary(StoredRun stored) {
        String summary = stored.state() == RunState.COMPLETED ? extractSummaryText(stored) : null;
        String errorMessage = stored.errorMessage() == null
                ? null
                : SensitiveDataSanitizer.sanitizeDiagnostic(stored.errorMessage(), MAX_ERROR_LENGTH);
        return new ChildOutcomeSummary(
                stored.key(),
                stored.state(),
                summary,
                stored.terminalResultJson(),
                errorMessage);
    }

    /** Reconstructs a safe typed failure descriptor from persisted terminal error metadata. */
    private static JaException buildFailure(StoredRun stored) {
        if (stored.state() == RunState.COMPLETED || !stored.state().isTerminal()) {
            return null;
        }
        String message = stored.errorMessage() == null || stored.errorMessage().isBlank()
                ? (stored.state() == RunState.CANCELLED ? "Child run cancelled" : "Child run failed")
                : SensitiveDataSanitizer.sanitizeDiagnostic(stored.errorMessage(), MAX_ERROR_LENGTH);
        if (stored.state() == RunState.CANCELLED) {
            return JaException.cancelled(message);
        }
        String code = stored.errorCode();
        if (code != null) {
            for (JaErrorCode value : JaErrorCode.values()) {
                if (value.name().equals(code) || value.code().equals(code)) {
                    return JaException.of(value, false, null, null, message, null);
                }
            }
        }
        return JaException.internalError(message, null);
    }

    /** Converts a duration to nanoseconds without overflowing {@code long}. */
    private static long safeToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /** Returns a non-blank cancellation message. */
    static String cancelMessage(String reason) {
        return reason == null || reason.isBlank() ? "Parent run cancelled" : reason;
    }

    /** Unwraps completion wrappers to inspect the underlying failure cause. */
    static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    /** Returns a concise fallback diagnostic message. */
    static String safeMessage(Throwable error) {
        if (error == null) {
            return "Unknown failure";
        }
        Throwable root = unwrap(error);
        String message = root.getMessage();
        return message == null || message.isBlank() ? root.getClass().getSimpleName() : message;
    }

    /** Closes a cancellation source while keeping cleanup failures non-fatal. */
    static void closeCancellation(CancellationTokenSource cancellation) {
        try {
            cancellation.close();
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Failed to close child cancellation source: {}",
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(error), 256));
        }
    }

    /** Closes a registration handle while keeping cleanup failures non-fatal. */
    static void closeRegistration(AutoCloseable registration) {
        if (registration == null) {
            return;
        }
        try {
            registration.close();
        } catch (Exception error) {
            LOGGER.debug(
                    "Failed to close cancellation registration: {}",
                    SensitiveDataSanitizer.sanitizeDiagnostic(safeMessage(error), 256));
        }
    }

    /** Active in-memory child tracking record owning linked cancellation and waiter notifications. */
    static final class ActiveChild {
        private final RunKey parentRun;
        private final CancellationTokenSource childCancellation;
        private final AutoCloseable explicitCancelRegistration;
        private final AutoCloseable liveCancelRegistration;
        private final AtomicBoolean cleaned = new AtomicBoolean();
        private final Set<Runnable> doneListeners = ConcurrentHashMap.newKeySet();

        private ActiveChild(
                RunKey parentRun,
                CancellationTokenSource childCancellation,
                AutoCloseable explicitCancelRegistration,
                AutoCloseable liveCancelRegistration) {
            this.parentRun = parentRun;
            this.childCancellation = childCancellation;
            this.explicitCancelRegistration = explicitCancelRegistration;
            this.liveCancelRegistration = liveCancelRegistration;
        }

        /** Registers a callback triggered when this child terminates; fires immediately if already done. */
        private AutoCloseable onDone(Runnable listener) {
            doneListeners.add(listener);
            if (cleaned.get() && doneListeners.remove(listener)) {
                listener.run();
                return () -> {
                    // Already fired.
                };
            }
            return () -> doneListeners.remove(listener);
        }

        /** Notifies and releases all waiting listeners once after cleanup. */
        private void notifyDone() {
            for (Runnable listener : doneListeners) {
                if (doneListeners.remove(listener)) {
                    try {
                        listener.run();
                    } catch (RuntimeException error) {
                        LOGGER.debug("Waiter wakeup listener failed", error);
                    }
                }
            }
        }
    }
}
