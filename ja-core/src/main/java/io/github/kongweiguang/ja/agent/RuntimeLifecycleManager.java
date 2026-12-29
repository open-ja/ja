/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.run.DrainResult;
import io.github.kongweiguang.ja.agent.run.RuntimeState;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates the {@link RuntimeState} machine ({@code RUNNING -> DRAINING -> CLOSING -> CLOSED}),
 * in-flight admission barriers, cross-instance liveness registries, graceful drain polling, and
 * two-phase shutdown sequencing for {@link AgentRuntime}.
 *
 * <p>Extracting lifecycle transitions from {@link AgentRuntime} keeps drain monotonicity and
 * executor teardown invariants centralized without altering locking or state-transition order.
 *
 * @author kongweiguang
 */
final class RuntimeLifecycleManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(RuntimeLifecycleManager.class);
    private static final long EXECUTOR_TERMINATION_WAIT_MILLIS = 500L;
    private static final long DRAIN_POLL_MILLIS = 20L;
    private static final int MAX_CLOSED_INSTANCES = 1_024;
    private static final int MAX_DIAGNOSTIC_CHARS = 256;

    /** Tracks runtime instances currently open in this JVM for cross-instance claim ownership. */
    private static final Set<String> OPEN_INSTANCES = ConcurrentHashMap.newKeySet();
    /** Bounded record of recently closed runtime instances for confirmed-owner-loss detection. */
    private static final Set<String> CLOSED_INSTANCES = ConcurrentHashMap.newKeySet();

    private final String instanceId;
    private final ExecutionAdmission executionAdmission;
    private final Duration shutdownTimeout;
    private final AtomicReference<RuntimeState> runtimeState =
            new AtomicReference<>(RuntimeState.RUNNING);
    private final AtomicInteger inFlightAdmissions = new AtomicInteger();

    /** Creates a lifecycle coordinator in {@link RuntimeState#RUNNING}. */
    RuntimeLifecycleManager(
            String instanceId,
            ExecutionAdmission executionAdmission,
            Duration shutdownTimeout) {
        this.instanceId = Objects.requireNonNull(instanceId, "instanceId");
        this.executionAdmission = Objects.requireNonNull(executionAdmission, "executionAdmission");
        this.shutdownTimeout = Objects.requireNonNull(shutdownTimeout, "shutdownTimeout");
    }

    /** Records {@code instanceId} as open in this JVM after all runtime subsystems initialize. */
    void registerOpenInstance() {
        OPEN_INSTANCES.add(instanceId);
        CLOSED_INSTANCES.remove(instanceId);
    }

    /** Removes {@code instanceId} from the open-instance set after failed initialization. */
    void unregisterOpenInstance() {
        OPEN_INSTANCES.remove(instanceId);
    }

    /** Returns whether another runtime instance with this identity is open in this JVM. */
    static boolean isInstanceOpen(String ownerId) {
        return ownerId != null && OPEN_INSTANCES.contains(ownerId);
    }

    /** Returns whether a runtime instance with this identity was explicitly closed in this JVM. */
    static boolean isInstanceClosed(String ownerId) {
        return ownerId != null && CLOSED_INSTANCES.contains(ownerId);
    }

    /** Returns the current lifecycle state snapshot. */
    RuntimeState state() {
        return runtimeState.get();
    }

    /** Returns the configured finite shutdown deadline. */
    Duration shutdownTimeout() {
        return shutdownTimeout;
    }

    /** Returns {@code true} when the runtime is accepting new top-level or child work. */
    boolean isRunning() {
        return runtimeState.get() == RuntimeState.RUNNING;
    }

    /** Returns {@code true} when background scheduling must stop admitting new work. */
    boolean isNotAccepting() {
        return runtimeState.get() != RuntimeState.RUNNING;
    }

    /** Returns {@code true} once forced shutdown ({@code CLOSING}/{@code CLOSED}) has begun. */
    boolean isClosingOrClosed() {
        RuntimeState state = runtimeState.get();
        return state == RuntimeState.CLOSING || state == RuntimeState.CLOSED;
    }

    /** Rejects new operations once draining, closing, or closed. */
    void ensureOpen() {
        RuntimeState current = runtimeState.get();
        if (current != RuntimeState.RUNNING) {
            throw JaException.executionRejected("Agent runtime is " + current);
        }
    }

    /** Verifies the runtime state permits publishing or reusing a session facade. */
    void ensureSessionStateAllowed(boolean allowDraining) {
        RuntimeState current = runtimeState.get();
        if (current == RuntimeState.CLOSING || current == RuntimeState.CLOSED) {
            throw JaException.executionRejected("Agent runtime is " + current);
        }
        if (!allowDraining && current != RuntimeState.RUNNING) {
            throw JaException.executionRejected("Agent runtime is " + current);
        }
    }

    /** Increments the in-flight admission barrier before checking {@link #isRunning()}. */
    void beginAdmission() {
        inFlightAdmissions.incrementAndGet();
    }

    /** Decrements the in-flight admission barrier once an admission attempt finishes. */
    void endAdmission() {
        inFlightAdmissions.decrementAndGet();
    }

    /** Returns the current in-flight admission count. */
    int inFlightAdmissions() {
        return inFlightAdmissions.get();
    }

    /**
     * Enters {@link RuntimeState#DRAINING}, stops accepting new runs, resumes, and recovery claims,
     * and waits up to {@code timeout} for in-flight runs and tools to finish or park cleanly.
     */
    DrainResult drain(
            Duration timeout,
            Runnable pauseRecoveryScanner,
            IntSupplier pendingChildCount,
            Runnable drainPendingWork) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw JaException.invalidArgument("timeout cannot be negative");
        }
        long startNanos = System.nanoTime();
        RuntimeState current = runtimeState.get();
        if (current == RuntimeState.CLOSING || current == RuntimeState.CLOSED) {
            int activeRuns = executionAdmission.activeLocalRuns();
            int remainingTools = executionAdmission.activeLocalTools();
            return new DrainResult(
                    activeRuns == 0 && remainingTools == 0,
                    activeRuns,
                    remainingTools,
                    Duration.ZERO);
        }
        runtimeState.compareAndSet(RuntimeState.RUNNING, RuntimeState.DRAINING);
        pauseRecoveryScanner.run();
        long budgetNanos = nanosSaturated(timeout);
        while (true) {
            // Read monotonically along the handoff chain (admission -> pending child -> active run -> tool)
            // so a concurrent transition between stages cannot produce a false drained=true snapshot.
            int admissions = inFlightAdmissions.get();
            int pendingChildren = pendingChildCount.getAsInt();
            int activeRuns = executionAdmission.activeLocalRuns();
            int remainingTools = executionAdmission.activeLocalTools();
            if (admissions == 0 && pendingChildren == 0 && activeRuns == 0 && remainingTools == 0) {
                return new DrainResult(
                        true,
                        0,
                        0,
                        Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)));
            }
            if (pendingChildren > 0 && !isClosingOrClosed()) {
                drainPendingWork.run();
            }
            long elapsed = Math.max(0L, System.nanoTime() - startNanos);
            long remaining = budgetNanos - elapsed;
            if (remaining <= 0L) {
                return new DrainResult(
                        false,
                        activeRuns,
                        remainingTools,
                        Duration.ofNanos(Math.max(0L, elapsed)));
            }
            long sleepMillis = Math.min(
                    DRAIN_POLL_MILLIS, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return new DrainResult(
                        false,
                        executionAdmission.activeLocalRuns(),
                        executionAdmission.activeLocalTools(),
                        Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)));
            }
        }
    }

    /**
     * Performs two-phase graceful shutdown: drains in-flight work if still {@code RUNNING},
     * transitions to {@code CLOSING}, executes teardown actions within the remaining budget,
     * and marks {@code CLOSED} while recording the instance as closed.
     */
    void close(Duration timeout, ShutdownHooks hooks) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw JaException.invalidArgument("timeout cannot be negative");
        }
        long startNanos = System.nanoTime();
        long budgetNanos = nanosSaturated(timeout);
        if (runtimeState.get() == RuntimeState.RUNNING) {
            drain(timeout, hooks.pauseRecoveryScanner(), hooks.pendingChildCount(), hooks.drainPendingWork());
        }
        while (true) {
            RuntimeState current = runtimeState.get();
            if (current == RuntimeState.CLOSING || current == RuntimeState.CLOSED) {
                return;
            }
            if (runtimeState.compareAndSet(current, RuntimeState.CLOSING)) {
                break;
            }
        }
        try {
            hooks.clearPendingWork().run();
            long scannerElapsed = Math.max(0L, System.nanoTime() - startNanos);
            long scannerRemaining = Math.max(0L, budgetNanos - scannerElapsed);
            closeQuietly("recoveryScanner", () -> hooks.closeRecoveryScanner().close(Duration.ofNanos(scannerRemaining)));
            List<AgentSession> openSessions = hooks.detachOpenSessions();
            for (AgentSession session : openSessions) {
                long elapsed = Math.max(0L, System.nanoTime() - startNanos);
                long remaining = Math.max(0L, budgetNanos - elapsed);
                try {
                    session.closeForShutdown(Duration.ofNanos(remaining), "Runtime shutting down");
                } catch (RuntimeException error) {
                    LOGGER.warn(
                            "Failed closing session {} during shutdown: {}",
                            session.key().sessionId(),
                            safeMessage(error));
                }
            }
            hooks.cancelScheduledDeadlines().run();
            hooks.deadlineScheduler().shutdownNow();
            hooks.reconcileScheduler().shutdownNow();
            hooks.compactionDeadlineScheduler().shutdownNow();
            hooks.leaseScheduler().shutdownNow();
            hooks.runExecutor().shutdownNow();
            hooks.toolExecutor().shutdownNow();
            awaitExecutorTermination("ja-deadline", hooks.deadlineScheduler(), hooks, startNanos, budgetNanos);
            awaitExecutorTermination("ja-reconcile", hooks.reconcileScheduler(), hooks, startNanos, budgetNanos);
            awaitExecutorTermination(
                    "ja-compaction-deadline", hooks.compactionDeadlineScheduler(), hooks, startNanos, budgetNanos);
            awaitExecutorTermination(
                    "ja-lease-shared", hooks.leaseScheduler(), hooks, startNanos, budgetNanos);
            awaitExecutorTermination("ja-run", hooks.runExecutor(), hooks, startNanos, budgetNanos);
            awaitExecutorTermination("ja-tool-invoke", hooks.toolExecutor(), hooks, startNanos, budgetNanos);
            if (hooks.ownsEventDelivery()) {
                closeQuietly("eventDelivery", hooks.closeEventDelivery());
            }
            closeQuietly("extensionRegistry", hooks.closeExtensions());
            if (hooks.ownsProviderRegistry()) {
                closeQuietly("providerRegistry", hooks.closeProviderRegistry());
            }
        } finally {
            runtimeState.set(RuntimeState.CLOSED);
            OPEN_INSTANCES.remove(instanceId);
            CLOSED_INSTANCES.add(instanceId);
            trimClosedInstances();
        }
    }

    /** Waits briefly within the remaining shutdown budget for an executor to terminate. */
    private void awaitExecutorTermination(
            String executorName,
            ExecutorService service,
            ShutdownHooks hooks,
            long startNanos,
            long budgetNanos) {
        long elapsed = Math.max(0L, System.nanoTime() - startNanos);
        long remaining = budgetNanos > elapsed ? budgetNanos - elapsed : 0L;
        long waitNanos = Math.min(
                TimeUnit.MILLISECONDS.toNanos(EXECUTOR_TERMINATION_WAIT_MILLIS), remaining);
        long waitedMillis = TimeUnit.NANOSECONDS.toMillis(waitNanos);
        boolean terminated;
        try {
            terminated = service.awaitTermination(waitNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            LOGGER.warn(
                    "Runtime close interrupted while awaiting executor termination: executor={}, waitedMs={}, activeThreads={}",
                    executorName,
                    waitedMillis,
                    activeExecutorThreads(service, hooks));
            return;
        }
        if (!terminated) {
            LOGGER.warn(
                    "Runtime close timed out awaiting executor termination: executor={}, waitedMs={}, activeThreads={}, shutdownNowIssued=true",
                    executorName,
                    waitedMillis,
                    activeExecutorThreads(service, hooks));
        }
    }

    /** Reports active node-local runs or tools from {@link ExecutionAdmission} for diagnostics. */
    private int activeExecutorThreads(ExecutorService service, ShutdownHooks hooks) {
        if (service == hooks.runExecutor()) {
            return executionAdmission.activeLocalRuns();
        }
        if (service == hooks.toolExecutor()) {
            return executionAdmission.activeLocalTools();
        }
        return -1;
    }

    /** Executes one cleanup step while isolating runtime exceptions so shutdown always proceeds. */
    static void closeQuietly(String label, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException error) {
            LOGGER.warn("Failed closing {} during runtime shutdown: {}", label, safeMessage(error));
        }
    }

    /** Converts a duration to nanoseconds with saturation for very large caller timeouts. */
    private static long nanosSaturated(Duration timeout) {
        try {
            return timeout.toNanos();
        } catch (ArithmeticException error) {
            return Long.MAX_VALUE;
        }
    }

    /** Bounds the closed-instance registry so long-running processes do not leak ids. */
    private static void trimClosedInstances() {
        while (CLOSED_INSTANCES.size() > MAX_CLOSED_INSTANCES) {
            var iterator = CLOSED_INSTANCES.iterator();
            if (iterator.hasNext()) {
                iterator.next();
                iterator.remove();
            } else {
                break;
            }
        }
    }

    /** Sanitizes throwable diagnostics before logging. */
    static String safeMessage(Throwable error) {
        String raw = error.getMessage() == null || error.getMessage().isBlank()
                ? error.getClass().getSimpleName()
                : error.getMessage();
        return SensitiveDataSanitizer.sanitizeDiagnostic(raw, MAX_DIAGNOSTIC_CHARS);
    }

    /** Functional handle closing a subsystem within a finite timeout. */
    @FunctionalInterface
    interface TimedCloser {
        void close(Duration remaining);
    }

    /** Collaborator callbacks executed in strict order during runtime shutdown. */
    record ShutdownHooks(
            Runnable pauseRecoveryScanner,
            IntSupplier pendingChildCount,
            Runnable drainPendingWork,
            Runnable clearPendingWork,
            TimedCloser closeRecoveryScanner,
            Runnable cancelScheduledDeadlines,
            ExecutorService deadlineScheduler,
            ExecutorService reconcileScheduler,
            ExecutorService compactionDeadlineScheduler,
            ExecutorService leaseScheduler,
            ExecutorService runExecutor,
            ExecutorService toolExecutor,
            boolean ownsEventDelivery,
            Runnable closeEventDelivery,
            Runnable closeExtensions,
            boolean ownsProviderRegistry,
            Runnable closeProviderRegistry,
            java.util.function.Supplier<List<AgentSession>> sessionDetacher) {
        List<AgentSession> detachOpenSessions() {
            return sessionDetacher.get();
        }
    }
}
