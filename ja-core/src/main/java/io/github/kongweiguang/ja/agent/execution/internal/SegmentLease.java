/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.LeaseStatus;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Renewable execution-lease heartbeat backed by {@link ExecutionFence} and
 * {@link RunExecutionStore#renew(RunKey, ExecutionFence, Instant)}.
 *
 * <p>Consumes {@link RenewResult}: on {@link LeaseStatus#CANCEL_REQUESTED} the heartbeat notifies
 * {@code onCancelRequested} once while <em>continuing</em> to renew the lease until cleanup commits
 * so no peer node steals ownership mid-flight. On {@link LeaseStatus#FENCE_LOST} (or lease expiry
 * following repeated store failures), {@link #isFenceLost()} flips permanently and
 * {@code onFenceLost} fires once.
 *
 * @author kongweiguang
 */
public final class SegmentLease implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SegmentLease.class);
    private static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(2L);
    private static final int MAX_DIAGNOSTIC_CHARS = 256;

    private final RunExecutionStore store;
    private final RunKey runKey;
    private final Duration leaseDuration;
    private final Duration renewInterval;
    private final Clock clock;
    private final Runnable onFenceLost;
    private final Consumer<CancellationIntent> onCancelRequested;
    private final OperationalMetrics operationalMetrics;
    private final ScheduledExecutorService scheduler;
    private final boolean ownsScheduler;
    private final java.util.concurrent.locks.ReentrantLock renewLock =
            new java.util.concurrent.locks.ReentrantLock();
    private final AtomicReference<ScheduledFuture<?>> heartbeatFuture = new AtomicReference<>();
    private final AtomicReference<ExecutionFence> currentFence;
    private final AtomicReference<CancellationIntent> cancellationIntent = new AtomicReference<>();
    private final AtomicBoolean cancelNotified = new AtomicBoolean();
    private final AtomicBoolean renewInFlight = new AtomicBoolean();
    private final AtomicBoolean fenceLost = new AtomicBoolean();
    private final AtomicBoolean definitiveFenceLost = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * Creates a lease heartbeat optionally scheduled on a shared {@link ScheduledExecutorService}.
     *
     * <p>The scheduler acts strictly as a lightweight timer trigger; each tick dispatches
     * {@link #renewNow()} onto a virtual thread guarded by {@code renewInFlight} so slow store
     * I/O never stalls sibling leases. When {@code sharedScheduler} is non-null, {@link #close()}
     * cancels only this lease's scheduled renewal task and leaves the shared scheduler running.
     *
     * @param store durable execution store enforcing owner and generation fencing
     * @param runKey tenant-scoped run owning this lease
     * @param initialFence fence granted by {@link RunExecutionStore#claim(RunKey, String, Instant, Instant)}
     * @param leaseDuration positive duration added on every successful renewal
     * @param renewInterval positive fixed delay between renewal attempts
     * @param clock authoritative clock used to compute renewal deadlines and expiry checks
     * @param onFenceLost optional callback fired once when fencing ownership is lost
     * @param onCancelRequested optional callback fired once when {@link LeaseStatus#CANCEL_REQUESTED}
     *     is observed while lease renewal continues
     * @param operationalMetrics optional metrics sink receiving lease renewal failures; null uses no-op
     * @param sharedScheduler optional shared scheduler; null creates an owned per-lease scheduler
     */
    public SegmentLease(
            RunExecutionStore store,
            RunKey runKey,
            ExecutionFence initialFence,
            Duration leaseDuration,
            Duration renewInterval,
            Clock clock,
            Runnable onFenceLost,
            Consumer<CancellationIntent> onCancelRequested,
            OperationalMetrics operationalMetrics,
            ScheduledExecutorService sharedScheduler) {
        this.store = Objects.requireNonNull(store, "store");
        this.runKey = Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(initialFence, "initialFence");
        this.leaseDuration = requirePositive(leaseDuration, "leaseDuration");
        this.renewInterval = requirePositive(renewInterval, "renewInterval");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.onFenceLost = onFenceLost == null ? () -> {
            // Optional callback omitted.
        } : onFenceLost;
        this.onCancelRequested = onCancelRequested == null ? intent -> {
            // Optional callback omitted.
        } : onCancelRequested;
        this.operationalMetrics = operationalMetrics == null
                ? OperationalMetrics.noop()
                : operationalMetrics;
        this.currentFence = new AtomicReference<>(initialFence);
        this.ownsScheduler = sharedScheduler == null;
        this.scheduler = sharedScheduler != null
                ? sharedScheduler
                : Executors.newSingleThreadScheduledExecutor(
                        Thread.ofVirtual().name("ja-lease-" + runKey.runId() + "-", 0L).factory());
    }

    /**
     * Creates a not-yet-started heartbeat lease using the default renewal interval (one-third of
     * {@code leaseDuration}) and an optional shared scheduler so callers can gate activation on
     * {@link #startEnsuringFreshLease()}.
     */
    public static SegmentLease create(
            RunExecutionStore store,
            RunKey runKey,
            ExecutionFence initialFence,
            Duration leaseDuration,
            Clock clock,
            Runnable onFenceLost,
            Consumer<CancellationIntent> onCancelRequested,
            OperationalMetrics operationalMetrics,
            ScheduledExecutorService sharedScheduler) {
        return new SegmentLease(
                store,
                runKey,
                initialFence,
                leaseDuration,
                defaultRenewInterval(leaseDuration),
                clock,
                onFenceLost,
                onCancelRequested,
                operationalMetrics,
                sharedScheduler);
    }

    /**
     * Starts periodic lease renewal only after verifying the current fence is unexpired and holds
     * more than one renewal interval of headroom (performing one bounded synchronous renewal when
     * needed), confirming heartbeat scheduling succeeded, and validating usable ownership on exit.
     *
     * <p>Prevents a segment initialized with a stale, nearly-expired, or slow-renewed fence from
     * entering billable work without active ownership protection.
     *
     * @return {@code true} when usable ownership is confirmed and renewal has been started
     */
    public boolean startEnsuringFreshLease() {
        if (closed.get() || fenceLost.get()) {
            return false;
        }
        ExecutionFence fence = currentFence.get();
        Instant now = clock.instant();
        if (fence == null || fence.isExpiredAt(now)) {
            markFenceLost("Execution fence already expired for run " + runKey.runId());
            return false;
        }
        Duration remaining = Duration.between(now, fence.leaseUntil());
        if (remaining.compareTo(renewInterval) <= 0) {
            if (!renewNow()) {
                return false;
            }
            ExecutionFence renewed = currentFence.get();
            Instant afterRenew = clock.instant();
            if (renewed == null
                    || renewed.isExpiredAt(afterRenew)
                    || Duration.between(afterRenew, renewed.leaseUntil()).compareTo(renewInterval) <= 0) {
                markFenceLost(
                        "Renewed execution fence lacks sufficient headroom for run " + runKey.runId());
                return false;
            }
        }
        if (!startInternal()) {
            markFenceLost("Failed to start lease heartbeat for run " + runKey.runId());
            return false;
        }
        ExecutionFence finalFence = currentFence.get();
        if (finalFence == null || finalFence.isExpiredAt(clock.instant())) {
            markFenceLost("Execution fence expired before lease activation completed for run " + runKey.runId());
            return false;
        }
        return !isFenceLost();
    }

    /** Starts periodic lease renewal once; repeated or post-close calls are no-ops. */
    public void start() {
        startInternal();
    }

    /** Starts periodic renewal and reports whether heartbeat scheduling is active and unlost. */
    private boolean startInternal() {
        if (closed.get() || fenceLost.get()) {
            return false;
        }
        if (!started.compareAndSet(false, true)) {
            return true;
        }
        long delayMillis = Math.max(1L, renewInterval.toMillis());
        try {
            ScheduledFuture<?> future = scheduler.scheduleWithFixedDelay(
                    this::renewQuietly, delayMillis, delayMillis, TimeUnit.MILLISECONDS);
            heartbeatFuture.set(future);
            // Guard against a concurrent close() or fence loss racing with scheduling completion.
            if (closed.get() || fenceLost.get()) {
                if (heartbeatFuture.compareAndSet(future, null)) {
                    future.cancel(false);
                }
                return false;
            }
            return true;
        } catch (RuntimeException error) {
            started.set(false);
            LOGGER.warn(
                    "Failed to start segment lease heartbeat for run {}: {}",
                    runKey.runId(),
                    safeMessage(error));
            return false;
        }
    }

    /**
     * Attempts one immediate renewal against the store.
     *
     * <p>Returns {@code true} for both {@link LeaseStatus#RENEWED} and
     * {@link LeaseStatus#CANCEL_REQUESTED} so callers know ownership remains valid while cooperative
     * cleanup executes.
     *
     * @return {@code true} when the store extended the lease and the fence remains owned
     */
    public boolean renewNow() {
        if (closed.get() || fenceLost.get()) {
            return false;
        }
        renewLock.lock();
        try {
            if (closed.get() || fenceLost.get()) {
                return false;
            }
            ExecutionFence fence = currentFence.get();
            Instant now = clock.instant();
            Instant newLeaseUntil = now.plus(leaseDuration);
            RenewResult result = store.renew(runKey, fence, newLeaseUntil);
            if (result == null) {
                recordRenewFailureQuietly();
                markFenceLost("Store returned null renewal result for run " + runKey.runId());
                return false;
            }
            return switch (result.status()) {
                case RENEWED -> {
                    ExecutionFence updated = result.fence();
                    currentFence.compareAndSet(fence, updated);
                    if (updated == null || updated.isExpiredAt(clock.instant())) {
                        recordRenewFailureQuietly();
                        markFenceLost(
                                "Renewed lease already expired upon acknowledgment for run "
                                        + runKey.runId());
                        yield false;
                    }
                    yield true;
                }
                case CANCEL_REQUESTED -> {
                    ExecutionFence updated = result.fence();
                    currentFence.compareAndSet(fence, updated);
                    notifyCancelRequested(result.cancellation());
                    if (updated == null || updated.isExpiredAt(clock.instant())) {
                        recordRenewFailureQuietly();
                        markFenceLost(
                                "Renewed lease already expired upon acknowledgment for run "
                                        + runKey.runId());
                        yield false;
                    }
                    yield true;
                }
                case FENCE_LOST -> {
                    definitiveFenceLost.set(true);
                    recordRenewFailureQuietly();
                    markFenceLost("Store rejected lease renewal for run " + runKey.runId());
                    yield false;
                }
            };
        } catch (RuntimeException error) {
            recordRenewFailureQuietly();
            LOGGER.warn(
                    "Lease renewal error for run {}: {}",
                    runKey.runId(),
                    safeMessage(error));
            ExecutionFence fence = currentFence.get();
            if (fence != null && fence.isExpiredAt(clock.instant())) {
                markFenceLost("Lease expired during renewal failure for run " + runKey.runId());
            }
            return false;
        } finally {
            renewLock.unlock();
        }
    }

    /** Returns whether fencing ownership has been lost or expired irreversibly. */
    public boolean isFenceLost() {
        return fenceLost.get();
    }

    /** Returns whether the durable store explicitly rejected lease renewal with {@code FENCE_LOST}. */
    public boolean isDefinitiveFenceLost() {
        return definitiveFenceLost.get();
    }

    /** Returns whether a durable cancellation intent has been observed during lease renewal. */
    public boolean isCancelRequested() {
        return cancellationIntent.get() != null;
    }

    /** Returns the durable cancellation intent observed during lease renewal, if any. */
    public CancellationIntent cancellationIntent() {
        return cancellationIntent.get();
    }

    /** Returns the latest confirmed {@link ExecutionFence} snapshot held by this lease. */
    public ExecutionFence currentFence() {
        return currentFence.get();
    }

    /** Returns the tenant-scoped run key guarded by this lease. */
    public RunKey runKey() {
        return runKey;
    }

    /**
     * Stops this lease's heartbeat idempotently.
     *
     * <p>When backed by a shared scheduler, only this lease's {@link ScheduledFuture} is
     * cancelled so sibling leases continue renewing unaffected. Owned per-lease schedulers are
     * shut down with a finite termination deadline.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        ScheduledFuture<?> future = heartbeatFuture.getAndSet(null);
        if (future != null) {
            future.cancel(false);
        }
        if (!ownsScheduler) {
            return;
        }
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(
                    DEFAULT_SHUTDOWN_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException error) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Dispatches one renewal onto a virtual thread so the timer scheduler never blocks on slow
     * store I/O; {@code renewInFlight} prevents overlapping renewal attempts for the same lease.
     */
    private void renewQuietly() {
        if (closed.get() || fenceLost.get() || !renewInFlight.compareAndSet(false, true)) {
            return;
        }
        try {
            Thread.ofVirtual()
                    .name("ja-lease-renew-" + runKey.runId())
                    .start(() -> {
                        try {
                            if (!closed.get() && !fenceLost.get()) {
                                renewNow();
                            }
                        } catch (RuntimeException error) {
                            LOGGER.warn(
                                    "Unexpected heartbeat error for run {}: {}",
                                    runKey.runId(),
                                    safeMessage(error));
                        } finally {
                            renewInFlight.set(false);
                        }
                    });
        } catch (RuntimeException error) {
            renewInFlight.set(false);
            LOGGER.warn(
                    "Failed to dispatch lease renewal thread for run {}: {}",
                    runKey.runId(),
                    safeMessage(error));
        }
    }

    /** Records the durable cancellation intent and invokes the callback at most once. */
    private void notifyCancelRequested(CancellationIntent intent) {
        cancellationIntent.compareAndSet(null, intent);
        if (!cancelNotified.compareAndSet(false, true)) {
            return;
        }
        try {
            onCancelRequested.accept(intent);
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Cancel-requested callback failed for run {}: {}",
                    runKey.runId(),
                    safeMessage(error));
        }
    }

    /** Reports a failed renewal attempt without letting metrics errors disrupt fencing. */
    private void recordRenewFailureQuietly() {
        try {
            operationalMetrics.recordLeaseRenewFailure();
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "OperationalMetrics.recordLeaseRenewFailure failed for run {}: {}",
                    runKey.runId(),
                    safeMessage(error));
        }
    }

    /** Transitions fence ownership to lost once, stops heartbeats immediately, and invokes callback. */
    private void markFenceLost(String reason) {
        if (!fenceLost.compareAndSet(false, true)) {
            return;
        }
        ScheduledFuture<?> future = heartbeatFuture.getAndSet(null);
        if (future != null) {
            future.cancel(false);
        }
        LOGGER.warn("Execution fence lost: {}", reason);
        try {
            onFenceLost.run();
        } catch (RuntimeException error) {
            LOGGER.warn(
                    "Fence-lost callback failed for run {}: {}",
                    runKey.runId(),
                    safeMessage(error));
        }
    }

    /** Computes a default renewal interval equal to one-third of {@code leaseDuration}. */
    private static Duration defaultRenewInterval(Duration leaseDuration) {
        requirePositive(leaseDuration, "leaseDuration");
        long thirdMillis = Math.max(1L, leaseDuration.toMillis() / 3L);
        return Duration.ofMillis(thirdMillis);
    }

    /** Rejects null, zero, or negative durations. */
    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw JaException.invalidArgument(name + " must be positive");
        }
        return value;
    }

    /** Redacts diagnostic exception text before logging. */
    private static String safeMessage(Throwable error) {
        String raw = error.getMessage() == null || error.getMessage().isBlank()
                ? error.getClass().getSimpleName()
                : error.getMessage();
        return SensitiveDataSanitizer.sanitizeDiagnostic(raw, MAX_DIAGNOSTIC_CHARS);
    }
}
