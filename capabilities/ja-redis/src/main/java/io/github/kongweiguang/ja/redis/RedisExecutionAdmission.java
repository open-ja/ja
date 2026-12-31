/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.redis.internal.JedisAdmissionBridge;
import io.github.kongweiguang.ja.redis.internal.RedisAdmissionBridge;
import io.github.kongweiguang.ja.redis.internal.RedisKeyLayout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.JedisPool;

/**
 * Distributed {@link ExecutionAdmission} backed by four TTL-pruned Redis ZSETs and atomic Lua
 * scripts.
 *
 * <p>Permits are always acquired narrow-scope-first ({@code tenant -> global} for runs and
 * {@code per-run -> global} for tools) so saturated tenants or runs cannot hoard global capacity.
 * A single daemon scheduler renews active leases, and a {@link ReentrantReadWriteLock} fences
 * {@link #close()} against in-flight bridge calls.
 *
 * @author kongweiguang
 */
public final class RedisExecutionAdmission implements ExecutionAdmission, AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(RedisExecutionAdmission.class);
    private static final long INITIAL_BACKOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(5L);
    private static final long MAX_BACKOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(80L);
    private static final long PEXPIRE_GRACE_MS = 5_000L;
    private static final long CLOSE_AWAIT_SECONDS = 1L;

    private final RedisAdmissionBridge bridge;
    private final RedisOptions options;
    private final ExecutionAdmissionPolicy policy;
    private final OperationalMetrics operationalMetrics;
    private final String nodeId;
    private final long permitTtlMs;
    private final long pexpireMs;

    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    private final ConcurrentHashMap<String, ActiveLease> activeLeases = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> activeTenantCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<RunKey, AtomicInteger> activeRunToolCounts = new ConcurrentHashMap<>();
    private final AtomicInteger localActiveRuns = new AtomicInteger();
    private final AtomicInteger localActiveTools = new AtomicInteger();
    private final ScheduledThreadPoolExecutor renewScheduler;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public RedisExecutionAdmission(RedisOptions options, ExecutionAdmissionPolicy policy) {
        this(options, policy, OperationalMetrics.noop());
    }

    public RedisExecutionAdmission(
            RedisOptions options,
            ExecutionAdmissionPolicy policy,
            OperationalMetrics operationalMetrics) {
        this(
                new JedisAdmissionBridge(Objects.requireNonNull(options, "options").createPool(), true),
                options,
                policy,
                operationalMetrics,
                defaultNodeId());
    }

    public RedisExecutionAdmission(
            JedisPool jedisPool, RedisOptions options, ExecutionAdmissionPolicy policy) {
        this(jedisPool, options, policy, OperationalMetrics.noop());
    }

    public RedisExecutionAdmission(
            JedisPool jedisPool,
            RedisOptions options,
            ExecutionAdmissionPolicy policy,
            OperationalMetrics operationalMetrics) {
        this(
                new JedisAdmissionBridge(Objects.requireNonNull(jedisPool, "jedisPool"), false),
                options,
                policy,
                operationalMetrics,
                defaultNodeId());
    }

    /** Package-private constructor enabling deterministic offline unit tests with a fake bridge. */
    RedisExecutionAdmission(
            RedisAdmissionBridge bridge,
            RedisOptions options,
            ExecutionAdmissionPolicy policy,
            OperationalMetrics operationalMetrics,
            String nodeId) {
        this.bridge = Objects.requireNonNull(bridge, "bridge");
        this.options = Objects.requireNonNull(options, "options");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.operationalMetrics = operationalMetrics == null ? OperationalMetrics.noop() : operationalMetrics;
        this.nodeId = requireNonBlank(nodeId, "nodeId");
        this.permitTtlMs = Math.max(1L, options.permitTtl().toMillis());
        this.pexpireMs = saturatingAdd(permitTtlMs, PEXPIRE_GRACE_MS);

        long renewIntervalMs = Math.max(1L, options.permitRenewInterval().toMillis());
        this.renewScheduler = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            thread.setName("ja-redis-admission-renew-" + Integer.toHexString(System.identityHashCode(this)));
            return thread;
        });
        this.renewScheduler.setRemoveOnCancelPolicy(true);
        this.renewScheduler.scheduleAtFixedRate(
                this::renewActiveLeasesSafely, renewIntervalMs, renewIntervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public ExecutionAdmissionPolicy policy() {
        return policy;
    }

    @Override
    public AdmissionPermit acquireRun(String tenantId, CancellationToken cancellation) {
        return acquireRun(tenantId, cancellation, null);
    }

    /**
     * Acquires tenant-scoped and global run permits narrow-scope-first, bounded by the tighter of
     * {@link ExecutionAdmissionPolicy#acquireTimeout()} and {@code maxWait}.
     */
    @Override
    public AdmissionPermit acquireRun(String tenantId, CancellationToken cancellation, Duration maxWait) {
        validateTenantId(tenantId);
        if (maxWait != null && (maxWait.isZero() || maxWait.isNegative())) {
            recordAdmissionWaitQuietly(Duration.ZERO, false);
            throw JaException.budgetExceeded("Budget deadline exceeded while waiting for run admission permit");
        }
        if (closed.get()) {
            recordAdmissionWaitQuietly(Duration.ZERO, false);
            throw JaException.executionRejected("RedisExecutionAdmission is closed");
        }
        long startNanos = System.nanoTime();
        boolean admitted = false;
        try {
            AdmissionPermit permit = acquirePair(
                    tenantId,
                    RedisKeyLayout.tenantRunsKey(options.keyPrefix(), tenantId),
                    policy.maxTenantConcurrentRuns(),
                    "tenant run",
                    RedisKeyLayout.globalRunsKey(options.keyPrefix()),
                    policy.maxGlobalConcurrentRuns(),
                    "global run",
                    cancellation,
                    maxWait,
                    activeTenantCounts,
                    localActiveRuns);
            admitted = true;
            return permit;
        } finally {
            recordAdmissionWaitQuietly(Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)), admitted);
        }
    }

    /** Attempts a non-blocking acquisition of tenant-scoped then global run permits. */
    @Override
    public Optional<AdmissionPermit> tryAcquireRun(String tenantId) {
        validateTenantId(tenantId);
        String member = newMemberId();
        ActiveLease tenantLease = new ActiveLease(
                RedisKeyLayout.tenantRunsKey(options.keyPrefix(), tenantId), member, permitTtlMs, pexpireMs);
        ActiveLease globalLease = new ActiveLease(
                RedisKeyLayout.globalRunsKey(options.keyPrefix()), member, permitTtlMs, pexpireMs);

        // Hold readLock across both steps so close() cannot tear down the bridge mid-acquisition.
        lifecycleLock.readLock().lock();
        try {
            if (closed.get() || !tryAcquireBridge(tenantLease, policy.maxTenantConcurrentRuns())) {
                return Optional.empty();
            }
            boolean globalAcquired;
            try {
                globalAcquired = tryAcquireBridge(globalLease, policy.maxGlobalConcurrentRuns());
            } catch (RuntimeException failure) {
                releaseUnderReadLock(tenantLease);
                throw failure;
            }
            if (!globalAcquired) {
                releaseUnderReadLock(tenantLease);
                return Optional.empty();
            }
            activeLeases.put(leaseMapKey(tenantLease), tenantLease);
            activeLeases.put(leaseMapKey(globalLease), globalLease);
            incrementCount(activeTenantCounts, tenantId);
            localActiveRuns.incrementAndGet();
            return Optional.of(createPermit(tenantId, tenantLease, globalLease, activeTenantCounts, localActiveRuns));
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    @Override
    public AdmissionPermit acquireTool(RunKey runKey, CancellationToken cancellation) {
        return acquireTool(runKey, cancellation, null);
    }

    /**
     * Acquires per-run then global tool permits bounded by the tighter of the admission policy and
     * an optional run-budget deadline.
     */
    @Override
    public AdmissionPermit acquireTool(
            RunKey runKey, CancellationToken cancellation, Duration remainingBudget) {
        Objects.requireNonNull(runKey, "runKey");
        if (remainingBudget != null && (remainingBudget.isZero() || remainingBudget.isNegative())) {
            throw JaException.budgetExceeded("Run deadline exceeded before tool admission");
        }
        if (closed.get()) {
            throw JaException.executionRejected("RedisExecutionAdmission is closed");
        }
        return acquirePair(
                runKey,
                RedisKeyLayout.runToolsKey(options.keyPrefix(), runKey),
                policy.maxConcurrentToolsPerRun(),
                "per-run tool",
                RedisKeyLayout.globalToolsKey(options.keyPrefix()),
                policy.maxGlobalConcurrentTools(),
                "global tool",
                cancellation,
                remainingBudget,
                activeRunToolCounts,
                localActiveTools);
    }

    /** Shared narrow-scope-first acquisition used by both run and tool admission. */
    private <K> AdmissionPermit acquirePair(
            K scopeKey,
            String narrowRedisKey,
            int maxNarrow,
            String narrowLabel,
            String globalRedisKey,
            int maxGlobal,
            String globalLabel,
            CancellationToken cancellation,
            Duration callerTimeout,
            ConcurrentHashMap<K, AtomicInteger> scopeCounts,
            AtomicInteger localCounter) {
        CancellationToken token = cancellation == null ? CancellationToken.none() : cancellation;
        Duration policyTimeout = policy.acquireTimeout();
        boolean callerBound = callerTimeout != null && callerTimeout.compareTo(policyTimeout) <= 0;
        long deadlineNanos = computeDeadlineNanos(callerBound ? callerTimeout : policyTimeout);
        String member = newMemberId();
        ActiveLease narrowLease = new ActiveLease(narrowRedisKey, member, permitTtlMs, pexpireMs);
        ActiveLease globalLease = new ActiveLease(globalRedisKey, member, permitTtlMs, pexpireMs);

        boolean narrowAcquired = false;
        try {
            acquireLease(narrowLease, maxNarrow, token, deadlineNanos, narrowLabel, callerBound,
                    null, () -> incrementCount(scopeCounts, scopeKey));
            narrowAcquired = true;
            acquireLease(globalLease, maxGlobal, token, deadlineNanos, globalLabel, callerBound,
                    localCounter, null);
        } catch (RuntimeException failure) {
            if (narrowAcquired) {
                releasePermitLease(narrowLease);
                decrementCount(scopeCounts, scopeKey);
            }
            throw failure;
        }
        return createPermit(scopeKey, narrowLease, globalLease, scopeCounts, localCounter);
    }

    @Override
    public int activeGlobalRuns() {
        return countGlobal(RedisKeyLayout.globalRunsKey(options.keyPrefix()));
    }

    @Override
    public int activeGlobalTools() {
        return countGlobal(RedisKeyLayout.globalToolsKey(options.keyPrefix()));
    }

    private int countGlobal(String key) {
        lifecycleLock.readLock().lock();
        try {
            return closed.get() ? 0 : bridge.count(key);
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    @Override
    public int activeLocalRuns() {
        return Math.max(0, localActiveRuns.get());
    }

    @Override
    public int activeLocalTools() {
        return Math.max(0, localActiveTools.get());
    }

    @Override
    public int activeTenantSlots() {
        return activeTenantCounts.size();
    }

    @Override
    public void releaseRun(RunKey runKey) {
        if (runKey != null) {
            activeRunToolCounts.computeIfPresent(runKey, (ignored, count) -> count.get() == 0 ? null : count);
        }
    }

    /** Stops renewal, fences in-flight ops, releases held permits best-effort, and closes owned pools. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        renewScheduler.shutdownNow();
        try {
            if (!renewScheduler.awaitTermination(CLOSE_AWAIT_SECONDS, TimeUnit.SECONDS)) {
                LOGGER.debug("Admission renewal scheduler did not terminate within {}s", CLOSE_AWAIT_SECONDS);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        lifecycleLock.writeLock().lock();
        try {
            List<ActiveLease> remaining = new ArrayList<>(activeLeases.values());
            activeLeases.clear();
            for (ActiveLease lease : remaining) {
                try {
                    bridge.release(lease.key(), lease.member());
                } catch (RuntimeException failure) {
                    LOGGER.debug("Best-effort permit release on close failed: {}", safeReason(failure));
                }
            }
            activeTenantCounts.clear();
            activeRunToolCounts.clear();
            localActiveRuns.set(0);
            localActiveTools.set(0);
            bridge.close();
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    /** Renews every currently active lease using Redis server time. */
    void renewActiveLeases() {
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                return;
            }
            for (var entry : activeLeases.entrySet()) {
                ActiveLease lease = entry.getValue();
                try {
                    if (!bridge.renew(lease.key(), lease.ttlMs(), lease.pexpireMs(), lease.member())) {
                        activeLeases.remove(entry.getKey(), lease);
                        lease.evict();
                        LOGGER.warn(
                                "Admission permit lease was not renewed and was evicted (key={}, member={})",
                                lease.key(),
                                lease.member());
                    }
                } catch (RuntimeException failure) {
                    LOGGER.warn("Permit lease renewal failed: {}", safeReason(failure));
                }
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private void renewActiveLeasesSafely() {
        if (closed.get()) {
            return;
        }
        try {
            renewActiveLeases();
        } catch (RuntimeException failure) {
            LOGGER.warn("Unexpected error in admission renewal tick: {}", safeReason(failure));
        }
    }

    /**
     * Polls Redis with bounded exponential backoff and equal jitter ({@code [backoff/2, backoff]},
     * 5ms to 80ms cap) without holding the lifecycle read lock across sleeps.
     */
    private void acquireLease(
            ActiveLease lease,
            int maxPermits,
            CancellationToken cancellation,
            long deadlineNanos,
            String scope,
            boolean budgetBound,
            AtomicInteger localCounter,
            Runnable onRegistered) {
        boolean attempted = false;
        long backoffNanos = INITIAL_BACKOFF_NANOS;
        while (true) {
            if (cancellation.isCancelled()) {
                throw JaException.cancelled(cancellationReason(cancellation, scope));
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            // Always try once for non-budget waits so a GC pause cannot spuriously time out an
            // uncontended semaphore; expired run budgets still fail fast before touching Redis.
            if (remainingNanos <= 0L && (attempted || budgetBound)) {
                throwTimeoutOrClosed(scope, budgetBound);
            }
            attempted = true;
            if (tryAcquireAndRegister(lease, maxPermits, cancellation, scope, localCounter, onRegistered)) {
                return;
            }
            remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                throwTimeoutOrClosed(scope, budgetBound);
            }
            long sleepNanos = computeBackoffSleepNanos(backoffNanos, remainingNanos);
            backoffNanos = Math.min(backoffNanos * 2L, MAX_BACKOFF_NANOS);
            try {
                TimeUnit.NANOSECONDS.sleep(sleepNanos);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw JaException.cancelled(
                        "Interrupted while waiting for " + scope + " admission permit", interrupted);
            }
        }
    }

    /** Computes equal-jittered backoff in {@code [backoff/2, backoff]} clamped to {@code remainingNanos}. */
    static long computeBackoffSleepNanos(long backoffNanos, long remainingNanos) {
        if (remainingNanos <= 0L) {
            return 0L;
        }
        long bounded = Math.min(Math.max(1L, backoffNanos), MAX_BACKOFF_NANOS);
        long half = bounded / 2L;
        if (half == 0L) {
            return Math.min(remainingNanos, bounded);
        }
        return Math.min(remainingNanos, half + ThreadLocalRandom.current().nextLong(bounded - half + 1L));
    }

    private void throwTimeoutOrClosed(String scope, boolean budgetBound) {
        if (closed.get()) {
            throw JaException.executionRejected("RedisExecutionAdmission is closed");
        }
        if (budgetBound) {
            throw JaException.budgetExceeded(
                    "Budget deadline exceeded while waiting for " + scope + " admission permit");
        }
        throw JaException.executionRejected("Timed out waiting for " + scope + " admission permit");
    }

    private boolean tryAcquireAndRegister(
            ActiveLease lease,
            int maxPermits,
            CancellationToken cancellation,
            String scope,
            AtomicInteger localCounter,
            Runnable onRegistered) {
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                throw JaException.executionRejected("RedisExecutionAdmission is closed");
            }
            if (!tryAcquireBridge(lease, maxPermits)) {
                return false;
            }
            if (cancellation.isCancelled()) {
                releaseUnderReadLock(lease);
                throw JaException.cancelled(cancellationReason(cancellation, scope));
            }
            activeLeases.put(leaseMapKey(lease), lease);
            if (onRegistered != null) {
                onRegistered.run();
            }
            if (localCounter != null) {
                localCounter.incrementAndGet();
            }
            return true;
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private boolean tryAcquireBridge(ActiveLease lease, int maxPermits) {
        return bridge.tryAcquire(lease.key(), lease.ttlMs(), lease.pexpireMs(), maxPermits, lease.member());
    }

    /** Creates an idempotent permit releasing global quota before narrow quota and wiring eviction. */
    private <K> AdmissionPermit createPermit(
            K scopeKey,
            ActiveLease narrowLease,
            ActiveLease globalLease,
            ConcurrentHashMap<K, AtomicInteger> scopeCounts,
            AtomicInteger localCounter) {
        AtomicBoolean released = new AtomicBoolean(false);
        Runnable reconcileLocal = () -> {
            if (released.compareAndSet(false, true)) {
                activeLeases.remove(leaseMapKey(globalLease), globalLease);
                activeLeases.remove(leaseMapKey(narrowLease), narrowLease);
                decrementCount(scopeCounts, scopeKey);
                decrementFloorZero(localCounter);
            }
        };
        narrowLease.onEvicted(reconcileLocal);
        globalLease.onEvicted(reconcileLocal);
        return () -> {
            if (released.compareAndSet(false, true)) {
                try {
                    releasePermitLease(globalLease);
                } finally {
                    try {
                        releasePermitLease(narrowLease);
                    } finally {
                        decrementCount(scopeCounts, scopeKey);
                        decrementFloorZero(localCounter);
                    }
                }
            }
        };
    }

    private void releasePermitLease(ActiveLease lease) {
        lifecycleLock.readLock().lock();
        try {
            if (!closed.get()) {
                releaseUnderReadLock(lease);
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /** Caller must already hold {@code lifecycleLock.readLock()} with {@code !closed.get()}. */
    private void releaseUnderReadLock(ActiveLease lease) {
        activeLeases.remove(leaseMapKey(lease));
        try {
            bridge.release(lease.key(), lease.member());
        } catch (RuntimeException failure) {
            LOGGER.warn("Failed releasing Redis admission permit: {}", safeReason(failure));
        }
    }

    private String newMemberId() {
        return nodeId + ":" + UUID.randomUUID();
    }

    private static String leaseMapKey(ActiveLease lease) {
        return lease.key() + "\0" + lease.member();
    }

    private static <K> void incrementCount(ConcurrentHashMap<K, AtomicInteger> counts, K key) {
        counts.compute(key, (ignored, existing) -> {
            AtomicInteger counter = existing != null ? existing : new AtomicInteger(0);
            counter.incrementAndGet();
            return counter;
        });
    }

    private static <K> void decrementCount(ConcurrentHashMap<K, AtomicInteger> counts, K key) {
        counts.computeIfPresent(key, (ignored, existing) ->
                existing.decrementAndGet() <= 0 ? null : existing);
    }

    private static void decrementFloorZero(AtomicInteger counter) {
        counter.updateAndGet(current -> current > 0 ? current - 1 : 0);
    }

    private void recordAdmissionWaitQuietly(Duration waitDuration, boolean admitted) {
        try {
            operationalMetrics.recordAdmissionWait(waitDuration, admitted);
        } catch (RuntimeException error) {
            LOGGER.warn("OperationalMetrics.recordAdmissionWait failed: {}", safeReason(error));
        }
    }

    private static void validateTenantId(String tenantId) {
        requireNonBlank(tenantId, "tenantId");
    }

    private static String requireNonBlank(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName);
        if (value.isBlank()) {
            throw JaException.invalidArgument(fieldName + " cannot be blank");
        }
        return value;
    }

    private static long computeDeadlineNanos(Duration timeout) {
        long timeoutNanos;
        try {
            timeoutNanos = timeout.toNanos();
        } catch (ArithmeticException overflow) {
            timeoutNanos = Long.MAX_VALUE / 2L;
        }
        return System.nanoTime() + Math.max(0L, timeoutNanos);
    }

    private static long saturatingAdd(long a, long b) {
        return b > 0L && a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
    }

    private static String cancellationReason(CancellationToken cancellation, String scope) {
        String reason = cancellation.reason();
        return reason == null || reason.isBlank()
                ? "Cancelled while waiting for " + scope + " admission permit"
                : reason;
    }

    private static String defaultNodeId() {
        return "node-" + UUID.randomUUID();
    }

    private static String safeReason(Throwable failure) {
        String message = failure.getMessage();
        return message == null || message.isBlank()
                ? failure.getClass().getSimpleName()
                : failure.getClass().getSimpleName() + ": " + message;
    }

    /** Tracked active Redis lease carrying an optional idempotent eviction callback. */
    private static final class ActiveLease {
        private final String key;
        private final String member;
        private final long ttlMs;
        private final long pexpireMs;
        private volatile Runnable onEvicted;

        private ActiveLease(String key, String member, long ttlMs, long pexpireMs) {
            this.key = key;
            this.member = member;
            this.ttlMs = ttlMs;
            this.pexpireMs = pexpireMs;
        }

        private String key() {
            return key;
        }

        private String member() {
            return member;
        }

        private long ttlMs() {
            return ttlMs;
        }

        private long pexpireMs() {
            return pexpireMs;
        }

        private void onEvicted(Runnable callback) {
            this.onEvicted = callback;
        }

        private void evict() {
            Runnable callback = this.onEvicted;
            if (callback != null) {
                callback.run();
            }
        }
    }
}
