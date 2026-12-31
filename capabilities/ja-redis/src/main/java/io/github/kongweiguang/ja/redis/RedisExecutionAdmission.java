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
 * A single daemon scheduler renews active leases so crashed nodes expire automatically without
 * leaking cluster-wide permits. A {@link ReentrantReadWriteLock} fences {@link #close()} against
 * in-flight bridge operations so owned pools cannot be closed mid-call.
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

    /**
     * Creates a distributed admission controller owning its internally created {@link JedisPool}.
     *
     * @param options validated Redis connection, prefix, and lease settings
     * @param policy concurrency limits and wait timeout
     */
    public RedisExecutionAdmission(RedisOptions options, ExecutionAdmissionPolicy policy) {
        this(options, policy, OperationalMetrics.noop());
    }

    /**
     * Creates a distributed admission controller owning its internally created {@link JedisPool}
     * and reporting admission wait metrics.
     *
     * @param options validated Redis connection, prefix, and lease settings
     * @param policy concurrency limits and wait timeout
     * @param operationalMetrics optional metrics sink; {@code null} falls back to no-op
     */
    public RedisExecutionAdmission(
            RedisOptions options,
            ExecutionAdmissionPolicy policy,
            OperationalMetrics operationalMetrics) {
        this(
                new JedisAdmissionBridge(
                        Objects.requireNonNull(options, "options").createPool(),
                        true),
                options,
                policy,
                operationalMetrics,
                defaultNodeId());
    }

    /**
     * Creates a distributed admission controller sharing a caller-owned {@link JedisPool}.
     *
     * @param jedisPool caller-managed Jedis pool (never closed by {@link #close()})
     * @param options validated Redis prefix and lease settings
     * @param policy concurrency limits and wait timeout
     */
    public RedisExecutionAdmission(
            JedisPool jedisPool, RedisOptions options, ExecutionAdmissionPolicy policy) {
        this(jedisPool, options, policy, OperationalMetrics.noop());
    }

    /**
     * Creates a distributed admission controller sharing a caller-owned {@link JedisPool} and
     * reporting admission wait metrics.
     *
     * @param jedisPool caller-managed Jedis pool (never closed by {@link #close()})
     * @param options validated Redis prefix and lease settings
     * @param policy concurrency limits and wait timeout
     * @param operationalMetrics optional metrics sink; {@code null} falls back to no-op
     */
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
        this.operationalMetrics = operationalMetrics == null
                ? OperationalMetrics.noop()
                : operationalMetrics;
        this.nodeId = requireNonBlank(nodeId, "nodeId");
        this.permitTtlMs = Math.max(1L, options.permitTtl().toMillis());
        this.pexpireMs = saturatingAdd(permitTtlMs, PEXPIRE_GRACE_MS);

        long renewIntervalMs = Math.max(1L, options.permitRenewInterval().toMillis());
        this.renewScheduler = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            thread.setName(
                    "ja-redis-admission-renew-"
                            + Integer.toHexString(System.identityHashCode(this)));
            return thread;
        });
        this.renewScheduler.setRemoveOnCancelPolicy(true);
        this.renewScheduler.scheduleAtFixedRate(
                this::renewActiveLeasesSafely,
                renewIntervalMs,
                renewIntervalMs,
                TimeUnit.MILLISECONDS);
    }

    /** Returns the admission policy enforced by this controller. */
    @Override
    public ExecutionAdmissionPolicy policy() {
        return policy;
    }

    /** Acquires both tenant-scoped and global run execution permits. */
    @Override
    public AdmissionPermit acquireRun(String tenantId, CancellationToken cancellation) {
        return acquireRun(tenantId, cancellation, null);
    }

    /**
     * Acquires tenant-scoped and global run permits narrow-scope-first, bounded by the tighter of
     * {@link ExecutionAdmissionPolicy#acquireTimeout()} and {@code maxWait}.
     */
    @Override
    public AdmissionPermit acquireRun(
            String tenantId, CancellationToken cancellation, Duration maxWait) {
        validateTenantId(tenantId);
        if (maxWait != null && (maxWait.isZero() || maxWait.isNegative())) {
            recordAdmissionWaitQuietly(Duration.ZERO, false);
            throw JaException.budgetExceeded(
                    "Budget deadline exceeded while waiting for run admission permit");
        }
        if (closed.get()) {
            recordAdmissionWaitQuietly(Duration.ZERO, false);
            throw JaException.executionRejected("RedisExecutionAdmission is closed");
        }
        CancellationToken token = cancellation == null ? CancellationToken.none() : cancellation;
        Duration policyTimeout = policy.acquireTimeout();
        boolean callerBound = maxWait != null && maxWait.compareTo(policyTimeout) <= 0;
        Duration effectiveTimeout = callerBound ? maxWait : policyTimeout;
        long startNanos = System.nanoTime();
        long deadlineNanos = computeDeadlineNanos(effectiveTimeout);

        String tenantKey = RedisKeyLayout.tenantRunsKey(options.keyPrefix(), tenantId);
        String globalKey = RedisKeyLayout.globalRunsKey(options.keyPrefix());
        String member = newMemberId();
        ActiveLease tenantLease = new ActiveLease(tenantKey, member, permitTtlMs, pexpireMs);
        ActiveLease globalLease = new ActiveLease(globalKey, member, permitTtlMs, pexpireMs);

        boolean tenantAcquired = false;
        boolean admitted = false;
        try {
            acquireLease(
                    tenantLease,
                    policy.maxTenantConcurrentRuns(),
                    token,
                    deadlineNanos,
                    "tenant run",
                    callerBound,
                    false,
                    false,
                    () -> incrementCount(activeTenantCounts, tenantId));
            tenantAcquired = true;

            acquireLease(
                    globalLease,
                    policy.maxGlobalConcurrentRuns(),
                    token,
                    deadlineNanos,
                    "global run",
                    callerBound,
                    true,
                    false,
                    null);
            admitted = true;
        } catch (RuntimeException failure) {
            if (tenantAcquired) {
                releasePermitLease(tenantLease);
                decrementCount(activeTenantCounts, tenantId);
            }
            throw failure;
        } finally {
            recordAdmissionWaitQuietly(
                    Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)), admitted);
        }
        return runPermit(tenantId, tenantLease, globalLease);
    }

    /** Attempts a non-blocking acquisition of tenant-scoped then global run permits. */
    @Override
    public Optional<AdmissionPermit> tryAcquireRun(String tenantId) {
        validateTenantId(tenantId);
        String tenantKey = RedisKeyLayout.tenantRunsKey(options.keyPrefix(), tenantId);
        String globalKey = RedisKeyLayout.globalRunsKey(options.keyPrefix());
        String member = newMemberId();
        ActiveLease tenantLease = new ActiveLease(tenantKey, member, permitTtlMs, pexpireMs);
        ActiveLease globalLease = new ActiveLease(globalKey, member, permitTtlMs, pexpireMs);

        // Hold readLock across both non-blocking steps so close() cannot tear down the bridge
        // between acquiring tenant and global permits.
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                return Optional.empty();
            }
            if (!bridge.tryAcquire(
                    tenantLease.key(),
                    tenantLease.ttlMs(),
                    tenantLease.pexpireMs(),
                    policy.maxTenantConcurrentRuns(),
                    tenantLease.member())) {
                return Optional.empty();
            }
            boolean globalAcquired;
            try {
                globalAcquired = bridge.tryAcquire(
                        globalLease.key(),
                        globalLease.ttlMs(),
                        globalLease.pexpireMs(),
                        policy.maxGlobalConcurrentRuns(),
                        globalLease.member());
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
            return Optional.of(runPermit(tenantId, tenantLease, globalLease));
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /** Acquires both per-run and global tool execution permits. */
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
        CancellationToken token = cancellation == null ? CancellationToken.none() : cancellation;
        Duration timeout = policy.acquireTimeout();
        boolean budgetBound = false;
        if (remainingBudget != null) {
            if (remainingBudget.isZero() || remainingBudget.isNegative()) {
                throw JaException.budgetExceeded("Run deadline exceeded before tool admission");
            }
            if (remainingBudget.compareTo(timeout) <= 0) {
                timeout = remainingBudget;
                budgetBound = true;
            }
        }
        if (closed.get()) {
            throw JaException.executionRejected("RedisExecutionAdmission is closed");
        }
        long deadlineNanos = computeDeadlineNanos(timeout);
        String runKeyName = RedisKeyLayout.runToolsKey(options.keyPrefix(), runKey);
        String globalKey = RedisKeyLayout.globalToolsKey(options.keyPrefix());
        String member = newMemberId();
        ActiveLease runToolLease = new ActiveLease(runKeyName, member, permitTtlMs, pexpireMs);
        ActiveLease globalToolLease = new ActiveLease(globalKey, member, permitTtlMs, pexpireMs);

        boolean runToolAcquired = false;
        try {
            acquireLease(
                    runToolLease,
                    policy.maxConcurrentToolsPerRun(),
                    token,
                    deadlineNanos,
                    "per-run tool",
                    budgetBound,
                    false,
                    false,
                    () -> incrementCount(activeRunToolCounts, runKey));
            runToolAcquired = true;

            acquireLease(
                    globalToolLease,
                    policy.maxGlobalConcurrentTools(),
                    token,
                    deadlineNanos,
                    "global tool",
                    budgetBound,
                    false,
                    true,
                    null);
        } catch (RuntimeException failure) {
            if (runToolAcquired) {
                releasePermitLease(runToolLease);
                decrementCount(activeRunToolCounts, runKey);
            }
            throw failure;
        }
        return toolPermit(runKey, runToolLease, globalToolLease);
    }

    /** Returns the pruned count of active global run permits in Redis, or {@code 0} when closed. */
    @Override
    public int activeGlobalRuns() {
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                return 0;
            }
            return bridge.count(RedisKeyLayout.globalRunsKey(options.keyPrefix()));
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /** Returns the pruned count of active global tool permits in Redis, or {@code 0} when closed. */
    @Override
    public int activeGlobalTools() {
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                return 0;
            }
            return bridge.count(RedisKeyLayout.globalToolsKey(options.keyPrefix()));
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /** Returns the O(1) count of run permits currently held by this JVM node. */
    @Override
    public int activeLocalRuns() {
        return Math.max(0, localActiveRuns.get());
    }

    /** Returns the O(1) count of tool permits currently held by this JVM node. */
    @Override
    public int activeLocalTools() {
        return Math.max(0, localActiveTools.get());
    }

    /** Returns the count of tenant keys currently tracked as holding active run permits locally. */
    @Override
    public int activeTenantSlots() {
        return activeTenantCounts.size();
    }

    /** Clears local per-run tool tracking when a run reaches a terminal state with no holders. */
    @Override
    public void releaseRun(RunKey runKey) {
        if (runKey != null) {
            activeRunToolCounts.computeIfPresent(
                    runKey, (ignored, count) -> count.get() == 0 ? null : count);
        }
    }

    /**
     * Stops renewal, waits for in-flight bridge operations to finish under write lock, best-effort
     * releases still-active permits, and closes owned pools.
     */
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
                    boolean renewed = bridge.renew(
                            lease.key(),
                            lease.ttlMs(),
                            lease.pexpireMs(),
                            lease.member());
                    if (!renewed) {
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
     * Polls Redis with bounded exponential backoff and equal jitter until acquired, cancelled,
     * closed, or deadline expires.
     *
     * <p>The lifecycle read lock is acquired only per Redis attempt and registration, never across
     * {@code sleep()}, so {@link #close()} is never stalled by waiting callers. Equal jitter
     * across {@code [backoff/2, backoff]} (5ms to 80ms cap) prevents synchronized {@code EVALSHA}
     * thundering herds under contention while avoiding zero-length spins.
     */
    private void acquireLease(
            ActiveLease lease,
            int maxPermits,
            CancellationToken cancellation,
            long deadlineNanos,
            String scope,
            boolean budgetBound,
            boolean incrementLocalRun,
            boolean incrementLocalTool,
            Runnable onRegistered) {
        boolean attempted = false;
        long backoffNanos = INITIAL_BACKOFF_NANOS;
        while (true) {
            if (cancellation.isCancelled()) {
                throw JaException.cancelled(cancellationReason(cancellation, scope));
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            // Always attempt at least once for non-budget waits so a cold-JVM or GC pause before
            // the first poll cannot falsely time out an uncontended semaphore; already-expired
            // run budgets still fail fast before acquiring any permit.
            if (remainingNanos <= 0L && (attempted || budgetBound)) {
                throwTimeoutOrClosed(scope, budgetBound);
            }
            attempted = true;
            if (tryAcquireAndRegister(
                    lease,
                    maxPermits,
                    cancellation,
                    scope,
                    incrementLocalRun,
                    incrementLocalTool,
                    onRegistered)) {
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
                        "Interrupted while waiting for " + scope + " admission permit",
                        interrupted);
            }
        }
    }

    /**
     * Computes an equal-jittered sleep duration in {@code [backoff/2, backoff]} clamped to
     * {@code remainingNanos} so contending callers disperse Redis polls without oversleeping.
     */
    static long computeBackoffSleepNanos(long backoffNanos, long remainingNanos) {
        if (remainingNanos <= 0L) {
            return 0L;
        }
        long bounded = Math.min(Math.max(1L, backoffNanos), MAX_BACKOFF_NANOS);
        long half = bounded / 2L;
        if (half == 0L) {
            return Math.min(remainingNanos, bounded);
        }
        long jitter = ThreadLocalRandom.current().nextLong(bounded - half + 1L);
        return Math.min(remainingNanos, half + jitter);
    }

    /** Throws the appropriate closed, budget-exceeded, or admission-timeout error. */
    private void throwTimeoutOrClosed(String scope, boolean budgetBound) {
        if (closed.get()) {
            throw JaException.executionRejected("RedisExecutionAdmission is closed");
        }
        if (budgetBound) {
            throw JaException.budgetExceeded(
                    "Budget deadline exceeded while waiting for " + scope + " admission permit");
        }
        throw JaException.executionRejected(
                "Timed out waiting for " + scope + " admission permit");
    }

    private boolean tryAcquireAndRegister(
            ActiveLease lease,
            int maxPermits,
            CancellationToken cancellation,
            String scope,
            boolean incrementLocalRun,
            boolean incrementLocalTool,
            Runnable onRegistered) {
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                throw JaException.executionRejected("RedisExecutionAdmission is closed");
            }
            if (!bridge.tryAcquire(
                    lease.key(), lease.ttlMs(), lease.pexpireMs(), maxPermits, lease.member())) {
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
            if (incrementLocalRun) {
                localActiveRuns.incrementAndGet();
            }
            if (incrementLocalTool) {
                localActiveTools.incrementAndGet();
            }
            return true;
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /** Creates an idempotent permit releasing global run quota before tenant quota. */
    private AdmissionPermit runPermit(
            String tenantId, ActiveLease tenantLease, ActiveLease globalLease) {
        AtomicBoolean released = new AtomicBoolean(false);
        Runnable reconcileLocal = () -> {
            if (released.compareAndSet(false, true)) {
                activeLeases.remove(leaseMapKey(globalLease), globalLease);
                activeLeases.remove(leaseMapKey(tenantLease), tenantLease);
                decrementCount(activeTenantCounts, tenantId);
                decrementFloorZero(localActiveRuns);
            }
        };
        tenantLease.onEvicted(reconcileLocal);
        globalLease.onEvicted(reconcileLocal);
        return () -> {
            if (released.compareAndSet(false, true)) {
                try {
                    releasePermitLease(globalLease);
                } finally {
                    try {
                        releasePermitLease(tenantLease);
                    } finally {
                        decrementCount(activeTenantCounts, tenantId);
                        decrementFloorZero(localActiveRuns);
                    }
                }
            }
        };
    }

    /** Creates an idempotent permit releasing global tool quota before per-run quota. */
    private AdmissionPermit toolPermit(
            RunKey runKey, ActiveLease runToolLease, ActiveLease globalToolLease) {
        AtomicBoolean released = new AtomicBoolean(false);
        Runnable reconcileLocal = () -> {
            if (released.compareAndSet(false, true)) {
                activeLeases.remove(leaseMapKey(globalToolLease), globalToolLease);
                activeLeases.remove(leaseMapKey(runToolLease), runToolLease);
                decrementCount(activeRunToolCounts, runKey);
                decrementFloorZero(localActiveTools);
            }
        };
        runToolLease.onEvicted(reconcileLocal);
        globalToolLease.onEvicted(reconcileLocal);
        return () -> {
            if (released.compareAndSet(false, true)) {
                try {
                    releasePermitLease(globalToolLease);
                } finally {
                    try {
                        releasePermitLease(runToolLease);
                    } finally {
                        decrementCount(activeRunToolCounts, runKey);
                        decrementFloorZero(localActiveTools);
                    }
                }
            }
        };
    }

    private void releasePermitLease(ActiveLease lease) {
        lifecycleLock.readLock().lock();
        try {
            if (closed.get()) {
                return;
            }
            releaseUnderReadLock(lease);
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
        Objects.requireNonNull(tenantId, "tenantId");
        if (tenantId.isBlank()) {
            throw JaException.invalidArgument("tenantId cannot be blank");
        }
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
        if (b > 0L && a > Long.MAX_VALUE - b) {
            return Long.MAX_VALUE;
        }
        return a + b;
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
