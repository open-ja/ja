/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission.AdmissionPermit;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.redis.internal.RedisAdmissionBridge;
import io.github.kongweiguang.ja.redis.internal.RedisKeyLayout;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.Test;

/**
 * Offline unit tests for {@link RedisExecutionAdmission} over an in-memory TTL-pruned ZSET store
 * enforcing post-close failure semantics to verify lifecycle lock fencing.
 *
 * @author kongweiguang
 */
class RedisExecutionAdmissionTest {

    @Test
    void enforcesTenantAndGlobalRunLimitsAcrossNodesWithoutLeakingGlobalPermits() {
        AtomicLong clock = new AtomicLong(1_000L);
        FakeRedisAdmissionBridge store = new FakeRedisAdmissionBridge(clock::get);
        RedisOptions options = RedisOptions.builder()
                .permitTtl(Duration.ofSeconds(10L))
                .build();
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                2, 1, 2, 3, Duration.ofMillis(80L));

        try (RedisExecutionAdmission nodeA =
                        new RedisExecutionAdmission(store, options, policy, null, "node-a");
                RedisExecutionAdmission nodeB =
                        new RedisExecutionAdmission(store, options, policy, null, "node-b")) {
            AdmissionPermit permitA1 = nodeA.acquireRun("t1", null);
            assertEquals(1, nodeA.activeGlobalRuns());
            assertEquals(1, nodeA.activeTenantSlots());

            // Tenant t1 is saturated; nodeB must reject without consuming global capacity.
            assertTrue(nodeB.tryAcquireRun("t1").isEmpty());
            assertEquals(1, nodeB.activeGlobalRuns());
            assertEquals(0, nodeB.activeTenantSlots());

            // Tenant t2 still gets the remaining global permit.
            AdmissionPermit permitB2 = nodeB.acquireRun("t2", null);
            assertEquals(2, nodeA.activeGlobalRuns());

            // Global is now full, so tenant t3 must not leak its tenant permit on failure.
            assertTrue(nodeA.tryAcquireRun("t3").isEmpty());
            assertEquals(0, store.count(RedisKeyLayout.tenantRunsKey("ja", "t3")));
            assertEquals(1, nodeA.activeTenantSlots());

            permitA1.close();
            permitA1.close();
            assertEquals(1, nodeA.activeGlobalRuns());
            assertEquals(0, nodeA.activeTenantSlots());

            permitB2.close();
            assertEquals(0, nodeA.activeGlobalRuns());
        }
    }

    @Test
    void enforcesPerRunAndGlobalToolLimitsAndReleasesLocalRunTracking() {
        AtomicLong clock = new AtomicLong(5_000L);
        FakeRedisAdmissionBridge store = new FakeRedisAdmissionBridge(clock::get);
        RedisOptions options = RedisOptions.builder().permitTtl(Duration.ofSeconds(10L)).build();
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                4, 4, 1, 2, Duration.ofMillis(60L));
        RunKey run1 = RunKey.of(new SessionKey("t1", "u1", "s1"), "run-1");
        RunKey run2 = RunKey.of(new SessionKey("t1", "u1", "s2"), "run-2");

        try (RedisExecutionAdmission admission =
                new RedisExecutionAdmission(store, options, policy, null, "node-a")) {
            AdmissionPermit t1 = admission.acquireTool(run1, null);
            assertEquals(1, admission.activeGlobalTools());

            JaException perRunTimeout = assertThrows(
                    JaException.class, () -> admission.acquireTool(run1, null));
            assertEquals(JaErrorCode.EXECUTION_REJECTED, perRunTimeout.errorCode());
            assertEquals(1, admission.activeGlobalTools());

            AdmissionPermit t2 = admission.acquireTool(run2, null);
            assertEquals(2, admission.activeGlobalTools());

            JaException budgetExceeded = assertThrows(
                    JaException.class,
                    () -> admission.acquireTool(run1, null, Duration.ZERO));
            assertEquals(JaErrorCode.BUDGET_EXCEEDED, budgetExceeded.errorCode());

            t1.close();
            t2.close();
            admission.releaseRun(run1);
            admission.releaseRun(run2);
            assertEquals(0, admission.activeGlobalTools());
        }
    }

    @Test
    void reclaimsExpiredZombiePermitsAndRenewalRejectsExpiredEntries() {
        AtomicLong clock = new AtomicLong(10_000L);
        FakeRedisAdmissionBridge store = new FakeRedisAdmissionBridge(clock::get);
        RedisOptions options = RedisOptions.builder()
                .permitTtl(Duration.ofSeconds(10L))
                .permitRenewInterval(Duration.ofSeconds(5L))
                .build();
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                1, 1, 1, 1, Duration.ofMillis(50L));

        // Simulate a crashed node holding a stale ZSET entry directly in Redis.
        String globalRuns = RedisKeyLayout.globalRunsKey("ja");
        assertTrue(store.tryAcquire(globalRuns, 10_000L, 15_000L, 1, "crashed-node:dead-1"));
        clock.set(19_999L);
        assertEquals(1, store.count(globalRuns));

        // Simulate a crashed-node permit that has already expired: renew must not resurrect it.
        clock.set(20_000L);
        assertFalse(store.renew(globalRuns, 10_000L, 15_000L, "crashed-node:dead-1"));
        assertEquals(0, store.count(globalRuns));

        try (RedisExecutionAdmission node =
                new RedisExecutionAdmission(store, options, policy, null, "node-live")) {
            Optional<AdmissionPermit> acquired = node.tryAcquireRun("t1");
            assertTrue(acquired.isPresent());

            // Advance partway through TTL, renew, then advance past original expiry.
            clock.set(26_000L);
            node.renewActiveLeases();
            clock.set(32_000L);
            assertEquals(1, node.activeGlobalRuns());

            // Once expired past renewed deadline, renewal must fail instead of resurrecting.
            clock.set(36_001L);
            node.renewActiveLeases();
            assertEquals(0, node.activeGlobalRuns());

            acquired.get().close();
            assertEquals(0, node.activeGlobalRuns());
        }
    }

    @Test
    void mapsCancellationPolicyTimeoutAndCallerBudgetAndRecordsMetrics() {
        AtomicLong clock = new AtomicLong(1_000L);
        FakeRedisAdmissionBridge store = new FakeRedisAdmissionBridge(clock::get);
        AtomicInteger admittedCount = new AtomicInteger();
        AtomicInteger rejectedCount = new AtomicInteger();
        OperationalMetrics metrics = new OperationalMetrics() {
            @Override
            public void recordAdmissionWait(Duration waitDuration, boolean admitted) {
                if (admitted) {
                    admittedCount.incrementAndGet();
                } else {
                    rejectedCount.incrementAndGet();
                }
            }
        };
        RedisOptions options = RedisOptions.builder().permitTtl(Duration.ofSeconds(30L)).build();
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                1, 1, 1, 1, Duration.ofMillis(80L));

        try (RedisExecutionAdmission admission =
                new RedisExecutionAdmission(store, options, policy, metrics, "node-a")) {
            AdmissionPermit held = admission.acquireRun("t1", null);

            CancellationToken cancelled = cancelledToken("user aborted");
            JaException cancelError = assertThrows(
                    JaException.class, () -> admission.acquireRun("t1", cancelled));
            assertEquals(JaErrorCode.CANCELLED, cancelError.errorCode());
            assertEquals("user aborted", cancelError.getMessage());

            JaException budgetError = assertThrows(
                    JaException.class,
                    () -> admission.acquireRun("t1", null, Duration.ofMillis(20L)));
            assertEquals(JaErrorCode.BUDGET_EXCEEDED, budgetError.errorCode());

            // Equal caller budget and policy timeout must consistently classify as BUDGET_EXCEEDED.
            JaException equalBudgetError = assertThrows(
                    JaException.class,
                    () -> admission.acquireRun("t1", null, policy.acquireTimeout()));
            assertEquals(JaErrorCode.BUDGET_EXCEEDED, equalBudgetError.errorCode());

            JaException timeoutError = assertThrows(
                    JaException.class, () -> admission.acquireRun("t1", null));
            assertEquals(JaErrorCode.EXECUTION_REJECTED, timeoutError.errorCode());

            held.close();
            assertEquals(1, admittedCount.get());
            assertEquals(4, rejectedCount.get());
        }
    }

    @Test
    void closeReleasesStillActivePermitsAndReturnsZeroGlobalCounts() {
        AtomicLong clock = new AtomicLong(1_000L);
        FakeRedisAdmissionBridge owned = new FakeRedisAdmissionBridge(clock::get);
        RedisOptions options = RedisOptions.defaults();
        ExecutionAdmissionPolicy policy = ExecutionAdmissionPolicy.defaults();

        RedisExecutionAdmission admission =
                new RedisExecutionAdmission(owned, options, policy, null, "node-a");
        admission.acquireRun("t1", null);
        assertEquals(1, admission.activeGlobalRuns());

        admission.close();
        admission.close();
        assertTrue(owned.closed.get());
        assertEquals(0, admission.activeGlobalRuns());
        assertEquals(0, admission.activeGlobalTools());
        assertEquals(0, owned.remainingEntryCount());
    }

    @Test
    void tracksLocalActiveCountsIndependentlyOfGlobalAndResetsOnClose() {
        AtomicLong clock = new AtomicLong(2_000L);
        FakeRedisAdmissionBridge store = new FakeRedisAdmissionBridge(clock::get);
        RedisOptions options = RedisOptions.builder().permitTtl(Duration.ofSeconds(10L)).build();
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                4, 4, 4, 4, Duration.ofMillis(80L));
        RunKey runA = RunKey.of(new SessionKey("t1", "u1", "s-a"), "run-a");
        RunKey runB = RunKey.of(new SessionKey("t2", "u2", "s-b"), "run-b");

        RedisExecutionAdmission nodeA =
                new RedisExecutionAdmission(store, options, policy, null, "node-a");
        RedisExecutionAdmission nodeB =
                new RedisExecutionAdmission(store, options, policy, null, "node-b");
        AdmissionPermit runPermitB = nodeB.acquireRun("t2", null);
        assertEquals(1, nodeA.activeGlobalRuns());
        assertEquals(0, nodeA.activeLocalRuns());
        assertEquals(1, nodeB.activeLocalRuns());

        AdmissionPermit toolPermitB = nodeB.acquireTool(runB, null);
        assertEquals(1, nodeA.activeGlobalTools());
        assertEquals(0, nodeA.activeLocalTools());
        assertEquals(1, nodeB.activeLocalTools());

        AdmissionPermit runPermitA = nodeA.acquireRun("t1", null);
        AdmissionPermit toolPermitA = nodeA.acquireTool(runA, null);
        assertEquals(1, nodeA.activeLocalRuns());
        assertEquals(2, nodeA.activeGlobalRuns());
        assertEquals(1, nodeA.activeLocalTools());
        assertEquals(2, nodeA.activeGlobalTools());

        runPermitA.close();
        toolPermitA.close();
        assertEquals(0, nodeA.activeLocalRuns());
        assertEquals(0, nodeA.activeLocalTools());
        assertEquals(1, nodeA.activeGlobalRuns());
        assertEquals(1, nodeA.activeGlobalTools());

        // Re-acquire on nodeA and verify close() clears nodeA local counts without touching nodeB.
        nodeA.acquireRun("t1", null);
        nodeA.acquireTool(runA, null);
        assertEquals(1, nodeA.activeLocalRuns());
        assertEquals(1, nodeA.activeLocalTools());

        // Reopen a fresh store view check after closing nodeA with a non-closing wrapper for nodeB.
        store.ignoreClose = true;
        nodeA.close();
        store.ignoreClose = false;
        assertEquals(0, nodeA.activeLocalRuns());
        assertEquals(0, nodeA.activeLocalTools());
        assertEquals(0, nodeA.activeGlobalRuns());
        assertEquals(0, nodeA.activeGlobalTools());
        assertEquals(1, nodeB.activeGlobalRuns());
        assertEquals(1, nodeB.activeGlobalTools());

        runPermitB.close();
        toolPermitB.close();
        assertEquals(0, nodeB.activeLocalRuns());
        assertEquals(0, nodeB.activeLocalTools());
        nodeB.close();
    }

    @Test
    void closeFencesConcurrentAcquireAndNeverCallsClosedPool() throws Exception {
        RedisOptions options = RedisOptions.builder().permitTtl(Duration.ofSeconds(10L)).build();
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                4, 4, 4, 4, Duration.ofMillis(120L));
        AtomicLong clock = new AtomicLong(3_000L);

        // Concurrent close() starting right after tenant permit is acquired must wait for the
        // read lock, release the tenant lease, close the bridge cleanly, and never trigger
        // "Pool not open" on the racing acquireRun or its catch cleanup.
        {
            FakeRedisAdmissionBridge store = new FakeRedisAdmissionBridge(clock::get);
            AtomicReference<RedisExecutionAdmission> ref = new AtomicReference<>();
            CountDownLatch closeStarted = new CountDownLatch(1);
            CountDownLatch closeFinished = new CountDownLatch(1);
            AtomicBoolean triggered = new AtomicBoolean();
            RedisAdmissionBridge racing = new DelegatingBridge(store) {
                @Override
                public boolean tryAcquire(
                        String key, long ttlMs, long pexpireMs, int maxPermits, String member) {
                    boolean acquired = super.tryAcquire(key, ttlMs, pexpireMs, maxPermits, member);
                    if (acquired
                            && key.equals(RedisKeyLayout.tenantRunsKey("ja", "t1"))
                            && triggered.compareAndSet(false, true)) {
                        Thread.ofPlatform().daemon(true).start(() -> {
                            closeStarted.countDown();
                            ref.get().close();
                            closeFinished.countDown();
                        });
                        try {
                            assertTrue(closeStarted.await(2L, TimeUnit.SECONDS));
                            // Give closer a chance to enter close() and block on writeLock().
                            TimeUnit.MILLISECONDS.sleep(20L);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return acquired;
                }
            };
            RedisExecutionAdmission admission =
                    new RedisExecutionAdmission(racing, options, policy, null, "node-race");
            ref.set(admission);

            // acquireRun finishes its tenant registration, releases readLock, then close() runs.
            // Depending on scheduling, either acquireRun observes closed on global attempt or
            // gets admitted before close() drains it; neither path may throw IllegalStateException.
            try {
                AdmissionPermit permit = admission.acquireRun("t1", null);
                permit.close();
            } catch (JaException rejected) {
                assertEquals(JaErrorCode.EXECUTION_REJECTED, rejected.errorCode());
            }
            assertTrue(closeFinished.await(2L, TimeUnit.SECONDS));
            assertTrue(store.closed.get());
            assertEquals(0, admission.activeLocalRuns());
            assertEquals(0, admission.activeTenantSlots());
            assertEquals(0, admission.activeGlobalRuns());
            assertEquals(0, store.remainingEntryCount());
        }
    }

    private static CancellationToken cancelledToken(String reason) {
        AtomicBoolean cancelled = new AtomicBoolean(true);
        return new CancellationToken() {
            @Override
            public boolean isCancelled() {
                return cancelled.get();
            }

            @Override
            public String reason() {
                return reason;
            }

            @Override
            public AutoCloseable onCancel(Runnable callback) {
                callback.run();
                return () -> {
                    // Nothing to unregister in test stub.
                };
            }
        };
    }

    private abstract static class DelegatingBridge implements RedisAdmissionBridge {
        private final RedisAdmissionBridge delegate;

        private DelegatingBridge(RedisAdmissionBridge delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean tryAcquire(
                String key, long ttlMs, long pexpireMs, int maxPermits, String member) {
            return delegate.tryAcquire(key, ttlMs, pexpireMs, maxPermits, member);
        }

        @Override
        public boolean renew(String key, long ttlMs, long pexpireMs, String member) {
            return delegate.renew(key, ttlMs, pexpireMs, member);
        }

        @Override
        public void release(String key, String member) {
            delegate.release(key, member);
        }

        @Override
        public int count(String key) {
            return delegate.count(key);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    private static final class FakeRedisAdmissionBridge implements RedisAdmissionBridge {
        private final LongSupplier clockMs;
        private final Map<String, Map<String, Long>> zsets = new HashMap<>();
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private volatile boolean ignoreClose;

        private FakeRedisAdmissionBridge(LongSupplier clockMs) {
            this.clockMs = clockMs;
        }

        @Override
        public synchronized boolean tryAcquire(
                String key, long ttlMs, long pexpireMs, int maxPermits, String member) {
            ensureOpen();
            long nowMs = clockMs.getAsLong();
            Map<String, Long> set = zsets.computeIfAbsent(key, ignored -> new HashMap<>());
            prune(set, nowMs);
            if (set.size() >= maxPermits) {
                return false;
            }
            set.put(member, nowMs + ttlMs);
            return true;
        }

        @Override
        public synchronized boolean renew(
                String key, long ttlMs, long pexpireMs, String member) {
            ensureOpen();
            long nowMs = clockMs.getAsLong();
            Map<String, Long> set = zsets.get(key);
            if (set == null) {
                return false;
            }
            Long existingScore = set.get(member);
            if (existingScore == null || existingScore <= nowMs) {
                return false;
            }
            set.put(member, nowMs + ttlMs);
            return true;
        }

        @Override
        public synchronized void release(String key, String member) {
            ensureOpen();
            Map<String, Long> set = zsets.get(key);
            if (set != null) {
                set.remove(member);
                if (set.isEmpty()) {
                    zsets.remove(key);
                }
            }
        }

        @Override
        public synchronized int count(String key) {
            ensureOpen();
            Map<String, Long> set = zsets.get(key);
            if (set == null) {
                return 0;
            }
            prune(set, clockMs.getAsLong());
            if (set.isEmpty()) {
                zsets.remove(key);
                return 0;
            }
            return set.size();
        }

        @Override
        public synchronized void close() {
            if (!ignoreClose) {
                closed.set(true);
            }
        }

        private synchronized int remainingEntryCount() {
            return zsets.values().stream().mapToInt(Map::size).sum();
        }

        private void ensureOpen() {
            if (closed.get()) {
                throw new IllegalStateException("Pool not open");
            }
        }

        private static void prune(Map<String, Long> set, long nowMs) {
            set.entrySet().removeIf(entry -> entry.getValue() <= nowMs);
        }
    }
}
