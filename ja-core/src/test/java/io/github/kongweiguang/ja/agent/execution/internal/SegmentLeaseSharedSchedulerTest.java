/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Verifies that multiple {@link SegmentLease} instances can share one
 * {@link ScheduledThreadPoolExecutor} without closing one another or shutting down the pool.
 *
 * @author kongweiguang
 */
class SegmentLeaseSharedSchedulerTest {

    @Test
    void closingOneLeaseOnSharedSchedulerLeavesSiblingRenewingAndPoolActive() throws Exception {
        Clock clock = Clock.systemUTC();
        InMemoryAgentStore backing = new InMemoryAgentStore(clock);
        Map<RunKey, AtomicInteger> renewCounts = new ConcurrentHashMap<>();
        RunExecutionStore countingStore = (RunExecutionStore) Proxy.newProxyInstance(
                RunExecutionStore.class.getClassLoader(),
                new Class<?>[] {RunExecutionStore.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("toString".equals(name) && (args == null || args.length == 0)) {
                        return "CountingRunExecutionStore";
                    }
                    if ("hashCode".equals(name) && (args == null || args.length == 0)) {
                        return System.identityHashCode(proxy);
                    }
                    if ("equals".equals(name) && args != null && args.length == 1) {
                        return proxy == args[0];
                    }
                    try {
                        Object result = method.invoke(backing, args);
                        if ("renew".equals(name)
                                && args != null
                                && args.length >= 1
                                && args[0] instanceof RunKey key
                                && result instanceof RenewResult renewResult
                                && renewResult.isOwned()) {
                            renewCounts.computeIfAbsent(key, ignored -> new AtomicInteger())
                                    .incrementAndGet();
                        }
                        return result;
                    } catch (InvocationTargetException wrapped) {
                        throw wrapped.getCause();
                    }
                });

        RunKey runA = startRun(backing, clock, "s-shared-a", "r-shared-a");
        RunKey runB = startRun(backing, clock, "s-shared-b", "r-shared-b");
        ExecutionFence fenceA = backing.findRun(runA).orElseThrow().fence();
        ExecutionFence fenceB = backing.findRun(runB).orElseThrow().fence();

        ScheduledThreadPoolExecutor sharedScheduler = new ScheduledThreadPoolExecutor(
                2,
                Thread.ofPlatform().daemon(true).name("ja-lease-test-shared-", 0L).factory());
        sharedScheduler.setRemoveOnCancelPolicy(true);
        try {
            SegmentLease leaseA = SegmentLease.create(
                    countingStore,
                    runA,
                    fenceA,
                    Duration.ofMillis(120L),
                    clock,
                    () -> {
                        // Fence loss not expected in this test.
                    },
                    intent -> {
                        // Cancel not expected in this test.
                    },
                    OperationalMetrics.noop(),
                    sharedScheduler);
            SegmentLease leaseB = SegmentLease.create(
                    countingStore,
                    runB,
                    fenceB,
                    Duration.ofMillis(120L),
                    clock,
                    () -> {
                        // Fence loss not expected in this test.
                    },
                    intent -> {
                        // Cancel not expected in this test.
                    },
                    OperationalMetrics.noop(),
                    sharedScheduler);
            try {
                leaseA.start();
                leaseB.start();

                awaitCountAtLeast(renewCounts, runA, 2);
                awaitCountAtLeast(renewCounts, runB, 2);

                leaseA.close();
                // Allow any tick already executing concurrently with cancel(false) to finish.
                Thread.sleep(60L);
                int settledA = countFor(renewCounts, runA);
                int baselineB = countFor(renewCounts, runB);

                assertFalse(sharedScheduler.isShutdown());
                assertFalse(sharedScheduler.isTerminated());

                awaitCountAtLeast(renewCounts, runB, baselineB + 2);

                assertEquals(settledA, countFor(renewCounts, runA));
                assertFalse(sharedScheduler.isShutdown());
            } finally {
                leaseA.close();
                leaseB.close();
            }
            assertFalse(sharedScheduler.isShutdown());
        } finally {
            sharedScheduler.shutdownNow();
            sharedScheduler.awaitTermination(2L, TimeUnit.SECONDS);
        }
    }

    /** Starts one active run with a live initial fence on the backing store. */
    private static RunKey startRun(
            InMemoryAgentStore store, Clock clock, String sessionId, String runId) {
        Instant now = clock.instant();
        SessionKey sessionKey = new SessionKey("t-shared", "u-shared", sessionId);
        store.create(sessionKey, "shared scheduler test", Map.of());
        RunKey runKey = RunKey.of(sessionKey, runId);
        ModelRef model = ModelRef.mock("m");
        RunProfile profile = RunProfile.defaults("p", model);
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(
                profile, "1.0", RunFingerprints.profile(profile), sessionKey);
        ExecutionFence fence = new ExecutionFence("node-a", 0L, now.plusSeconds(30L));
        StoredRun run = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence,
                null, null, snapshot, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, now, now, null);
        RunCheckpoint checkpoint = new RunCheckpoint(
                runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, null, null, null, snapshot,
                TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        store.start(new StartRunCommand(
                sessionKey, 0L, null, EntryBatch.of(List.of()), run, checkpoint,
                "op-" + runId, "fp-" + runId, fence, List.of()));
        return runKey;
    }

    /** Returns the recorded renewal count for {@code runKey}, defaulting to zero. */
    private static int countFor(Map<RunKey, AtomicInteger> counts, RunKey runKey) {
        AtomicInteger counter = counts.get(runKey);
        return counter == null ? 0 : counter.get();
    }

    /** Waits up to 3 seconds for {@code runKey} to observe at least {@code target} renewals. */
    private static void awaitCountAtLeast(
            Map<RunKey, AtomicInteger> counts, RunKey runKey, int target)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(3L);
        while (countFor(counts, runKey) < target && System.nanoTime() < deadlineNanos) {
            Thread.sleep(15L);
        }
        assertTrue(
                countFor(counts, runKey) >= target,
                "Expected at least " + target + " renewals for " + runKey.runId()
                        + " but observed " + countFor(counts, runKey));
    }
}
