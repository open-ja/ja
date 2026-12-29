/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission.AdmissionPermit;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.redis.internal.RedisKeyLayout;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

/**
 * External Redis integration tests verifying {@code EVALSHA} + server {@code TIME} Lua execution,
 * lease renewal/expiry, Pub/Sub resubscribe reconciliation, and shared {@link JedisPool} safety.
 *
 * <p>Skipped automatically unless {@code -Dja.redis.it.uri} or {@code JA_REDIS_IT_URI} is set.
 *
 * @author kongweiguang
 */
class ExternalRedisIT {
    private String keyPrefix;
    private RedisOptions options;
    private JedisPool pool;

    @BeforeEach
    void setUp() {
        String rawUri = resolveRedisUri();
        Assumptions.assumeTrue(
                rawUri != null,
                "Skipping ExternalRedisIT: ja.redis.it.uri / JA_REDIS_IT_URI is not configured");
        keyPrefix = "ja-it-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        options = RedisOptions.builder()
                .uri(URI.create(rawUri))
                .keyPrefix(keyPrefix)
                .permitTtl(Duration.ofMillis(600L))
                .permitRenewInterval(Duration.ofMillis(200L))
                .maxTotalConnections(8)
                .build();
        pool = options.createPool();
    }

    @AfterEach
    void tearDown() {
        if (pool == null) {
            return;
        }
        try (Jedis jedis = pool.getResource()) {
            ScanParams scanParams = new ScanParams().match(keyPrefix + ":*").count(100);
            String cursor = ScanParams.SCAN_POINTER_START;
            do {
                ScanResult<String> result = jedis.scan(cursor, scanParams);
                List<String> keys = result.getResult();
                if (!keys.isEmpty()) {
                    jedis.del(keys.toArray(String[]::new));
                }
                cursor = result.getCursor();
            } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
        } finally {
            pool.close();
            pool = null;
        }
    }

    @Test
    void admissionEnforcesLimitsRenewalExpiryAndCloseUnderConcurrency() throws Exception {
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                2, 1, 2, 3, Duration.ofMillis(200L));

        try (RedisExecutionAdmission nodeA = new RedisExecutionAdmission(pool, options, policy);
                RedisExecutionAdmission nodeB = new RedisExecutionAdmission(pool, options, policy)) {
            AdmissionPermit permitA1 = nodeA.acquireRun("t1", null);
            assertEquals(1, nodeA.activeLocalRuns());
            assertEquals(0, nodeB.activeLocalRuns());
            assertEquals(1, nodeA.activeGlobalRuns());
            assertEquals(1, nodeB.activeGlobalRuns());

            // Tenant limit blocks nodeB without consuming global capacity.
            assertTrue(nodeB.tryAcquireRun("t1").isEmpty());
            assertEquals(1, nodeB.activeGlobalRuns());

            // Wait past initial 600ms TTL: background renewal must keep permitA1 alive.
            TimeUnit.MILLISECONDS.sleep(900L);
            assertEquals(1, nodeA.activeGlobalRuns());

            // Seed a stale expired permit directly in Redis and verify Lua TIME prunes it.
            String globalRunsKey = RedisKeyLayout.globalRunsKey(keyPrefix);
            try (Jedis jedis = pool.getResource()) {
                jedis.zadd(globalRunsKey, 1_000.0, "stale-zombie:dead");
            }
            assertEquals(1, nodeA.activeGlobalRuns());

            AdmissionPermit permitB2 = nodeB.acquireRun("t2", null);
            assertEquals(2, nodeA.activeGlobalRuns());
            assertTrue(nodeA.tryAcquireRun("t3").isEmpty());

            permitA1.close();
            permitB2.close();
            assertEquals(0, nodeA.activeGlobalRuns());
        }

        // Verify close() under concurrent acquire/release releases remaining permits cleanly.
        ExecutionAdmissionPolicy concurrentPolicy = new ExecutionAdmissionPolicy(
                8, 8, 8, 8, Duration.ofMillis(100L));
        RedisExecutionAdmission target =
                new RedisExecutionAdmission(pool, options, concurrentPolicy);
        AtomicBoolean stop = new AtomicBoolean(false);
        List<Throwable> unexpected = new CopyOnWriteArrayList<>();
        ExecutorService workers = Executors.newFixedThreadPool(3);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                String tenant = "concurrent-" + i;
                futures.add(workers.submit(() -> {
                    while (!stop.get()) {
                        try {
                            Optional<AdmissionPermit> permit = target.tryAcquireRun(tenant);
                            if (permit.isPresent()) {
                                TimeUnit.MILLISECONDS.sleep(5L);
                                permit.get().close();
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return;
                        } catch (RuntimeException failure) {
                            unexpected.add(failure);
                            return;
                        }
                    }
                }));
            }
            TimeUnit.MILLISECONDS.sleep(80L);
            target.close();
            stop.set(true);
            for (Future<?> future : futures) {
                future.get(3L, TimeUnit.SECONDS);
            }
        } finally {
            workers.shutdownNow();
        }
        assertTrue(unexpected.isEmpty(), () -> "Unexpected concurrent errors: " + unexpected);
        try (RedisExecutionAdmission verifier =
                new RedisExecutionAdmission(pool, options, concurrentPolicy)) {
            assertEquals(0, verifier.activeGlobalRuns());
        }
    }

    @Test
    void liveEventChannelRoundTripsFanOutAndRapidResubscribe() throws Exception {
        RunKey runKey = RunKey.of(new SessionKey("t1", "u1", "s1"), "it-run-1");
        CountDownLatch fanOutLatch = new CountDownLatch(2);
        List<LiveRunEvent> subAEvents = new CopyOnWriteArrayList<>();
        List<LiveRunEvent> subBEvents = new CopyOnWriteArrayList<>();

        try (RedisLiveEventChannel channel = new RedisLiveEventChannel(pool, options)) {
            AutoCloseable subA = channel.subscribe(runKey, envelope -> {
                subAEvents.add(envelope.event());
                fanOutLatch.countDown();
            });
            AutoCloseable subB = channel.subscribe(runKey, envelope -> {
                subBEvents.add(envelope.event());
                fanOutLatch.countDown();
            });
            TimeUnit.MILLISECONDS.sleep(150L);

            LiveRunEvent first = new LiveRunEvent(
                    runKey, 1L, 1L, null, new AgentEvent.RunStarted(runKey, "default"));
            channel.publish(runKey, first);
            assertTrue(fanOutLatch.await(3L, TimeUnit.SECONDS));
            assertEquals(List.of(first), subAEvents);
            assertEquals(List.of(first), subBEvents);

            // Rapid unsubscribe + resubscribe on the same RunKey must reconcile and keep receiving.
            subA.close();
            subB.close();
            CountDownLatch resubLatch = new CountDownLatch(1);
            List<LiveRunEvent> resubEvents = new CopyOnWriteArrayList<>();
            AutoCloseable subC = channel.subscribe(runKey, envelope -> {
                resubEvents.add(envelope.event());
                resubLatch.countDown();
            });
            TimeUnit.MILLISECONDS.sleep(200L);

            LiveRunEvent second = new LiveRunEvent(
                    runKey, 1L, 2L, null, new AgentEvent.RunResumed(runKey, "ok", 1));
            channel.publish(runKey, second);
            assertTrue(resubLatch.await(3L, TimeUnit.SECONDS));
            assertEquals(List.of(second), resubEvents);
            subC.close();
        }
    }

    @Test
    void closingLiveEventChannelDoesNotCorruptSharedJedisPool() throws Exception {
        ExecutionAdmissionPolicy policy = new ExecutionAdmissionPolicy(
                8, 8, 8, 8, Duration.ofMillis(200L));
        AtomicBoolean stop = new AtomicBoolean(false);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        ExecutorService workers = Executors.newFixedThreadPool(2);

        try (RedisExecutionAdmission admission = new RedisExecutionAdmission(pool, options, policy)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                String tenant = "pool-safety-" + i;
                futures.add(workers.submit(() -> {
                    while (!stop.get()) {
                        try {
                            Optional<AdmissionPermit> permit = admission.tryAcquireRun(tenant);
                            permit.ifPresent(AdmissionPermit::close);
                        } catch (RuntimeException failure) {
                            errors.add(failure);
                            return;
                        }
                    }
                }));
            }

            for (int iteration = 0; iteration < 5; iteration++) {
                RunKey runKey = RunKey.of(new SessionKey("t-pool", "u1", "s1"), "r-" + iteration);
                try (RedisLiveEventChannel channel = new RedisLiveEventChannel(pool, options)) {
                    AutoCloseable sub = channel.subscribe(runKey, envelope -> {
                        // Drain messages without blocking the listener thread.
                    });
                    TimeUnit.MILLISECONDS.sleep(40L);
                    channel.publish(
                            runKey,
                            new LiveRunEvent(
                                    runKey,
                                    1L,
                                    iteration,
                                    null,
                                    new AgentEvent.RunStarted(runKey, "default")));
                    // Close channel directly while actively subscribed on odd iterations to force
                    // disconnect-based teardown on a live Pub/Sub socket shared with admission.
                    if (iteration % 2 == 0) {
                        sub.close();
                    }
                }
            }

            stop.set(true);
            for (Future<?> future : futures) {
                future.get(3L, TimeUnit.SECONDS);
            }
            assertTrue(errors.isEmpty(), () -> "Shared JedisPool was corrupted: " + errors);

            try (Jedis jedis = pool.getResource()) {
                assertEquals("PONG", jedis.ping());
            }
            Optional<AdmissionPermit> finalPermit = admission.tryAcquireRun("post-check");
            assertNotNull(finalPermit);
            assertTrue(finalPermit.isPresent());
            finalPermit.get().close();
        } finally {
            workers.shutdownNow();
        }
    }

    private static String resolveRedisUri() {
        String prop = System.getProperty("ja.redis.it.uri");
        if (prop != null && !prop.isBlank()) {
            return prop.trim();
        }
        String env = System.getenv("JA_REDIS_IT_URI");
        if (env != null && !env.isBlank()) {
            return env.trim();
        }
        return null;
    }
}
