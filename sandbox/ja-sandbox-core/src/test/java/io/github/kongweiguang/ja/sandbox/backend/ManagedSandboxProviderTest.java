/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.backend;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxFiles;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.command.CommandExecutor;
import io.github.kongweiguang.ja.sandbox.file.FileContent;
import io.github.kongweiguang.ja.sandbox.file.FileInfo;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.lang.reflect.Field;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying {@link ManagedSandboxProvider} lifecycle, locking, quotas, TTL,
 * taint handling, policy drift checks, and {@link SandboxStateStore} resumption.
 *
 * @author kongweiguang
 */
class ManagedSandboxProviderTest {
    @Test
    void derivesTenantHashedWorkspaceIdsAndPreventsCrossTenantCollisions() {
        FakeBackend backend = new FakeBackend();
        try (ManagedSandboxProvider provider =
                new ManagedSandboxProvider(backend, SandboxPolicy.defaults())) {
            ToolCallContext hostile = context("../evil|tenant", "user;id", "sess/1");
            ToolCallContext a = context("a|b", "c", "s");
            ToolCallContext b = context("a", "b|c", "s");

            try (Sandbox wHostile = provider.acquire(hostile, CancellationToken.none());
                    Sandbox wA = provider.acquire(a, CancellationToken.none());
                    Sandbox wB = provider.acquire(b, CancellationToken.none())) {
                assertFalse(wHostile.id().contains("evil"));
                assertFalse(wHostile.id().contains(".."));
                assertTrue(wHostile.id().startsWith("fake-sandbox-"));
                assertNotEquals(wA.id(), wB.id());
                assertEquals(3, provider.activeSandboxCount());
            }
        }
        assertEquals(3, backend.destroyedIds.size());
    }

    @Test
    void enforcesStopVsDestroySemanticsAndClosesBackendWhenConfigured() {
        FakeBackend backend = new FakeBackend();
        ManagedSandboxProvider provider =
                new ManagedSandboxProvider(backend, SandboxPolicy.defaults());
        ToolCallContext ctx = context("t1", "u1", "s1");

        try (Sandbox first = provider.acquire(ctx, CancellationToken.none())) {
            assertEquals("sb-1", ((ManagedSandbox) first).state().sandboxId());
        }
        assertEquals(1, backend.stoppedIds.size());
        assertTrue(backend.destroyedIds.isEmpty());

        try (Sandbox second = provider.acquire(ctx, CancellationToken.none())) {
            assertEquals("sb-1", ((ManagedSandbox) second).state().sandboxId());
        }
        assertEquals(1, backend.createdIds.size());
        assertEquals(1, backend.resumedIds.size());

        provider.close();
        assertEquals(List.of("sb-1"), backend.destroyedIds);
        assertTrue(backend.closed.get());
        assertThrows(IllegalStateException.class, () -> provider.acquire(ctx, CancellationToken.none()));
    }

    @Test
    void destroysAndRecreatesWhenPersistedPolicyFingerprintDrifts() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        ToolCallContext ctx = context("t1", "u1", "s1");
        store.save(
                ctx.sessionKey(),
                new SandboxState(
                        "fake",
                        "old-sb",
                        null,
                        Instant.now(),
                        "stale-fingerprint",
                        Map.of()));

        FakeBackend backend = new FakeBackend();
        try (ManagedSandboxProvider provider =
                new ManagedSandboxProvider(backend, store, SandboxPolicy.defaults())) {
            try (Sandbox ws = provider.acquire(ctx, CancellationToken.none())) {
                String newId = ((ManagedSandbox) ws).state().sandboxId();
                assertEquals("sb-1", newId);
                assertEquals(List.of("old-sb"), backend.destroyedIds);
                assertEquals(newId, store.find(ctx.sessionKey()).orElseThrow().sandboxId());
                assertEquals(
                        provider.policyFingerprint(),
                        store.find(ctx.sessionKey()).orElseThrow().policyFingerprint());
            }
        }
    }

    @Test
    void resumesPersistedSandboxAcrossProviderInstancesWhenFingerprintMatches() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s1");
        ManagedSandboxProvider.Options noCloseBackend =
                ManagedSandboxProvider.Options.builder()
                        .closeBackendOnClose(false)
                        .build();

        ManagedSandboxProvider first = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), noCloseBackend);
        try (Sandbox ws = first.acquire(ctx, CancellationToken.none())) {
            assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());
        }
        assertTrue(store.find(ctx.sessionKey()).isPresent());

        // Second provider instance adopts the persisted state without creating a second sandbox.
        try (ManagedSandboxProvider second = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), noCloseBackend)) {
            try (Sandbox ws = second.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());
            }
            assertEquals(1, backend.createdIds.size());
            assertEquals(1, backend.resumedIds.size());
        }
        assertTrue(store.find(ctx.sessionKey()).isEmpty());
        assertFalse(backend.closed.get());
    }

    @Test
    void perSessionLockingAllowsParallelCreationAcrossDistinctSessions() throws Exception {
        CountDownLatch aEntered = new CountDownLatch(1);
        CountDownLatch releaseA = new CountDownLatch(1);
        String hashA = SandboxSessionIdentity.sessionHash(context("t1", "u1", "sess-a").sessionKey());
        FakeBackend backend = new FakeBackend();
        backend.onCreate = request -> {
            if (request.workspaceId().endsWith(hashA)) {
                aEntered.countDown();
                try {
                    assertTrue(releaseA.await(5L, TimeUnit.SECONDS));
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
        };

        try (ManagedSandboxProvider provider =
                new ManagedSandboxProvider(backend, SandboxPolicy.defaults())) {
            CompletableFuture<Sandbox> futureA = CompletableFuture.supplyAsync(
                    () -> provider.acquire(context("t1", "u1", "sess-a"), CancellationToken.none()));
            assertTrue(aEntered.await(5L, TimeUnit.SECONDS));

            Sandbox wsB = CompletableFuture.supplyAsync(
                    () -> provider.acquire(context("t1", "u1", "sess-b"), CancellationToken.none()))
                    .get(3L, TimeUnit.SECONDS);
            wsB.close();

            releaseA.countDown();
            Sandbox wsA = futureA.get(3L, TimeUnit.SECONDS);
            wsA.close();
            assertEquals(2, backend.createdIds.size());
        }
    }

    @Test
    void enforcesQuotaAndEvictsIdleExpiredSandboxesViaClock() {
        FakeBackend backend = new FakeBackend();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .maxActiveSandboxes(1)
                .idleTtl(Duration.ofSeconds(10L))
                .build();

        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, new InMemorySandboxStateStore(), SandboxPolicy.defaults(), options, clock::get)) {
            Sandbox wsA = provider.acquire(context("t1", "u1", "sA"), CancellationToken.none());
            assertThrows(
                    SandboxException.class,
                    () -> provider.acquire(context("t1", "u1", "sB"), CancellationToken.none()));
            wsA.close();

            clock.addAndGet(Duration.ofSeconds(15L).toNanos());
            provider.evictIdle();
            assertEquals(0, provider.activeSandboxCount());
            assertEquals(List.of("sb-1"), backend.destroyedIds);
        }
    }

    @Test
    void retainsPendingDestroyCapacityUntilDestroySucceedsAndEvictsTaintedOnClose() {
        FakeBackend backend = new FakeBackend();
        backend.failDestroy.set(true);
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .maxActiveSandboxes(1)
                .build();

        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, new InMemorySandboxStateStore(), SandboxPolicy.defaults(), options)) {
            Sandbox ws = provider.acquire(context("t1", "u1", "s1"), CancellationToken.none());
            backend.lastSession.tainted.set(true);
            ws.close();
            // Destroy failed, so quota slot remains occupied.
            assertEquals(1, provider.activeSandboxCount());
            assertThrows(
                    SandboxException.class,
                    () -> provider.acquire(context("t1", "u1", "s2"), CancellationToken.none()));

            backend.failDestroy.set(false);
            try (Sandbox ws2 = provider.acquire(context("t1", "u1", "s2"), CancellationToken.none())) {
                assertEquals("sb-2", ((ManagedSandbox) ws2).state().sandboxId());
            }
        }
    }

    @Test
    void inMemorySandboxStateStorePutIfAbsentIsAtomic() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        SessionKey key = new SessionKey("t1", "u1", "s1");
        SandboxState first = new SandboxState("fake", "sb-1", null, Instant.now(), "fp", Map.of());
        SandboxState second = new SandboxState("fake", "sb-2", null, Instant.now(), "fp", Map.of());

        assertTrue(store.putIfAbsent(key, first).isEmpty());
        assertEquals(first, store.putIfAbsent(key, second).orElseThrow());
        assertEquals("sb-1", store.find(key).orElseThrow().sandboxId());
    }

    @Test
    void destroyOnCloseFalseStopsIdleHandleWithoutDestroyingOrDeletingBinding() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s1");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .destroyOnClose(false)
                .closeBackendOnClose(false)
                .build();

        ManagedSandboxProvider nodeA = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), options);
        try (Sandbox ws = nodeA.acquire(ctx, CancellationToken.none())) {
            assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());
        }
        assertEquals(List.of("sb-1"), backend.stoppedIds);
        assertTrue(backend.destroyedIds.isEmpty());

        nodeA.close();
        assertTrue(backend.destroyedIds.isEmpty());
        assertFalse(backend.closed.get());
        assertEquals("sb-1", store.find(ctx.sessionKey()).orElseThrow().sandboxId());
        assertEquals(2, backend.stoppedIds.size());

        try (ManagedSandboxProvider nodeB = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), options)) {
            try (Sandbox ws = nodeB.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());
            }
            assertEquals(1, backend.createdIds.size());
            assertEquals(1, backend.resumedIds.size());
        }
        assertTrue(backend.destroyedIds.isEmpty());
        assertEquals("sb-1", store.find(ctx.sessionKey()).orElseThrow().sandboxId());
    }

    @Test
    void destroyOnCloseFalseStopsInFlightHandleReleasedAfterCloseWithoutDestroying() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s1");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .destroyOnClose(false)
                .closeBackendOnClose(false)
                .build();

        ManagedSandboxProvider nodeA = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), options);
        Sandbox inFlight = nodeA.acquire(ctx, CancellationToken.none());
        assertEquals("sb-1", ((ManagedSandbox) inFlight).state().sandboxId());

        nodeA.close();
        assertTrue(backend.stoppedIds.isEmpty());
        assertTrue(backend.destroyedIds.isEmpty());
        assertEquals("sb-1", store.find(ctx.sessionKey()).orElseThrow().sandboxId());

        inFlight.close();
        assertEquals(List.of("sb-1"), backend.stoppedIds);
        assertTrue(backend.destroyedIds.isEmpty());
        assertEquals("sb-1", store.find(ctx.sessionKey()).orElseThrow().sandboxId());

        try (ManagedSandboxProvider nodeB = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), options)) {
            try (Sandbox resumed = nodeB.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) resumed).state().sandboxId());
            }
            assertEquals(1, backend.createdIds.size());
            assertEquals(1, backend.resumedIds.size());
        }
    }

    @Test
    void destroyOnCloseFalseIdleEvictionStopsLocallyAndPreservesBindingForReplicaResume() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        ToolCallContext ctx = context("t1", "u1", "s-idle");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .idleTtl(Duration.ofSeconds(10L))
                .destroyOnClose(false)
                .closeBackendOnClose(false)
                .build();

        try (ManagedSandboxProvider nodeA = new ManagedSandboxProvider(
                        backend, store, SandboxPolicy.defaults(), options, clock::get);
                ManagedSandboxProvider nodeB = new ManagedSandboxProvider(
                        backend, store, SandboxPolicy.defaults(), options, clock::get)) {
            try (Sandbox ws = nodeA.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());
            }
            assertEquals(List.of("sb-1"), backend.stoppedIds);

            clock.addAndGet(Duration.ofSeconds(15L).toNanos());
            nodeA.evictIdle();
            assertEquals(0, nodeA.activeSandboxCount());
            assertEquals(List.of("sb-1", "sb-1"), backend.stoppedIds);
            assertTrue(backend.destroyedIds.isEmpty());
            assertEquals("sb-1", store.find(ctx.sessionKey()).orElseThrow().sandboxId());

            try (Sandbox resumed = nodeB.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) resumed).state().sandboxId());
            }
            assertEquals(1, backend.createdIds.size());
            assertEquals(List.of("sb-1"), backend.resumedIds);
            assertTrue(backend.destroyedIds.isEmpty());
        }
    }

    @Test
    void destroyOnCloseFalseLruEvictionStopsLocallyAndPreservesBindingForReplicaResume() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        ToolCallContext ctxA = context("t1", "u1", "s-lru-a");
        ToolCallContext ctxB = context("t1", "u1", "s-lru-b");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .maxActiveSandboxes(1)
                .idleTtl(Duration.ofMinutes(30L))
                .destroyOnClose(false)
                .closeBackendOnClose(false)
                .build();

        try (ManagedSandboxProvider nodeA = new ManagedSandboxProvider(
                        backend, store, SandboxPolicy.defaults(), options, clock::get);
                ManagedSandboxProvider nodeB = new ManagedSandboxProvider(
                        backend, store, SandboxPolicy.defaults(), options, clock::get)) {
            try (Sandbox wsA = nodeA.acquire(ctxA, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) wsA).state().sandboxId());
            }
            clock.addAndGet(Duration.ofSeconds(1L).toNanos());

            try (Sandbox wsB = nodeA.acquire(ctxB, CancellationToken.none())) {
                assertEquals("sb-2", ((ManagedSandbox) wsB).state().sandboxId());
            }
            assertTrue(backend.destroyedIds.isEmpty());
            assertEquals(List.of("sb-1", "sb-1", "sb-2"), backend.stoppedIds);
            assertEquals("sb-1", store.find(ctxA.sessionKey()).orElseThrow().sandboxId());
            assertEquals("sb-2", store.find(ctxB.sessionKey()).orElseThrow().sandboxId());

            try (Sandbox resumedA = nodeB.acquire(ctxA, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) resumedA).state().sandboxId());
            }
            assertEquals(List.of("sb-1", "sb-2"), backend.createdIds);
            assertEquals(List.of("sb-1"), backend.resumedIds);
            assertTrue(backend.destroyedIds.isEmpty());
        }
    }

    @Test
    void destroyOnCloseFalseExpiredHealthyReleaseStopsWithoutDestroying() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        ToolCallContext ctx = context("t1", "u1", "s-expired-release");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .idleTtl(Duration.ofSeconds(10L))
                .destroyOnClose(false)
                .closeBackendOnClose(false)
                .build();

        try (ManagedSandboxProvider nodeA = new ManagedSandboxProvider(
                        backend, store, SandboxPolicy.defaults(), options, clock::get);
                ManagedSandboxProvider nodeB = new ManagedSandboxProvider(
                        backend, store, SandboxPolicy.defaults(), options, clock::get)) {
            Sandbox ws = nodeA.acquire(ctx, CancellationToken.none());
            assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());

            clock.addAndGet(Duration.ofSeconds(15L).toNanos());
            ws.close();

            assertEquals(0, nodeA.activeSandboxCount());
            assertEquals(List.of("sb-1"), backend.stoppedIds);
            assertTrue(backend.destroyedIds.isEmpty());
            assertEquals("sb-1", store.find(ctx.sessionKey()).orElseThrow().sandboxId());

            try (Sandbox resumed = nodeB.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) resumed).state().sandboxId());
            }
            assertEquals(1, backend.createdIds.size());
            assertEquals(List.of("sb-1"), backend.resumedIds);
            assertTrue(backend.destroyedIds.isEmpty());
        }
    }

    @Test
    void concurrentAcquireAcrossReplicasConvergesToWinnerAndDestroysOrphan() throws Exception {
        InMemorySandboxStateStore backing = new InMemorySandboxStateStore();
        CountDownLatch bothMissedFind = new CountDownLatch(2);
        CountDownLatch bothAtClaim = new CountDownLatch(2);
        SandboxStateStore barrierStore = new SandboxStateStore() {
            @Override
            public void save(SessionKey sessionKey, SandboxState state) {
                backing.save(sessionKey, state);
            }

            @Override
            public Optional<SandboxState> putIfAbsent(SessionKey sessionKey, SandboxState state) {
                bothAtClaim.countDown();
                try {
                    assertTrue(bothAtClaim.await(5L, TimeUnit.SECONDS));
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted waiting for concurrent claim", error);
                }
                return backing.putIfAbsent(sessionKey, state);
            }

            @Override
            public Optional<SandboxState> find(SessionKey sessionKey) {
                Optional<SandboxState> found = backing.find(sessionKey);
                if (found.isEmpty()) {
                    bothMissedFind.countDown();
                    try {
                        assertTrue(bothMissedFind.await(5L, TimeUnit.SECONDS));
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("Interrupted waiting for concurrent miss", error);
                    }
                }
                return found;
            }

            @Override
            public void delete(SessionKey sessionKey) {
                backing.delete(sessionKey);
            }

            @Override
            public boolean deleteIfMatches(SessionKey sessionKey, String expectedSandboxId) {
                return backing.deleteIfMatches(sessionKey, expectedSandboxId);
            }
        };

        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s-race");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .destroyOnClose(false)
                .closeBackendOnClose(false)
                .build();

        try (ManagedSandboxProvider nodeA = new ManagedSandboxProvider(
                        backend, barrierStore, SandboxPolicy.defaults(), options);
                ManagedSandboxProvider nodeB = new ManagedSandboxProvider(
                        backend, barrierStore, SandboxPolicy.defaults(), options)) {
            CompletableFuture<String> futureA = CompletableFuture.supplyAsync(() -> {
                try (Sandbox ws = nodeA.acquire(ctx, CancellationToken.none())) {
                    return ((ManagedSandbox) ws).state().sandboxId();
                }
            });
            CompletableFuture<String> futureB = CompletableFuture.supplyAsync(() -> {
                try (Sandbox ws = nodeB.acquire(ctx, CancellationToken.none())) {
                    return ((ManagedSandbox) ws).state().sandboxId();
                }
            });

            String idA = futureA.get(5L, TimeUnit.SECONDS);
            String idB = futureB.get(5L, TimeUnit.SECONDS);
            assertEquals(idA, idB);

            String winnerId = idA;
            String expectedLoser = "sb-1".equals(winnerId) ? "sb-2" : "sb-1";
            assertEquals(2, backend.createdIds.size());
            assertEquals(List.of(expectedLoser), backend.destroyedIds);
            assertEquals(List.of(winnerId), backend.resumedIds);
            assertEquals(winnerId, backing.find(ctx.sessionKey()).orElseThrow().sandboxId());
        }
    }

    @Test
    void concurrentAcquireWithStaleWinnerDestroysStaleAndRetriesOnce() {
        InMemorySandboxStateStore backing = new InMemorySandboxStateStore();
        AtomicInteger claimAttempts = new AtomicInteger();
        SandboxState staleWinner = new SandboxState(
                "fake", "stale-sb", null, Instant.now(), "drifted-fp", Map.of());
        SandboxStateStore store = new SandboxStateStore() {
            @Override
            public void save(SessionKey sessionKey, SandboxState state) {
                backing.save(sessionKey, state);
            }

            @Override
            public Optional<SandboxState> putIfAbsent(SessionKey sessionKey, SandboxState state) {
                if (claimAttempts.incrementAndGet() == 1) {
                    backing.save(sessionKey, staleWinner);
                    return Optional.of(staleWinner);
                }
                return backing.putIfAbsent(sessionKey, state);
            }

            @Override
            public Optional<SandboxState> find(SessionKey sessionKey) {
                return backing.find(sessionKey);
            }

            @Override
            public void delete(SessionKey sessionKey) {
                backing.delete(sessionKey);
            }

            @Override
            public boolean deleteIfMatches(SessionKey sessionKey, String expectedSandboxId) {
                return backing.deleteIfMatches(sessionKey, expectedSandboxId);
            }
        };

        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s-stale");
        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults())) {
            try (Sandbox ws = provider.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-2", ((ManagedSandbox) ws).state().sandboxId());
            }
            assertEquals(2, claimAttempts.get());
            assertEquals(2, backend.createdIds.size());
            assertEquals(List.of("sb-1", "stale-sb"), backend.destroyedIds);
            assertEquals("sb-2", backing.find(ctx.sessionKey()).orElseThrow().sandboxId());
        }
    }

    @Test
    void unusableActiveSandboxDetachesAndClearsStaleBindingBeforeSingleReplacementCreate() {
        InMemorySandboxStateStore stateStore = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s-active-stale");
        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, stateStore, SandboxPolicy.defaults())) {
            Sandbox first = provider.acquire(ctx, CancellationToken.none());
            assertEquals("sb-1", ((ManagedSandbox) first).state().sandboxId());

            backend.failResume.set(true);
            Sandbox second = provider.acquire(ctx, CancellationToken.none());
            assertEquals("sb-2", ((ManagedSandbox) second).state().sandboxId());
            assertEquals(2, backend.createdIds.size());
            assertEquals("sb-2", stateStore.find(ctx.sessionKey()).orElseThrow().sandboxId());
            assertFalse(backend.destroyedIds.contains("sb-1"));

            first.close();
            assertTrue(backend.destroyedIds.contains("sb-1"));
            second.close();
        }
    }

    @Test
    void cancellationDuringResumeDoesNotLeakActiveHandlesOrQuota() throws Exception {
        FakeBackend backend = new FakeBackend();
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .maxActiveSandboxes(1)
                .build();
        ToolCallContext ctxA = context("t1", "u1", "s-cancel-a");
        ToolCallContext ctxB = context("t1", "u1", "s-cancel-b");

        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, new InMemorySandboxStateStore(), SandboxPolicy.defaults(), options)) {
            try (Sandbox first = provider.acquire(ctxA, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) first).state().sandboxId());
            }

            backend.onResume = ignored -> {
                throw JaException.cancelled("cancelled during resume");
            };
            JaException thrown = assertThrows(
                    JaException.class,
                    () -> provider.acquire(ctxA, CancellationToken.none()));
            assertEquals(JaErrorCode.CANCELLED, thrown.errorCode());
            backend.onResume = ignored -> {
                // no-op
            };

            assertEquals(0, activeHandlesOf(provider, ctxA.sessionKey()));
            assertEquals(0, openSessionsSizeOf(provider, ctxA.sessionKey()));

            // Quota slot must remain evictable because activeHandles did not leak.
            try (Sandbox second = provider.acquire(ctxB, CancellationToken.none())) {
                assertEquals("sb-2", ((ManagedSandbox) second).state().sandboxId());
            }
            assertTrue(backend.destroyedIds.contains("sb-1"));
        }
    }

    @Test
    void fullCacheCrossNodeAdoptionWithDestroyOnCloseTrueEvictsIdleAndAdoptsResumed() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctxA = context("t1", "u1", "s-adopt-a");
        ToolCallContext ctxB = context("t1", "u1", "s-adopt-b");
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .maxActiveSandboxes(1)
                .destroyOnClose(true)
                .closeBackendOnClose(false)
                .build();

        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults(), options)) {
            try (Sandbox first = provider.acquire(ctxA, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) first).state().sandboxId());
            }

            SandboxState remoteState = new SandboxState(
                    "fake", "remote-sb-2", null, Instant.now(), provider.policyFingerprint(), Map.of());
            store.save(ctxB.sessionKey(), remoteState);

            try (Sandbox adopted = provider.acquire(ctxB, CancellationToken.none())) {
                assertEquals("remote-sb-2", ((ManagedSandbox) adopted).state().sandboxId());
                assertEquals(1, provider.activeSandboxCount());
                assertEquals(List.of("sb-1"), backend.destroyedIds);
                assertFalse(backend.destroyedIds.contains("remote-sb-2"));
                assertEquals("remote-sb-2", store.find(ctxB.sessionKey()).orElseThrow().sandboxId());
            }
        }
    }

    @Test
    void repeatedResumesReturningNewSessionsDoNotGrowOpenSessions() throws Exception {
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s-open-sessions");
        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, new InMemorySandboxStateStore(), SandboxPolicy.defaults())) {
            for (int i = 0; i < 10; i++) {
                try (Sandbox handle = provider.acquire(ctx, CancellationToken.none())) {
                    assertEquals("sb-1", ((ManagedSandbox) handle).state().sandboxId());
                    assertEquals(1, activeHandlesOf(provider, ctx.sessionKey()));
                    assertEquals(1, openSessionsSizeOf(provider, ctx.sessionKey()));
                }
                assertEquals(0, activeHandlesOf(provider, ctx.sessionKey()));
                assertEquals(0, openSessionsSizeOf(provider, ctx.sessionKey()));
            }
            assertEquals(9, backend.resumedIds.size());
        }
    }

    @Test
    void deleteIfMatchesPreservesNewerCompetingBinding() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        SessionKey key = new SessionKey("t1", "u1", "s-cas-delete");
        SandboxState first = new SandboxState("fake", "sb-1", null, Instant.now(), "fp", Map.of());
        SandboxState second = new SandboxState("fake", "sb-2", null, Instant.now(), "fp", Map.of());

        assertFalse(store.deleteIfMatches(key, "sb-1"));
        store.save(key, first);
        assertFalse(store.deleteIfMatches(key, "other"));
        assertEquals("sb-1", store.find(key).orElseThrow().sandboxId());

        store.save(key, second);
        assertFalse(store.deleteIfMatches(key, "sb-1"));
        assertEquals("sb-2", store.find(key).orElseThrow().sandboxId());

        assertTrue(store.deleteIfMatches(key, "sb-2"));
        assertTrue(store.find(key).isEmpty());
        assertFalse(store.deleteIfMatches(key, "sb-2"));
    }

    @Test
    void evictingOldSandboxDoesNotDeleteCompetingReplicaNewerBinding() {
        InMemorySandboxStateStore store = new InMemorySandboxStateStore();
        FakeBackend backend = new FakeBackend();
        ToolCallContext ctx = context("t1", "u1", "s-stale-evict");
        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, store, SandboxPolicy.defaults())) {
            try (Sandbox ws = provider.acquire(ctx, CancellationToken.none())) {
                assertEquals("sb-1", ((ManagedSandbox) ws).state().sandboxId());
            }
            SandboxState newer = new SandboxState(
                    "fake", "sb-newer", null, Instant.now(), provider.policyFingerprint(), Map.of());
            store.save(ctx.sessionKey(), newer);

            provider.forgetDestroyed(List.of("sb-1"));
            assertEquals("sb-newer", store.find(ctx.sessionKey()).orElseThrow().sandboxId());
        }
    }

    @Test
    void nonReusableSandboxRespectsMaxActiveSandboxesAndTracksPendingDestroy() {
        FakeBackend backend = new FakeBackend();
        ManagedSandboxProvider.Options options = ManagedSandboxProvider.Options.builder()
                .reuseSandbox(false)
                .maxActiveSandboxes(1)
                .build();
        ToolCallContext ctxA = context("t1", "u1", "s-noreuse-a");
        ToolCallContext ctxB = context("t1", "u1", "s-noreuse-b");

        try (ManagedSandboxProvider provider = new ManagedSandboxProvider(
                backend, new InMemorySandboxStateStore(), SandboxPolicy.defaults(), options)) {
            Sandbox first = provider.acquire(ctxA, CancellationToken.none());
            assertEquals(1, provider.activeSandboxCount());
            assertThrows(
                    SandboxException.class,
                    () -> provider.acquire(ctxB, CancellationToken.none()));

            backend.failDestroy.set(true);
            first.close();
            assertEquals(1, provider.activeSandboxCount());
            assertThrows(
                    SandboxException.class,
                    () -> provider.acquire(ctxB, CancellationToken.none()));

            backend.failDestroy.set(false);
            try (Sandbox second = provider.acquire(ctxB, CancellationToken.none())) {
                assertEquals("sb-2", ((ManagedSandbox) second).state().sandboxId());
                assertEquals(1, provider.activeSandboxCount());
            }
            assertEquals(0, provider.activeSandboxCount());
            assertEquals(List.of("sb-1", "sb-2"), backend.destroyedIds);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object entryFor(ManagedSandboxProvider provider, SessionKey key) throws Exception {
        Field mapField = ManagedSandboxProvider.class.getDeclaredField("reusableEntries");
        mapField.setAccessible(true);
        Map<String, Object> entries = (Map<String, Object>) mapField.get(provider);
        return entries.get(SandboxSessionIdentity.sessionHash(key));
    }

    private static int activeHandlesOf(ManagedSandboxProvider provider, SessionKey key) throws Exception {
        Object entry = entryFor(provider, key);
        Field field = entry.getClass().getDeclaredField("activeHandles");
        field.setAccessible(true);
        return field.getInt(entry);
    }

    private static int openSessionsSizeOf(ManagedSandboxProvider provider, SessionKey key) throws Exception {
        Object entry = entryFor(provider, key);
        Field field = entry.getClass().getDeclaredField("openSessions");
        field.setAccessible(true);
        Map<?, ?> openSessions = (Map<?, ?>) field.get(entry);
        return openSessions.size();
    }

    private static ToolCallContext context(String tenant, String user, String session) {
        SessionKey key = new SessionKey(tenant, user, session);
        return new ToolCallContext(
                key,
                RunKey.of(key, "run-1"),
                "call-1",
                "exec-1",
                0,
                CancellationToken.none(),
                ToolUpdateSink.noop());
    }

    private static final class FakeBackend implements SandboxBackend {
        private final AtomicInteger counter = new AtomicInteger();
        private final List<String> createdIds = new CopyOnWriteArrayList<>();
        private final List<String> resumedIds = new CopyOnWriteArrayList<>();
        private final List<String> stoppedIds = new CopyOnWriteArrayList<>();
        private final List<String> destroyedIds = new CopyOnWriteArrayList<>();
        private final AtomicBoolean failDestroy = new AtomicBoolean();
        private final AtomicBoolean failResume = new AtomicBoolean();
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile java.util.function.Consumer<SandboxCreateRequest> onCreate = ignored -> {
            // no-op
        };
        private volatile java.util.function.Consumer<SandboxState> onResume = ignored -> {
            // no-op
        };
        private volatile FakeSession lastSession;

        @Override
        public String backendType() {
            return "fake";
        }

        @Override
        public SandboxSession create(SandboxCreateRequest request) {
            onCreate.accept(request);
            String id = "sb-" + counter.incrementAndGet();
            createdIds.add(id);
            SandboxState state = new SandboxState(
                    backendType(), id, null, Instant.now(), request.policyFingerprint(), Map.of());
            FakeSession session = new FakeSession(state, this);
            lastSession = session;
            return session;
        }

        @Override
        public SandboxSession resume(SandboxState state) {
            onResume.accept(state);
            if (failResume.get()) {
                throw SandboxException.notFound("stopped externally");
            }
            resumedIds.add(state.sandboxId());
            return new FakeSession(state, this);
        }

        @Override
        public void destroy(SandboxState state) {
            if (failDestroy.get()) {
                throw SandboxException.ioFailure("destroy temporarily failed", null);
            }
            destroyedIds.add(state.sandboxId());
        }

        @Override
        public boolean healthCheck() {
            return !closed.get();
        }

        @Override
        public void close() {
            closed.set(true);
        }
    }

    private static final class FakeSession implements SandboxSession {
        private final SandboxState state;
        private final FakeBackend backend;
        private final AtomicBoolean tainted = new AtomicBoolean();

        private FakeSession(SandboxState state, FakeBackend backend) {
            this.state = state;
            this.backend = backend;
        }

        @Override
        public SandboxState state() {
            return state;
        }

        @Override
        public SandboxFiles files() {
            return new NoopFiles();
        }

        @Override
        public CommandExecutor commands() {
            return null;
        }

        @Override
        public boolean isTainted() {
            return tainted.get();
        }

        @Override
        public void stop() {
            backend.stoppedIds.add(state.sandboxId());
        }

        @Override
        public void destroy() {
            backend.destroy(state);
        }
    }

    private static final class NoopFiles implements SandboxFiles {
        @Override
        public List<FileInfo> list(String path, CancellationToken cancellation) {
            return new ArrayList<>();
        }

        @Override
        public FileContent read(String path, CancellationToken cancellation) {
            return FileContent.ofUtf8("");
        }

        @Override
        public FileInfo write(String path, FileContent content, CancellationToken cancellation) {
            return new FileInfo(path, false, content.sizeBytes(), Instant.EPOCH);
        }

        @Override
        public boolean delete(String path, CancellationToken cancellation) {
            return false;
        }

        @Override
        public Optional<FileInfo> stat(String path, CancellationToken cancellation) {
            return Optional.empty();
        }
    }
}
