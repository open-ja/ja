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
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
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
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile java.util.function.Consumer<SandboxCreateRequest> onCreate = ignored -> {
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
