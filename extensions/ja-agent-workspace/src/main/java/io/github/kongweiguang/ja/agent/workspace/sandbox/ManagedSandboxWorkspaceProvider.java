/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.workspace.Workspace;
import io.github.kongweiguang.ja.agent.workspace.WorkspaceException;
import io.github.kongweiguang.ja.agent.workspace.WorkspacePolicy;
import io.github.kongweiguang.ja.agent.workspace.WorkspaceProvider;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.Collections;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reusable {@link WorkspaceProvider} managing sandbox lifecycle across any {@link SandboxBackend}.
 *
 * <p>Centralizes tenant-hashed workspace ID derivation, per-session locking, concurrent sandbox
 * quotas, idle TTL and LRU eviction, active-handle reference counting, policy fingerprint drift
 * detection, persistent state resume via {@link SandboxStateStore}, and clean {@code stop} vs
 * {@code destroy} semantics so individual container or cloud backends stay minimal.
 *
 * @author kongweiguang
 */
public final class ManagedSandboxWorkspaceProvider implements WorkspaceProvider {
    private static final Logger LOG = LoggerFactory.getLogger(ManagedSandboxWorkspaceProvider.class);

    public static final int DEFAULT_MAX_ACTIVE_SANDBOXES = 64;
    public static final Duration DEFAULT_IDLE_TTL = Duration.ofMinutes(30L);

    private final SandboxBackend backend;
    private final SandboxStateStore stateStore;
    private final WorkspacePolicy policy;
    private final Options options;
    private final LongSupplier nanoClock;
    private final long idleTtlNanos;
    private final String policyFingerprint;
    private final Object stateLock = new Object();
    private final Map<String, SessionLockSlot> sessionLocks = new HashMap<>();
    private final Map<String, ManagedEntry> reusableEntries = new LinkedHashMap<>();
    private final Map<String, PendingDestroy> pendingDestroys = new LinkedHashMap<>();
    private int creatingSandboxes;
    private int detachedActiveSandboxes;
    private volatile boolean closed;

    /** Creates a reusable provider with an {@link InMemorySandboxStateStore} and default options. */
    public ManagedSandboxWorkspaceProvider(SandboxBackend backend, WorkspacePolicy policy) {
        this(backend, new InMemorySandboxStateStore(), policy, Options.defaults());
    }

    /** Creates a reusable provider using the caller-supplied {@link SandboxStateStore}. */
    public ManagedSandboxWorkspaceProvider(
            SandboxBackend backend, SandboxStateStore stateStore, WorkspacePolicy policy) {
        this(backend, stateStore, policy, Options.defaults());
    }

    /** Creates a reusable provider configured with explicit lifecycle {@link Options}. */
    public ManagedSandboxWorkspaceProvider(
            SandboxBackend backend,
            SandboxStateStore stateStore,
            WorkspacePolicy policy,
            Options options) {
        this(backend, stateStore, policy, options, System::nanoTime);
    }

    /** Creates a provider with an injectable monotonic clock for deterministic TTL testing. */
    public ManagedSandboxWorkspaceProvider(
            SandboxBackend backend,
            SandboxStateStore stateStore,
            WorkspacePolicy policy,
            Options options,
            LongSupplier nanoClock) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.options = Objects.requireNonNull(options, "options");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.idleTtlNanos = safeToNanos(options.idleTtl());
        this.policyFingerprint = options.policyFingerprint() != null
                ? options.policyFingerprint()
                : SandboxSessionIdentity.sha256Hex("v1|" + backend.backendType() + "|" + policy.fingerprint());
    }

    /** Returns the effective {@link WorkspacePolicy} enforced across managed sandboxes. */
    @Override
    public WorkspacePolicy policy() {
        return policy;
    }

    /** Returns the lifecycle options governing this provider. */
    public Options options() {
        return options;
    }

    /** Returns the underlying {@link SandboxBackend} adapter. */
    public SandboxBackend backend() {
        return backend;
    }

    /** Returns the configured {@link SandboxStateStore}. */
    public SandboxStateStore stateStore() {
        return stateStore;
    }

    /**
     * Returns the count of managed sandboxes currently occupying quota capacity, including entries
     * being created, active, idle, detached while still held, pending destroy, or awaiting backend
     * create-cleanup confirmation.
     */
    public int activeSandboxCount() {
        int backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            return managedCountLocked(backendPending);
        }
    }

    /** Acquires a tenant-isolated {@link ManagedSandboxWorkspace}, reusing or creating as needed. */
    @Override
    public Workspace acquire(ToolCallContext context, CancellationToken cancellation) {
        Objects.requireNonNull(context, "context");
        CancellationToken paramToken = cancellation == null ? CancellationToken.none() : cancellation;
        context.cancellation().throwIfCancelled();
        paramToken.throwIfCancelled();

        SessionKey sessionKey = context.sessionKey();
        String sessionHash = SandboxSessionIdentity.sessionHash(sessionKey);
        String workspaceId = options.workspaceIdPrefix(backend.backendType()) + sessionHash;
        if (options.reuseSandbox()) {
            ensureOpen();
            reapPendingDestroys();
            ManagedEntry entry = acquireReusable(sessionKey, sessionHash, workspaceId, paramToken);
            SandboxSession handleSession = entry.session;
            return new ManagedSandboxWorkspace(
                    workspaceId,
                    entry.state,
                    handleSession.files(),
                    handleSession.commands(),
                    () -> releaseReusableHandle(entry, handleSession));
        }

        ensureOpen();
        reapPendingDestroys();
        SandboxSession session = createSession(sessionKey, workspaceId);
        if (closed) {
            destroyOrTrackPending(sessionKey, session.state(), session);
            throw new IllegalStateException("ManagedSandboxWorkspaceProvider is closed");
        }
        return new ManagedSandboxWorkspace(
                workspaceId,
                session.state(),
                session.files(),
                session.commands(),
                () -> destroyOrTrackPending(sessionKey, session.state(), session));
    }

    /** Retries pending destroys across this provider and its backend outside state locks. */
    public void reapPendingDestroys() {
        backend.reapPendingCleanups();
        List<PendingDestroy> snapshot;
        synchronized (stateLock) {
            if (pendingDestroys.isEmpty()) {
                return;
            }
            snapshot = List.copyOf(pendingDestroys.values());
        }
        destroyAllAndReleaseCapacity(snapshot);
    }

    /** Evicts currently idle expired sandboxes immediately and retries pending destroys. */
    public void evictIdle() {
        List<PendingDestroy> toDestroy = new ArrayList<>();
        synchronized (stateLock) {
            collectIdleAndOverflowLocked(nanoClock.getAsLong(), toDestroy, availableReusableTargetLocked());
        }
        destroyAllAndReleaseCapacity(toDestroy);
        backend.reapPendingCleanups();
    }

    /**
     * Removes externally confirmed destroyed sandbox IDs from the local cache and pending-destroy
     * queue so maintenance operations do not retain stale capacity reservations.
     */
    public void forgetDestroyed(Collection<String> sandboxIds) {
        if (sandboxIds == null || sandboxIds.isEmpty()) {
            return;
        }
        Set<String> idSet = Set.copyOf(sandboxIds);
        List<PendingDestroy> removedEntries = new ArrayList<>();
        synchronized (stateLock) {
            for (String sandboxId : idSet) {
                pendingDestroys.remove(sandboxId);
            }
            Iterator<ManagedEntry> iterator = reusableEntries.values().iterator();
            while (iterator.hasNext()) {
                ManagedEntry entry = iterator.next();
                if (idSet.contains(entry.state.sandboxId())) {
                    entry.tainted = true;
                    entry.destroyScheduled = true;
                    iterator.remove();
                    removedEntries.add(new PendingDestroy(entry.sessionKey, entry.state, entry.session));
                }
            }
        }
        for (PendingDestroy removed : removedEntries) {
            deleteStoreIfMatching(removed.sessionKey(), removed.state().sandboxId());
        }
    }

    /** Returns a per-session fingerprint combining policy digest and hashed session partition. */
    @Override
    public String environmentFingerprint(ToolCallContext context) {
        Objects.requireNonNull(context, "context");
        return SandboxSessionIdentity.sha256Hex(
                policyFingerprint + "|" + SandboxSessionIdentity.sessionHash(context.sessionKey()));
    }

    /** Returns the static digest representing backend configuration and {@link WorkspacePolicy}. */
    @Override
    public String policyFingerprint() {
        return policyFingerprint;
    }

    /**
     * Stops new acquisitions, destroys every cached reusable sandbox, retries pending destroys, and
     * optionally closes the underlying {@link SandboxBackend}.
     */
    @Override
    public void close() {
        List<PendingDestroy> toDestroy;
        synchronized (stateLock) {
            if (!closed) {
                closed = true;
                for (ManagedEntry entry : reusableEntries.values()) {
                    entry.tainted = true;
                    if (!entry.destroyScheduled) {
                        entry.destroyScheduled = true;
                        PendingDestroy pending = new PendingDestroy(entry.sessionKey, entry.state, entry.session);
                        pendingDestroys.put(entry.state.sandboxId(), pending);
                    }
                }
                reusableEntries.clear();
            }
            toDestroy = List.copyOf(pendingDestroys.values());
        }
        destroyAllAndReleaseCapacity(toDestroy);
        backend.reapPendingCleanups();
        if (options.closeBackendOnClose()) {
            try {
                backend.close();
            } catch (RuntimeException error) {
                LOG.warn("Failed to close sandbox backend '{}'", backend.backendType(), error);
            }
        }
    }

    private ManagedEntry acquireReusable(
            SessionKey sessionKey,
            String sessionHash,
            String workspaceId,
            CancellationToken cancellation) {
        SessionLockSlot slot = lockSession(sessionHash);
        try {
            ManagedEntry candidate = null;
            List<PendingDestroy> staleDestroys = new ArrayList<>();
            long now = nanoClock.getAsLong();

            synchronized (stateLock) {
                ensureOpen();
                ManagedEntry existing = reusableEntries.get(sessionHash);
                if (existing != null) {
                    if (isUnusable(existing, now)) {
                        detachLocked(existing, staleDestroys);
                    } else {
                        // Reserve handle before dropping stateLock so concurrent eviction cannot destroy it.
                        existing.activeHandles++;
                        existing.openSessions.add(existing.session);
                        existing.lastUsedNanos = now;
                        candidate = existing;
                    }
                }
            }

            destroyAllAndReleaseCapacity(staleDestroys);

            if (candidate != null) {
                SandboxSession resumed = tryResume(candidate.state, cancellation);
                List<PendingDestroy> postResumeDestroys = new ArrayList<>();
                boolean providerClosed = false;
                boolean reuse = false;
                synchronized (stateLock) {
                    if (closed) {
                        decrementActiveHandlesLocked(candidate);
                        if (candidate.activeHandles == 0) {
                            enqueueDestroyLocked(candidate, postResumeDestroys);
                        }
                        providerClosed = true;
                    } else if (resumed != null && !candidate.isTainted()) {
                        candidate.session = resumed;
                        candidate.state = resumed.state();
                        candidate.openSessions.add(resumed);
                        candidate.lastUsedNanos = nanoClock.getAsLong();
                        reuse = true;
                    } else {
                        decrementActiveHandlesLocked(candidate);
                        candidate.tainted = true;
                        detachLocked(candidate, postResumeDestroys);
                    }
                }
                if (providerClosed) {
                    stopQuietly(resumed);
                    destroyAllAndReleaseCapacity(postResumeDestroys);
                    throw new IllegalStateException("ManagedSandboxWorkspaceProvider is closed");
                }
                if (reuse) {
                    return candidate;
                }
                stopQuietly(resumed);
                destroyAllAndReleaseCapacity(postResumeDestroys);
            } else {
                // Attempt cross-node resume when stateStore already holds a binding for this session.
                Optional<SandboxState> stored = stateStore.find(sessionKey);
                if (stored.isPresent()) {
                    SandboxState persisted = stored.get();
                    if (matchesPolicy(persisted)) {
                        SandboxSession resumed = tryResume(persisted, cancellation);
                        if (resumed != null && !resumed.isTainted()) {
                            List<PendingDestroy> evicted = new ArrayList<>();
                            ManagedEntry adopted = tryAdoptResumed(sessionKey, sessionHash, resumed, evicted);
                            destroyAllAndReleaseCapacity(evicted);
                            if (adopted != null) {
                                return adopted;
                            }
                            stopQuietly(resumed);
                        }
                    }
                    // Policy drifted or resume failed: destroy old instance and delete matching store entry.
                    destroyOrTrackPending(sessionKey, persisted, null);
                }
            }

            List<PendingDestroy> evicted = new ArrayList<>();
            boolean reserved = false;
            int backendPending = backend.pendingCleanupCount();
            synchronized (stateLock) {
                ensureOpen();
                int targetSize = Math.max(0, availableReusableTargetLocked(backendPending) - 1);
                collectIdleAndOverflowLocked(nanoClock.getAsLong(), evicted, targetSize);
                if (managedCountLocked(backendPending) < options.maxActiveSandboxes()) {
                    creatingSandboxes++;
                    reserved = true;
                }
            }
            destroyAllAndReleaseCapacity(evicted);
            if (!reserved) {
                backendPending = backend.pendingCleanupCount();
                synchronized (stateLock) {
                    ensureOpen();
                    if (managedCountLocked(backendPending) < options.maxActiveSandboxes()) {
                        creatingSandboxes++;
                        reserved = true;
                    }
                }
            }
            if (!reserved) {
                throw WorkspaceException.limitExceeded(
                        "Sandbox capacity exhausted (maxActiveSandboxes="
                                + options.maxActiveSandboxes() + ")");
            }

            SandboxSession created;
            try {
                created = createSession(sessionKey, workspaceId);
            } catch (RuntimeException error) {
                synchronized (stateLock) {
                    creatingSandboxes = Math.max(0, creatingSandboxes - 1);
                }
                throw error;
            }

            boolean removeCreated = false;
            ManagedEntry createdEntry = null;
            synchronized (stateLock) {
                creatingSandboxes = Math.max(0, creatingSandboxes - 1);
                if (closed) {
                    removeCreated = true;
                    PendingDestroy pending = new PendingDestroy(sessionKey, created.state(), created);
                    pendingDestroys.put(created.state().sandboxId(), pending);
                } else {
                    createdEntry = new ManagedEntry(
                            sessionKey, sessionHash, created.state(), created, nanoClock.getAsLong());
                    createdEntry.activeHandles = 1;
                    createdEntry.openSessions.add(created);
                    reusableEntries.put(sessionHash, createdEntry);
                }
            }
            if (removeCreated) {
                destroyAllAndReleaseCapacity(List.of(new PendingDestroy(sessionKey, created.state(), created)));
                throw new IllegalStateException("ManagedSandboxWorkspaceProvider is closed");
            }
            stateStore.save(sessionKey, created.state());
            return createdEntry;
        } finally {
            unlockSession(sessionHash, slot);
        }
    }

    private ManagedEntry tryAdoptResumed(
            SessionKey sessionKey,
            String sessionHash,
            SandboxSession resumed,
            List<PendingDestroy> evicted) {
        int backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            ensureOpen();
            int targetSize = Math.max(0, availableReusableTargetLocked(backendPending) - 1);
            collectIdleAndOverflowLocked(nanoClock.getAsLong(), evicted, targetSize);
            if (managedCountLocked(backendPending) >= options.maxActiveSandboxes()) {
                return null;
            }
            ManagedEntry entry = new ManagedEntry(
                    sessionKey, sessionHash, resumed.state(), resumed, nanoClock.getAsLong());
            entry.activeHandles = 1;
            entry.openSessions.add(resumed);
            reusableEntries.put(sessionHash, entry);
            return entry;
        }
    }

    private void releaseReusableHandle(ManagedEntry entry, SandboxSession handleSession) {
        List<PendingDestroy> toDestroy = new ArrayList<>();
        boolean shouldStop = false;
        synchronized (stateLock) {
            long now = nanoClock.getAsLong();
            boolean expired = isExpired(entry, now);
            if (handleSession.isTainted()) {
                entry.tainted = true;
            }
            entry.openSessions.remove(handleSession);
            decrementActiveHandlesLocked(entry);
            entry.lastUsedNanos = now;
            if (entry.activeHandles == 0) {
                boolean detached = reusableEntries.get(entry.sessionHash) != entry;
                if (entry.isTainted() || closed || detached || expired || !matchesPolicy(entry.state)) {
                    reusableEntries.remove(entry.sessionHash, entry);
                    enqueueDestroyLocked(entry, toDestroy);
                } else {
                    shouldStop = true;
                }
            }
            collectIdleAndOverflowLocked(now, toDestroy, availableReusableTargetLocked());
        }
        if (shouldStop) {
            stopQuietly(handleSession);
        }
        destroyAllAndReleaseCapacity(toDestroy);
    }

    private SandboxSession createSession(SessionKey sessionKey, String workspaceId) {
        SandboxCreateRequest request = new SandboxCreateRequest(
                sessionKey, workspaceId, policy, policyFingerprint, options.labels());
        SandboxSession session = backend.create(request);
        if (session == null) {
            throw WorkspaceException.ioFailure(
                    "Sandbox backend '" + backend.backendType() + "' returned null session on create", null);
        }
        return session;
    }

    private SandboxSession tryResume(SandboxState state, CancellationToken cancellation) {
        cancellation.throwIfCancelled();
        try {
            return backend.resume(state);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.CANCELLED) {
                throw error;
            }
            LOG.debug(
                    "Sandbox resume failed for backend={} id={}; recreating",
                    state.backendType(),
                    state.sandboxId(),
                    error);
            return null;
        } catch (RuntimeException error) {
            LOG.debug(
                    "Sandbox resume failed for backend={} id={}; recreating",
                    state.backendType(),
                    state.sandboxId(),
                    error);
            return null;
        }
    }

    private void destroyOrTrackPending(SessionKey sessionKey, SandboxState state, SandboxSession session) {
        PendingDestroy pending = new PendingDestroy(sessionKey, state, session);
        if (!destroyOne(pending)) {
            synchronized (stateLock) {
                pendingDestroys.put(state.sandboxId(), pending);
            }
        }
    }

    private void destroyAllAndReleaseCapacity(List<PendingDestroy> entries) {
        if (entries.isEmpty()) {
            return;
        }
        List<String> confirmed = new ArrayList<>();
        for (PendingDestroy entry : entries) {
            if (destroyOne(entry)) {
                confirmed.add(entry.state().sandboxId());
            }
        }
        if (!confirmed.isEmpty()) {
            synchronized (stateLock) {
                for (String sandboxId : confirmed) {
                    pendingDestroys.remove(sandboxId);
                }
            }
        }
    }

    private boolean destroyOne(PendingDestroy entry) {
        try {
            if (entry.session() != null) {
                entry.session().destroy();
            } else {
                backend.destroy(entry.state());
            }
            deleteStoreIfMatching(entry.sessionKey(), entry.state().sandboxId());
            return true;
        } catch (RuntimeException error) {
            LOG.warn(
                    "Failed to destroy sandbox backend={} id={}; retaining for retry",
                    entry.state().backendType(),
                    entry.state().sandboxId(),
                    error);
            return false;
        }
    }

    private void deleteStoreIfMatching(SessionKey sessionKey, String destroyedSandboxId) {
        try {
            Optional<SandboxState> current = stateStore.find(sessionKey);
            if (current.isPresent() && destroyedSandboxId.equals(current.get().sandboxId())) {
                stateStore.delete(sessionKey);
            }
        } catch (RuntimeException error) {
            LOG.warn(
                    "Failed to delete sandbox state binding for id={}",
                    destroyedSandboxId,
                    error);
        }
    }

    private static void stopQuietly(SandboxSession session) {
        if (session == null) {
            return;
        }
        try {
            session.stop();
        } catch (RuntimeException error) {
            LOG.warn("Failed to stop sandbox session id={}", session.state().sandboxId(), error);
        }
    }

    private boolean isUnusable(ManagedEntry entry, long nowNanos) {
        return entry.isTainted()
                || !matchesPolicy(entry.state)
                || (entry.activeHandles == 0 && isExpired(entry, nowNanos));
    }

    private boolean matchesPolicy(SandboxState state) {
        return backend.backendType().equals(state.backendType())
                && policyFingerprint.equals(state.policyFingerprint());
    }

    private void collectIdleAndOverflowLocked(
            long nowNanos, List<PendingDestroy> toDestroy, int targetSize) {
        Iterator<ManagedEntry> iterator = reusableEntries.values().iterator();
        while (iterator.hasNext()) {
            ManagedEntry entry = iterator.next();
            if (entry.activeHandles == 0
                    && (entry.isTainted() || !matchesPolicy(entry.state) || isExpired(entry, nowNanos))) {
                iterator.remove();
                enqueueDestroyLocked(entry, toDestroy);
            }
        }
        while (reusableEntries.size() > targetSize) {
            ManagedEntry lru = null;
            for (ManagedEntry entry : reusableEntries.values()) {
                if (entry.activeHandles == 0
                        && (lru == null || (entry.lastUsedNanos - lru.lastUsedNanos) < 0L)) {
                    lru = entry;
                }
            }
            if (lru == null) {
                break;
            }
            reusableEntries.remove(lru.sessionHash, lru);
            enqueueDestroyLocked(lru, toDestroy);
        }
    }

    private void detachLocked(ManagedEntry entry, List<PendingDestroy> toDestroy) {
        reusableEntries.remove(entry.sessionHash, entry);
        if (entry.activeHandles == 0) {
            if (entry.detachedActive) {
                entry.detachedActive = false;
                detachedActiveSandboxes = Math.max(0, detachedActiveSandboxes - 1);
            }
            enqueueDestroyLocked(entry, toDestroy);
        } else if (!entry.detachedActive) {
            entry.detachedActive = true;
            detachedActiveSandboxes++;
        }
    }

    private void decrementActiveHandlesLocked(ManagedEntry entry) {
        entry.activeHandles = Math.max(0, entry.activeHandles - 1);
        if (entry.activeHandles == 0 && entry.detachedActive) {
            entry.detachedActive = false;
            detachedActiveSandboxes = Math.max(0, detachedActiveSandboxes - 1);
        }
    }

    private void enqueueDestroyLocked(ManagedEntry entry, List<PendingDestroy> toDestroy) {
        if (!entry.destroyScheduled) {
            entry.destroyScheduled = true;
            PendingDestroy pending = new PendingDestroy(entry.sessionKey, entry.state, entry.session);
            pendingDestroys.put(entry.state.sandboxId(), pending);
            toDestroy.add(pending);
        }
    }

    private int managedCountLocked(int backendPendingCount) {
        return reusableEntries.size()
                + creatingSandboxes
                + detachedActiveSandboxes
                + pendingDestroys.size()
                + backendPendingCount;
    }

    private int availableReusableTargetLocked() {
        return availableReusableTargetLocked(backend.pendingCleanupCount());
    }

    private int availableReusableTargetLocked(int backendPendingCount) {
        return Math.max(
                0,
                options.maxActiveSandboxes()
                        - creatingSandboxes
                        - detachedActiveSandboxes
                        - pendingDestroys.size()
                        - backendPendingCount);
    }

    private boolean isExpired(ManagedEntry entry, long nowNanos) {
        return (nowNanos - entry.lastUsedNanos) >= idleTtlNanos;
    }

    private SessionLockSlot lockSession(String sessionHash) {
        SessionLockSlot slot;
        synchronized (stateLock) {
            slot = sessionLocks.computeIfAbsent(sessionHash, ignored -> new SessionLockSlot());
            slot.waiters++;
        }
        slot.lock.lock();
        return slot;
    }

    private void unlockSession(String sessionHash, SessionLockSlot slot) {
        slot.lock.unlock();
        synchronized (stateLock) {
            slot.waiters--;
            if (slot.waiters == 0) {
                sessionLocks.remove(sessionHash, slot);
            }
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("ManagedSandboxWorkspaceProvider is closed");
        }
    }

    private static long safeToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Immutable lifecycle options governing {@link ManagedSandboxWorkspaceProvider}.
     *
     * @author kongweiguang
     * @param maxActiveSandboxes maximum concurrent sandboxes (active, idle, creating, or pending destroy)
     * @param idleTtl duration an unused reusable sandbox may remain idle before eviction
     * @param reuseSandbox whether sandboxes are cached per session ({@code true}) or destroyed on handle close
     * @param workspaceIdPrefix optional prefix for tenant-hashed workspace IDs; {@code null} uses backend type
     * @param labels immutable labels forwarded to {@link SandboxCreateRequest}
     * @param policyFingerprint optional override digest; {@code null} computes from backend type and policy
     * @param closeBackendOnClose whether {@link #close()} also closes the supplied {@link SandboxBackend}
     */
    public record Options(
            int maxActiveSandboxes,
            Duration idleTtl,
            boolean reuseSandbox,
            String workspaceIdPrefix,
            Map<String, String> labels,
            String policyFingerprint,
            boolean closeBackendOnClose) {
        /** Validates positive quotas/TTLs and defensively copies labels. */
        public Options {
            if (maxActiveSandboxes <= 0) {
                throw new IllegalArgumentException("maxActiveSandboxes must be positive");
            }
            Objects.requireNonNull(idleTtl, "idleTtl");
            if (idleTtl.isZero() || idleTtl.isNegative()) {
                throw new IllegalArgumentException("idleTtl must be positive");
            }
            if (workspaceIdPrefix != null && workspaceIdPrefix.isBlank()) {
                throw new IllegalArgumentException("workspaceIdPrefix cannot be blank when provided");
            }
            labels = labels == null || labels.isEmpty() ? Map.of() : Map.copyOf(labels);
        }

        /** Returns an immutable snapshot of labels without exposing the backing field directly. */
        @Override
        public Map<String, String> labels() {
            return Map.copyOf(labels);
        }

        /** Returns conservative reusable defaults matching historical Docker sandbox bounds. */
        public static Options defaults() {
            return new Options(
                    DEFAULT_MAX_ACTIVE_SANDBOXES,
                    DEFAULT_IDLE_TTL,
                    true,
                    null,
                    Map.of(),
                    null,
                    true);
        }

        /** Returns a builder initialized from {@link #defaults()}. */
        public static Builder builder() {
            return new Builder();
        }

        String workspaceIdPrefix(String backendType) {
            return workspaceIdPrefix != null ? workspaceIdPrefix : backendType + "-sandbox-";
        }
    }

    /**
     * Mutable builder for {@link Options}.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private int maxActiveSandboxes = DEFAULT_MAX_ACTIVE_SANDBOXES;
        private Duration idleTtl = DEFAULT_IDLE_TTL;
        private boolean reuseSandbox = true;
        private String workspaceIdPrefix;
        private Map<String, String> labels = new LinkedHashMap<>();
        private String policyFingerprint;
        private boolean closeBackendOnClose = true;

        private Builder() {
        }

        /** Sets the maximum concurrent sandboxes allowed across active, idle, and pending states. */
        public Builder maxActiveSandboxes(int value) {
            this.maxActiveSandboxes = value;
            return this;
        }

        /** Sets the idle TTL after which unused reusable sandboxes are evicted. */
        public Builder idleTtl(Duration value) {
            this.idleTtl = value;
            return this;
        }

        /** Controls whether sandboxes are reused per session or destroyed on workspace close. */
        public Builder reuseSandbox(boolean value) {
            this.reuseSandbox = value;
            return this;
        }

        /** Overrides the prefix prepended to tenant-hashed workspace IDs. */
        public Builder workspaceIdPrefix(String value) {
            this.workspaceIdPrefix = value;
            return this;
        }

        /** Replaces labels forwarded to {@link SandboxCreateRequest}. */
        public Builder labels(Map<String, String> value) {
            Objects.requireNonNull(value, "labels");
            this.labels = new LinkedHashMap<>(value);
            return this;
        }

        /** Overrides the computed policy fingerprint (for example to include backend options). */
        public Builder policyFingerprint(String value) {
            this.policyFingerprint = value;
            return this;
        }

        /** Controls whether closing the provider also closes the underlying backend. */
        public Builder closeBackendOnClose(boolean value) {
            this.closeBackendOnClose = value;
            return this;
        }

        /** Validates and creates an immutable {@link Options} snapshot. */
        public Options build() {
            return new Options(
                    maxActiveSandboxes,
                    idleTtl,
                    reuseSandbox,
                    workspaceIdPrefix,
                    labels,
                    policyFingerprint,
                    closeBackendOnClose);
        }
    }

    private record PendingDestroy(SessionKey sessionKey, SandboxState state, SandboxSession session) {
    }

    private static final class SessionLockSlot {
        private final ReentrantLock lock = new ReentrantLock();
        private int waiters;
    }

    private static final class ManagedEntry {
        private final SessionKey sessionKey;
        private final String sessionHash;
        private final Set<SandboxSession> openSessions = Collections.newSetFromMap(new IdentityHashMap<>());
        private SandboxState state;
        private SandboxSession session;
        private int activeHandles;
        private long lastUsedNanos;
        private boolean tainted;
        private boolean destroyScheduled;
        private boolean detachedActive;

        private ManagedEntry(
                SessionKey sessionKey,
                String sessionHash,
                SandboxState state,
                SandboxSession session,
                long nowNanos) {
            this.sessionKey = sessionKey;
            this.sessionHash = sessionHash;
            this.state = state;
            this.session = session;
            this.lastUsedNanos = nowNanos;
        }

        private boolean isTainted() {
            if (tainted || (session != null && session.isTainted())) {
                return true;
            }
            for (SandboxSession open : openSessions) {
                if (open.isTainted()) {
                    return true;
                }
            }
            return false;
        }
    }
}
