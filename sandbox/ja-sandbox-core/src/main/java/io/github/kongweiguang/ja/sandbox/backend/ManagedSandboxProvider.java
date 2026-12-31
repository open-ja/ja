/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.backend;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.SandboxProvider;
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
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reusable {@link SandboxProvider} managing sandbox lifecycle across any {@link SandboxBackend}.
 *
 * <p>Centralizes tenant-hashed workspace ID derivation, per-session locking, concurrent quotas,
 * idle TTL and LRU eviction, active-handle reference counting, policy fingerprint drift detection,
 * persistent state resume via {@link SandboxStateStore}, and {@code stop} vs {@code destroy}
 * semantics. Lock ordering is always {@code sessionLock -> stateLock}.
 *
 * @author kongweiguang
 */
public final class ManagedSandboxProvider implements SandboxProvider {
    private static final Logger LOG = LoggerFactory.getLogger(ManagedSandboxProvider.class);

    public static final int DEFAULT_MAX_ACTIVE_SANDBOXES = 64;
    public static final Duration DEFAULT_IDLE_TTL = Duration.ofMinutes(30L);

    private final SandboxBackend backend;
    private final SandboxStateStore stateStore;
    private final SandboxPolicy policy;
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

    public ManagedSandboxProvider(SandboxBackend backend, SandboxPolicy policy) {
        this(backend, new InMemorySandboxStateStore(), policy, Options.defaults());
    }

    public ManagedSandboxProvider(
            SandboxBackend backend, SandboxStateStore stateStore, SandboxPolicy policy) {
        this(backend, stateStore, policy, Options.defaults());
    }

    public ManagedSandboxProvider(
            SandboxBackend backend, SandboxStateStore stateStore, SandboxPolicy policy, Options options) {
        this(backend, stateStore, policy, options, System::nanoTime);
    }

    /** Creates a provider with an injectable monotonic clock for deterministic TTL testing. */
    public ManagedSandboxProvider(
            SandboxBackend backend,
            SandboxStateStore stateStore,
            SandboxPolicy policy,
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

    @Override
    public SandboxPolicy policy() {
        return policy;
    }

    public Options options() {
        return options;
    }

    public SandboxBackend backend() {
        return backend;
    }

    public SandboxStateStore stateStore() {
        return stateStore;
    }

    /** Returns total sandboxes currently occupying quota (creating, active, idle, detached, or pending). */
    public int activeSandboxCount() {
        int backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            return managedCountLocked(backendPending);
        }
    }

    @Override
    public Sandbox acquire(ToolCallContext context, CancellationToken cancellation) {
        Objects.requireNonNull(context, "context");
        CancellationToken paramToken = cancellation == null ? CancellationToken.none() : cancellation;
        context.cancellation().throwIfCancelled();
        paramToken.throwIfCancelled();

        SessionKey sessionKey = context.sessionKey();
        String sessionHash = SandboxSessionIdentity.sessionHash(sessionKey);
        String workspaceId = options.workspaceIdPrefix(backend.backendType()) + sessionHash;
        ensureOpen();
        reapPendingDestroys();
        if (options.reuseSandbox()) {
            AcquiredHandle handle = acquireReusable(sessionKey, sessionHash, workspaceId, paramToken);
            return new ManagedSandbox(
                    workspaceId,
                    handle.state(),
                    handle.session().files(),
                    handle.session().commands(),
                    () -> releaseReusableHandle(handle.entry(), handle.session()));
        }

        reserveCreateSlot();
        SandboxSession session = createSessionWithSlot(sessionKey, workspaceId);
        boolean closedAfterCreate;
        synchronized (stateLock) {
            creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            closedAfterCreate = closed;
            if (closedAfterCreate) {
                queuePendingDestroyLocked(sessionKey, session.state(), session);
            } else {
                detachedActiveSandboxes++;
            }
        }
        if (closedAfterCreate) {
            destroyAllAndReleaseCapacity(List.of(new PendingDestroy(sessionKey, session.state(), session)));
            throw new IllegalStateException("ManagedSandboxProvider is closed");
        }
        return new ManagedSandbox(
                workspaceId,
                session.state(),
                session.files(),
                session.commands(),
                () -> releaseNonReusableHandle(sessionKey, session));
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
        List<SandboxSession> toStop = new ArrayList<>();
        synchronized (stateLock) {
            collectIdleAndOverflowLocked(nanoClock.getAsLong(), toDestroy, toStop, availableReusableTargetLocked());
        }
        stopAllQuietly(toStop);
        destroyAllAndReleaseCapacity(toDestroy);
        backend.reapPendingCleanups();
    }

    /** Removes externally confirmed destroyed sandbox IDs from cache and pending-destroy queue. */
    public void forgetDestroyed(Collection<String> sandboxIds) {
        if (sandboxIds == null || sandboxIds.isEmpty()) {
            return;
        }
        Set<String> idSet = Set.copyOf(sandboxIds);
        List<PendingDestroy> removedEntries = new ArrayList<>();
        synchronized (stateLock) {
            idSet.forEach(pendingDestroys::remove);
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

    @Override
    public String environmentFingerprint(ToolCallContext context) {
        Objects.requireNonNull(context, "context");
        return SandboxSessionIdentity.sha256Hex(
                policyFingerprint + "|" + SandboxSessionIdentity.sessionHash(context.sessionKey()));
    }

    @Override
    public String policyFingerprint() {
        return policyFingerprint;
    }

    /**
     * Stops new acquisitions and either destroys cached sandboxes ({@code destroyOnClose=true}) or
     * drops local entries and stops idle handles without deleting remote state ({@code false}).
     */
    @Override
    public void close() {
        List<PendingDestroy> toDestroy;
        List<SandboxSession> toStop = List.of();
        synchronized (stateLock) {
            if (!closed) {
                closed = true;
                if (options.destroyOnClose()) {
                    for (ManagedEntry entry : reusableEntries.values()) {
                        entry.tainted = true;
                        enqueueDestroyLocked(entry, null);
                    }
                } else {
                    List<SandboxSession> idleSessions = new ArrayList<>();
                    for (ManagedEntry entry : reusableEntries.values()) {
                        if (entry.activeHandles == 0 && entry.session != null) {
                            idleSessions.add(entry.session);
                        }
                    }
                    toStop = idleSessions;
                }
                reusableEntries.clear();
            }
            toDestroy = List.copyOf(pendingDestroys.values());
        }
        stopAllQuietly(toStop);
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

    private AcquiredHandle acquireReusable(
            SessionKey sessionKey, String sessionHash, String workspaceId, CancellationToken cancellation) {
        SessionLockSlot slot = lockSession(sessionHash);
        try {
            ManagedEntry candidate = null;
            List<PendingDestroy> staleDestroys = new ArrayList<>();
            List<SandboxSession> staleStops = new ArrayList<>();
            String detachedStaleSandboxId = null;
            long now = nanoClock.getAsLong();

            synchronized (stateLock) {
                ensureOpen();
                ManagedEntry existing = reusableEntries.get(sessionHash);
                if (existing != null) {
                    if (isUnusable(existing, now)) {
                        if (existing.activeHandles == 0 && !existing.isTainted()
                                && matchesPolicy(existing.state) && !existing.detachedActive) {
                            reusableEntries.remove(sessionHash, existing);
                            evictHealthyIdleLocked(existing, staleDestroys, staleStops);
                        } else {
                            detachLocked(existing, staleDestroys);
                            if (staleDestroys.isEmpty()) {
                                detachedStaleSandboxId = existing.state.sandboxId();
                            }
                        }
                    } else {
                        // Reserve handle count before dropping stateLock so eviction cannot destroy it.
                        existing.activeHandles++;
                        existing.lastUsedNanos = now;
                        candidate = existing;
                    }
                }
            }

            if (detachedStaleSandboxId != null) {
                deleteStoreIfMatching(sessionKey, detachedStaleSandboxId);
            }
            stopAllQuietly(staleStops);
            destroyAllAndReleaseCapacity(staleDestroys);

            if (candidate != null) {
                AcquiredHandle reused = resumeCandidate(sessionKey, candidate, cancellation);
                if (reused != null) {
                    return reused;
                }
            } else {
                Optional<SandboxState> stored = stateStore.find(sessionKey);
                if (stored.isPresent()) {
                    SandboxState persisted = stored.get();
                    AcquiredHandle adopted = tryResumeAndAdopt(sessionKey, sessionHash, persisted, cancellation);
                    if (adopted != null) {
                        return adopted;
                    }
                    destroyOrTrackPending(sessionKey, persisted, null);
                }
            }

            // One bounded retry handles rare contention where a peer replica wrote a stale binding.
            for (int attempt = 0; attempt < 2; attempt++) {
                reserveCreateSlot();
                SandboxSession created = createSessionWithSlot(sessionKey, workspaceId);
                boolean closedBeforeClaim;
                synchronized (stateLock) {
                    closedBeforeClaim = closed;
                    if (closedBeforeClaim) {
                        creatingSandboxes = Math.max(0, creatingSandboxes - 1);
                        queuePendingDestroyLocked(sessionKey, created.state(), created);
                    }
                }
                if (closedBeforeClaim) {
                    destroyAllAndReleaseCapacity(List.of(new PendingDestroy(sessionKey, created.state(), created)));
                    throw new IllegalStateException("ManagedSandboxProvider is closed");
                }

                Optional<SandboxState> existingWinner;
                try {
                    existingWinner = stateStore.putIfAbsent(sessionKey, created.state());
                } catch (RuntimeException error) {
                    boolean destroyed = destroyOne(new PendingDestroy(sessionKey, created.state(), created));
                    releaseCreatingAfterLostRace(sessionKey, created, destroyed);
                    throw error;
                }
                if (existingWinner.isEmpty()) {
                    return registerCreatedWinner(sessionKey, sessionHash, created);
                }

                SandboxState winner = existingWinner.get();
                releaseCreatingAfterLostRace(sessionKey, created, destroySessionOnly(created));
                synchronized (stateLock) {
                    ensureOpen();
                }
                AcquiredHandle adopted = tryResumeAndAdopt(sessionKey, sessionHash, winner, cancellation);
                if (adopted != null) {
                    return adopted;
                }
                destroyOrTrackPending(sessionKey, winner, null);
                if (attempt == 1) {
                    throw SandboxException.ioFailure(
                            "Failed to acquire sandbox after contending with stale state binding for sandboxId="
                                    + winner.sandboxId(),
                            null);
                }
            }
            throw new IllegalStateException("Unreachable sandbox acquisition state");
        } finally {
            unlockSession(sessionHash, slot);
        }
    }

    private AcquiredHandle resumeCandidate(
            SessionKey sessionKey, ManagedEntry candidate, CancellationToken cancellation) {
        SandboxSession resumed;
        try {
            resumed = tryResume(candidate.state, cancellation);
        } catch (RuntimeException error) {
            synchronized (stateLock) {
                decrementActiveHandlesLocked(candidate);
                if (candidate.activeHandles == 0) {
                    candidate.clearOpenSessions();
                }
            }
            throw error;
        }
        List<PendingDestroy> postResumeDestroys = new ArrayList<>();
        SandboxSession postResumeStopCandidate = null;
        SandboxState resumedState = null;
        boolean providerClosed = false;
        boolean reuse = false;
        synchronized (stateLock) {
            if (closed) {
                boolean wasDetachedActive = candidate.detachedActive;
                decrementActiveHandlesLocked(candidate);
                if (candidate.activeHandles == 0) {
                    candidate.clearOpenSessions();
                    if (options.destroyOnClose() || candidate.isTainted() || candidate.destroyScheduled
                            || wasDetachedActive || !matchesPolicy(candidate.state)) {
                        enqueueDestroyLocked(candidate, postResumeDestroys);
                    } else {
                        postResumeStopCandidate = candidate.session;
                    }
                }
                providerClosed = true;
            } else if (resumed != null && !candidate.isTainted()) {
                candidate.session = resumed;
                candidate.state = resumed.state();
                resumedState = candidate.state;
                candidate.addOpenSession(resumed);
                candidate.lastUsedNanos = nanoClock.getAsLong();
                reuse = true;
            } else {
                decrementActiveHandlesLocked(candidate);
                if (candidate.activeHandles == 0) {
                    candidate.clearOpenSessions();
                }
                candidate.tainted = true;
                detachLocked(candidate, postResumeDestroys);
            }
        }
        if (providerClosed) {
            stopQuietly(resumed);
            if (postResumeStopCandidate != null && postResumeStopCandidate != resumed) {
                stopQuietly(postResumeStopCandidate);
            }
            destroyAllAndReleaseCapacity(postResumeDestroys);
            throw new IllegalStateException("ManagedSandboxProvider is closed");
        }
        if (reuse) {
            return new AcquiredHandle(candidate, resumed, resumedState);
        }
        stopQuietly(resumed);
        if (postResumeDestroys.isEmpty()) {
            deleteStoreIfMatching(sessionKey, candidate.state.sandboxId());
        }
        destroyAllAndReleaseCapacity(postResumeDestroys);
        return null;
    }

    private AcquiredHandle tryResumeAndAdopt(
            SessionKey sessionKey, String sessionHash, SandboxState state, CancellationToken cancellation) {
        if (!matchesPolicy(state)) {
            return null;
        }
        SandboxSession resumed = tryResume(state, cancellation);
        if (resumed == null || resumed.isTainted()) {
            return null;
        }
        ManagedEntry adopted = tryAdoptResumed(sessionKey, sessionHash, resumed);
        if (adopted != null) {
            return new AcquiredHandle(adopted, resumed, resumed.state());
        }
        stopQuietly(resumed);
        throw limitExceeded();
    }

    /** Two-phase eviction shared by slot reservation and cross-node resume adoption. */
    private <T> T runWithCapacity(Supplier<T> tryAcquireLocked) {
        List<PendingDestroy> evicted = new ArrayList<>();
        List<SandboxSession> toStop = new ArrayList<>();
        T result;
        int backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            ensureOpen();
            int targetSize = Math.max(0, availableReusableTargetLocked(backendPending) - 1);
            collectIdleAndOverflowLocked(nanoClock.getAsLong(), evicted, toStop, targetSize);
            result = managedCountLocked(backendPending) < options.maxActiveSandboxes()
                    ? tryAcquireLocked.get()
                    : null;
        }
        stopAllQuietly(toStop);
        destroyAllAndReleaseCapacity(evicted);
        if (result != null) {
            return result;
        }
        backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            ensureOpen();
            return managedCountLocked(backendPending) < options.maxActiveSandboxes()
                    ? tryAcquireLocked.get()
                    : null;
        }
    }

    private ManagedEntry tryAdoptResumed(SessionKey sessionKey, String sessionHash, SandboxSession resumed) {
        return runWithCapacity(() -> {
            ManagedEntry entry = new ManagedEntry(
                    sessionKey, sessionHash, resumed.state(), resumed, nanoClock.getAsLong());
            entry.activeHandles = 1;
            entry.addOpenSession(resumed);
            reusableEntries.put(sessionHash, entry);
            return entry;
        });
    }

    private void reserveCreateSlot() {
        Boolean reserved = runWithCapacity(() -> {
            creatingSandboxes++;
            return Boolean.TRUE;
        });
        if (reserved == null) {
            throw limitExceeded();
        }
    }

    private SandboxException limitExceeded() {
        return SandboxException.limitExceeded(
                "Sandbox capacity exhausted (maxActiveSandboxes=" + options.maxActiveSandboxes() + ")");
    }

    private AcquiredHandle registerCreatedWinner(
            SessionKey sessionKey, String sessionHash, SandboxSession created) {
        boolean removeCreated = false;
        ManagedEntry createdEntry = null;
        synchronized (stateLock) {
            creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            if (closed) {
                removeCreated = true;
                if (options.destroyOnClose()) {
                    queuePendingDestroyLocked(sessionKey, created.state(), created);
                }
            } else {
                createdEntry = new ManagedEntry(
                        sessionKey, sessionHash, created.state(), created, nanoClock.getAsLong());
                createdEntry.activeHandles = 1;
                createdEntry.addOpenSession(created);
                reusableEntries.put(sessionHash, createdEntry);
            }
        }
        if (removeCreated) {
            if (options.destroyOnClose()) {
                destroyAllAndReleaseCapacity(List.of(new PendingDestroy(sessionKey, created.state(), created)));
            } else {
                stopQuietly(created);
            }
            throw new IllegalStateException("ManagedSandboxProvider is closed");
        }
        return new AcquiredHandle(createdEntry, created, created.state());
    }

    private void releaseCreatingAfterLostRace(SessionKey sessionKey, SandboxSession orphan, boolean destroyed) {
        synchronized (stateLock) {
            creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            if (!destroyed) {
                queuePendingDestroyLocked(sessionKey, orphan.state(), orphan);
            }
        }
    }

    /** Releases a reusable handle under sessionLock so stop() never races with concurrent tryResume(). */
    private void releaseReusableHandle(ManagedEntry entry, SandboxSession handleSession) {
        List<PendingDestroy> toDestroy = new ArrayList<>();
        List<SandboxSession> toStop = new ArrayList<>();
        boolean shouldStop = false;
        boolean entryDestroyScheduled;
        SessionLockSlot slot = lockSession(entry.sessionHash);
        try {
            synchronized (stateLock) {
                long now = nanoClock.getAsLong();
                boolean expired = isExpired(entry, now);
                if (handleSession.isTainted()) {
                    entry.tainted = true;
                }
                boolean wasDetachedActive = entry.detachedActive;
                entry.removeOpenSession(handleSession);
                decrementActiveHandlesLocked(entry);
                if (entry.activeHandles == 0) {
                    entry.clearOpenSessions();
                }
                entry.lastUsedNanos = now;
                if (entry.activeHandles == 0) {
                    boolean detached = reusableEntries.get(entry.sessionHash) != entry;
                    boolean healthy = !entry.isTainted() && !entry.destroyScheduled
                            && !wasDetachedActive && matchesPolicy(entry.state);
                    if (!options.destroyOnClose() && healthy) {
                        if (closed || expired) {
                            reusableEntries.remove(entry.sessionHash, entry);
                        }
                        shouldStop = true;
                    } else if (entry.isTainted() || closed || detached || expired || !matchesPolicy(entry.state)) {
                        reusableEntries.remove(entry.sessionHash, entry);
                        enqueueDestroyLocked(entry, toDestroy);
                    } else {
                        shouldStop = true;
                    }
                }
                collectIdleAndOverflowLocked(now, toDestroy, toStop, availableReusableTargetLocked());
                entryDestroyScheduled = entry.destroyScheduled;
            }
            if (shouldStop && !entryDestroyScheduled) {
                stopQuietly(handleSession);
                toStop.removeIf(session -> session == handleSession);
            }
        } finally {
            unlockSession(entry.sessionHash, slot);
        }
        stopAllQuietly(toStop);
        destroyAllAndReleaseCapacity(toDestroy);
    }

    private void releaseNonReusableHandle(SessionKey sessionKey, SandboxSession session) {
        PendingDestroy pending = new PendingDestroy(sessionKey, session.state(), session);
        synchronized (stateLock) {
            detachedActiveSandboxes = Math.max(0, detachedActiveSandboxes - 1);
            pendingDestroys.put(session.state().sandboxId(), pending);
        }
        destroyAllAndReleaseCapacity(List.of(pending));
    }

    private SandboxSession createSessionWithSlot(SessionKey sessionKey, String workspaceId) {
        try {
            SandboxCreateRequest request = new SandboxCreateRequest(
                    sessionKey, workspaceId, policy, policyFingerprint, options.labels());
            SandboxSession session = backend.create(request);
            if (session == null) {
                throw SandboxException.ioFailure(
                        "Sandbox backend '" + backend.backendType() + "' returned null session on create", null);
            }
            return session;
        } catch (RuntimeException error) {
            synchronized (stateLock) {
                creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            }
            throw error;
        }
    }

    private SandboxSession tryResume(SandboxState state, CancellationToken cancellation) {
        cancellation.throwIfCancelled();
        try {
            return backend.resume(state);
        } catch (RuntimeException error) {
            if (error instanceof JaException ja && ja.errorCode() == JaErrorCode.CANCELLED) {
                throw ja;
            }
            LOG.debug("Sandbox resume failed for backend={} id={}; recreating",
                    state.backendType(), state.sandboxId(), error);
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
                confirmed.forEach(pendingDestroys::remove);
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
            LOG.warn("Failed to destroy sandbox backend={} id={}; retaining for retry",
                    entry.state().backendType(), entry.state().sandboxId(), error);
            return false;
        }
    }

    private boolean destroySessionOnly(SandboxSession session) {
        try {
            session.destroy();
            return true;
        } catch (RuntimeException error) {
            LOG.warn("Failed to destroy orphan sandbox backend={} id={}; retaining for retry",
                    session.state().backendType(), session.state().sandboxId(), error);
            return false;
        }
    }

    private void deleteStoreIfMatching(SessionKey sessionKey, String destroyedSandboxId) {
        try {
            stateStore.deleteIfMatches(sessionKey, destroyedSandboxId);
        } catch (RuntimeException error) {
            LOG.warn("Failed to delete sandbox state binding for id={}", destroyedSandboxId, error);
        }
    }

    private static void stopAllQuietly(List<SandboxSession> sessions) {
        for (SandboxSession session : sessions) {
            stopQuietly(session);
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
            long nowNanos, List<PendingDestroy> toDestroy, List<SandboxSession> toStop, int targetSize) {
        Iterator<ManagedEntry> iterator = reusableEntries.values().iterator();
        while (iterator.hasNext()) {
            ManagedEntry entry = iterator.next();
            if (entry.activeHandles != 0) {
                continue;
            }
            if (entry.isTainted() || !matchesPolicy(entry.state)) {
                iterator.remove();
                enqueueDestroyLocked(entry, toDestroy);
            } else if (isExpired(entry, nowNanos)) {
                iterator.remove();
                evictHealthyIdleLocked(entry, toDestroy, toStop);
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
            if (lru.isTainted() || !matchesPolicy(lru.state)) {
                enqueueDestroyLocked(lru, toDestroy);
            } else {
                evictHealthyIdleLocked(lru, toDestroy, toStop);
            }
        }
    }

    private void evictHealthyIdleLocked(
            ManagedEntry entry, List<PendingDestroy> toDestroy, List<SandboxSession> toStop) {
        if (options.destroyOnClose()) {
            enqueueDestroyLocked(entry, toDestroy);
        } else if (!entry.destroyScheduled && entry.session != null) {
            toStop.add(entry.session);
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

    private void queuePendingDestroyLocked(SessionKey sessionKey, SandboxState state, SandboxSession session) {
        pendingDestroys.put(state.sandboxId(), new PendingDestroy(sessionKey, state, session));
    }

    private void enqueueDestroyLocked(ManagedEntry entry, List<PendingDestroy> toDestroy) {
        if (!entry.destroyScheduled) {
            entry.destroyScheduled = true;
            PendingDestroy pending = new PendingDestroy(entry.sessionKey, entry.state, entry.session);
            pendingDestroys.put(entry.state.sandboxId(), pending);
            if (toDestroy != null) {
                toDestroy.add(pending);
            }
        }
    }

    private int managedCountLocked(int backendPendingCount) {
        return reusableEntries.size() + creatingSandboxes + detachedActiveSandboxes
                + pendingDestroys.size() + backendPendingCount;
    }

    private int availableReusableTargetLocked() {
        return availableReusableTargetLocked(backend.pendingCleanupCount());
    }

    private int availableReusableTargetLocked(int backendPendingCount) {
        return Math.max(0, options.maxActiveSandboxes() - creatingSandboxes
                - detachedActiveSandboxes - pendingDestroys.size() - backendPendingCount);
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
            throw new IllegalStateException("ManagedSandboxProvider is closed");
        }
    }

    private static long safeToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /** Immutable lifecycle options governing {@link ManagedSandboxProvider}. */
    public record Options(
            int maxActiveSandboxes,
            Duration idleTtl,
            boolean reuseSandbox,
            String workspaceIdPrefix,
            Map<String, String> labels,
            String policyFingerprint,
            boolean closeBackendOnClose,
            boolean destroyOnClose) {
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

        public Options withPolicyFingerprint(String value) {
            return new Options(maxActiveSandboxes, idleTtl, reuseSandbox, workspaceIdPrefix,
                    labels, value, closeBackendOnClose, destroyOnClose);
        }

        @Override
        public Map<String, String> labels() {
            return Map.copyOf(labels);
        }

        public static Options defaults() {
            return new Options(DEFAULT_MAX_ACTIVE_SANDBOXES, DEFAULT_IDLE_TTL, true, null,
                    Map.of(), null, true, true);
        }

        public static Builder builder() {
            return new Builder();
        }

        String workspaceIdPrefix(String backendType) {
            return workspaceIdPrefix != null ? workspaceIdPrefix : backendType + "-sandbox-";
        }
    }

    /** Mutable builder for {@link Options}. */
    public static final class Builder {
        private int maxActiveSandboxes = DEFAULT_MAX_ACTIVE_SANDBOXES;
        private Duration idleTtl = DEFAULT_IDLE_TTL;
        private boolean reuseSandbox = true;
        private String workspaceIdPrefix;
        private Map<String, String> labels = new LinkedHashMap<>();
        private String policyFingerprint;
        private boolean closeBackendOnClose = true;
        private boolean destroyOnClose = true;

        private Builder() {
        }

        public Builder maxActiveSandboxes(int value) {
            this.maxActiveSandboxes = value;
            return this;
        }

        public Builder idleTtl(Duration value) {
            this.idleTtl = value;
            return this;
        }

        public Builder reuseSandbox(boolean value) {
            this.reuseSandbox = value;
            return this;
        }

        public Builder workspaceIdPrefix(String value) {
            this.workspaceIdPrefix = value;
            return this;
        }

        public Builder labels(Map<String, String> value) {
            Objects.requireNonNull(value, "labels");
            this.labels = new LinkedHashMap<>(value);
            return this;
        }

        public Builder policyFingerprint(String value) {
            this.policyFingerprint = value;
            return this;
        }

        public Builder closeBackendOnClose(boolean value) {
            this.closeBackendOnClose = value;
            return this;
        }

        public Builder destroyOnClose(boolean value) {
            this.destroyOnClose = value;
            return this;
        }

        public Options build() {
            return new Options(maxActiveSandboxes, idleTtl, reuseSandbox, workspaceIdPrefix,
                    labels, policyFingerprint, closeBackendOnClose, destroyOnClose);
        }
    }

    private record AcquiredHandle(ManagedEntry entry, SandboxSession session, SandboxState state) {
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
        private final IdentityHashMap<SandboxSession, Integer> openSessions = new IdentityHashMap<>();
        private SandboxState state;
        private SandboxSession session;
        private int activeHandles;
        private long lastUsedNanos;
        private boolean tainted;
        private boolean destroyScheduled;
        private boolean detachedActive;

        private ManagedEntry(
                SessionKey sessionKey, String sessionHash, SandboxState state,
                SandboxSession session, long nowNanos) {
            this.sessionKey = sessionKey;
            this.sessionHash = sessionHash;
            this.state = state;
            this.session = session;
            this.lastUsedNanos = nowNanos;
        }

        private void addOpenSession(SandboxSession leasedSession) {
            if (leasedSession != null) {
                openSessions.merge(leasedSession, 1, Integer::sum);
            }
        }

        private void removeOpenSession(SandboxSession leasedSession) {
            if (leasedSession == null) {
                return;
            }
            Integer count = openSessions.get(leasedSession);
            if (count == null) {
                return;
            }
            if (count <= 1) {
                openSessions.remove(leasedSession);
            } else {
                openSessions.put(leasedSession, count - 1);
            }
        }

        private void clearOpenSessions() {
            openSessions.clear();
        }

        private boolean isTainted() {
            if (tainted || (session != null && session.isTainted())) {
                return true;
            }
            for (SandboxSession open : openSessions.keySet()) {
                if (open.isTainted()) {
                    return true;
                }
            }
            return false;
        }
    }
}
