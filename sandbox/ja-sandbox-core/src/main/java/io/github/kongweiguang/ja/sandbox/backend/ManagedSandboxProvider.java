/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.backend;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.SandboxProvider;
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
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reusable {@link SandboxProvider} managing sandbox lifecycle across any {@link SandboxBackend}.
 *
 * <p>Centralizes tenant-hashed workspace ID derivation, per-session locking, concurrent sandbox
 * quotas, idle TTL and LRU eviction, active-handle reference counting, policy fingerprint drift
 * detection, persistent state resume via {@link SandboxStateStore}, and clean {@code stop} vs
 * {@code destroy} semantics so individual container or cloud backends stay minimal.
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

    /** Creates a reusable provider with an {@link InMemorySandboxStateStore} and default options. */
    public ManagedSandboxProvider(SandboxBackend backend, SandboxPolicy policy) {
        this(backend, new InMemorySandboxStateStore(), policy, Options.defaults());
    }

    /** Creates a reusable provider using the caller-supplied {@link SandboxStateStore}. */
    public ManagedSandboxProvider(
            SandboxBackend backend, SandboxStateStore stateStore, SandboxPolicy policy) {
        this(backend, stateStore, policy, Options.defaults());
    }

    /** Creates a reusable provider configured with explicit lifecycle {@link Options}. */
    public ManagedSandboxProvider(
            SandboxBackend backend,
            SandboxStateStore stateStore,
            SandboxPolicy policy,
            Options options) {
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

    /** Returns the effective {@link SandboxPolicy} enforced across managed sandboxes. */
    @Override
    public SandboxPolicy policy() {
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

    /** Acquires a tenant-isolated {@link ManagedSandbox}, reusing or creating as needed. */
    @Override
    public Sandbox acquire(ToolCallContext context, CancellationToken cancellation) {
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
            AcquiredHandle handle = acquireReusable(sessionKey, sessionHash, workspaceId, paramToken);
            return new ManagedSandbox(
                    workspaceId,
                    handle.state(),
                    handle.session().files(),
                    handle.session().commands(),
                    () -> releaseReusableHandle(handle.entry(), handle.session()));
        }

        ensureOpen();
        reapPendingDestroys();
        reserveCreateSlot();
        SandboxSession session;
        try {
            session = createSession(sessionKey, workspaceId);
        } catch (RuntimeException error) {
            synchronized (stateLock) {
                creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            }
            throw error;
        }
        boolean closedAfterCreate;
        synchronized (stateLock) {
            creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            closedAfterCreate = closed;
            if (closedAfterCreate) {
                PendingDestroy pending = new PendingDestroy(sessionKey, session.state(), session);
                pendingDestroys.put(session.state().sandboxId(), pending);
            } else {
                detachedActiveSandboxes++;
            }
        }
        if (closedAfterCreate) {
            destroyAllAndReleaseCapacity(
                    List.of(new PendingDestroy(sessionKey, session.state(), session)));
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
            collectIdleAndOverflowLocked(
                    nanoClock.getAsLong(), toDestroy, toStop, availableReusableTargetLocked());
        }
        stopAllQuietly(toStop);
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

    /** Returns the static digest representing backend configuration and {@link SandboxPolicy}. */
    @Override
    public String policyFingerprint() {
        return policyFingerprint;
    }

    /**
     * Stops new acquisitions, either destroys every cached reusable sandbox ({@code destroyOnClose=true})
     * or drops local cache entries and stops idle handles without deleting remote sandboxes or
     * {@link SandboxStateStore} bindings ({@code destroyOnClose=false}), retries pending destroys,
     * and optionally closes the underlying {@link SandboxBackend}.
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
                        if (!entry.destroyScheduled) {
                            entry.destroyScheduled = true;
                            PendingDestroy pending =
                                    new PendingDestroy(entry.sessionKey, entry.state, entry.session);
                            pendingDestroys.put(entry.state.sandboxId(), pending);
                        }
                    }
                } else {
                    // Multi-replica shutdown: drop cache entries without destroying remote sandboxes
                    // or deleting shared stateStore bindings. Only idle handles are stopped here;
                    // in-flight handles are stopped when released.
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
            SessionKey sessionKey,
            String sessionHash,
            String workspaceId,
            CancellationToken cancellation) {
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
                        if (existing.activeHandles == 0
                                && !existing.isTainted()
                                && matchesPolicy(existing.state)
                                && !existing.detachedActive) {
                            reusableEntries.remove(sessionHash, existing);
                            evictHealthyIdleLocked(existing, staleDestroys, staleStops);
                        } else {
                            detachLocked(existing, staleDestroys);
                            if (staleDestroys.isEmpty()) {
                                detachedStaleSandboxId = existing.state.sandboxId();
                            }
                        }
                    } else {
                        // Reserve handle count before dropping stateLock so concurrent eviction cannot
                        // destroy it. Do not add existing.session to openSessions until tryResume returns
                        // the actual session leased by this handle.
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
                            if (options.destroyOnClose()
                                    || candidate.isTainted()
                                    || candidate.destroyScheduled
                                    || wasDetachedActive
                                    || !matchesPolicy(candidate.state)) {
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
                    // Destruction is deferred while an existing handle stays open; clear the stale
                    // state binding now so the replacement claim does not contend with it.
                    deleteStoreIfMatching(sessionKey, candidate.state.sandboxId());
                }
                destroyAllAndReleaseCapacity(postResumeDestroys);
            } else {
                // Attempt cross-node resume when stateStore already holds a binding for this session.
                Optional<SandboxState> stored = stateStore.find(sessionKey);
                if (stored.isPresent()) {
                    SandboxState persisted = stored.get();
                    if (matchesPolicy(persisted)) {
                        SandboxSession resumed = tryResume(persisted, cancellation);
                        if (resumed != null && !resumed.isTainted()) {
                            ManagedEntry adopted = tryAdoptResumed(sessionKey, sessionHash, resumed);
                            if (adopted != null) {
                                return new AcquiredHandle(adopted, resumed, resumed.state());
                            }
                            stopQuietly(resumed);
                            throw SandboxException.limitExceeded(
                                    "Sandbox capacity exhausted (maxActiveSandboxes="
                                            + options.maxActiveSandboxes() + ")");
                        }
                    }
                    // Policy drifted or resume failed: destroy old instance and delete matching store entry.
                    destroyOrTrackPending(sessionKey, persisted, null);
                }
            }

            // One bounded retry handles the rare case where a concurrent replica wrote a stale
            // binding between our miss and putIfAbsent claim.
            for (int attempt = 0; attempt < 2; attempt++) {
                reserveCreateSlot();

                SandboxSession created;
                try {
                    created = createSession(sessionKey, workspaceId);
                } catch (RuntimeException error) {
                    synchronized (stateLock) {
                        creatingSandboxes = Math.max(0, creatingSandboxes - 1);
                    }
                    throw error;
                }

                // Check closed before calling putIfAbsent so a closing provider does not leave a
                // new dangling binding in the shared stateStore.
                boolean closedBeforeClaim;
                synchronized (stateLock) {
                    closedBeforeClaim = closed;
                    if (closedBeforeClaim) {
                        creatingSandboxes = Math.max(0, creatingSandboxes - 1);
                        PendingDestroy pending = new PendingDestroy(sessionKey, created.state(), created);
                        pendingDestroys.put(created.state().sandboxId(), pending);
                    }
                }
                if (closedBeforeClaim) {
                    destroyAllAndReleaseCapacity(
                            List.of(new PendingDestroy(sessionKey, created.state(), created)));
                    throw new IllegalStateException("ManagedSandboxProvider is closed");
                }

                Optional<SandboxState> existingWinner;
                try {
                    existingWinner = stateStore.putIfAbsent(sessionKey, created.state());
                } catch (RuntimeException error) {
                    // Use destroyOne so if the store committed before throwing, only our matching
                    // sandboxId is deleted and another replica's binding is never touched.
                    boolean destroyed = destroyOne(new PendingDestroy(sessionKey, created.state(), created));
                    releaseCreatingAfterLostRace(sessionKey, created, destroyed);
                    throw error;
                }

                if (existingWinner.isEmpty()) {
                    return registerCreatedWinner(sessionKey, sessionHash, created);
                }

                SandboxState winner = existingWinner.get();
                // Destroy our losing orphan directly without touching the winner's store binding.
                boolean orphanDestroyed = destroySessionOnly(created);
                releaseCreatingAfterLostRace(sessionKey, created, orphanDestroyed);
                synchronized (stateLock) {
                    ensureOpen();
                }

                if (matchesPolicy(winner)) {
                    SandboxSession resumed = tryResume(winner, cancellation);
                    if (resumed != null && !resumed.isTainted()) {
                        ManagedEntry adopted = tryAdoptResumed(sessionKey, sessionHash, resumed);
                        if (adopted != null) {
                            return new AcquiredHandle(adopted, resumed, resumed.state());
                        }
                        stopQuietly(resumed);
                        throw SandboxException.limitExceeded(
                                "Sandbox capacity exhausted (maxActiveSandboxes="
                                        + options.maxActiveSandboxes() + ")");
                    }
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

    /**
     * Adopts a resumed cross-node sandbox using the same two-phase eviction pattern as
     * {@link #reserveCreateSlot()}: collect idle/overflow evictions under {@code stateLock},
     * execute stop/destroy outside the lock so confirmed destroys release {@code pendingDestroys},
     * and only then re-check capacity and register the adopted entry.
     */
    private ManagedEntry tryAdoptResumed(
            SessionKey sessionKey,
            String sessionHash,
            SandboxSession resumed) {
        List<PendingDestroy> evicted = new ArrayList<>();
        List<SandboxSession> toStop = new ArrayList<>();
        ManagedEntry adopted = null;
        int backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            ensureOpen();
            int targetSize = Math.max(0, availableReusableTargetLocked(backendPending) - 1);
            collectIdleAndOverflowLocked(nanoClock.getAsLong(), evicted, toStop, targetSize);
            if (managedCountLocked(backendPending) < options.maxActiveSandboxes()) {
                adopted = createAdoptedEntryLocked(sessionKey, sessionHash, resumed);
            }
        }
        stopAllQuietly(toStop);
        destroyAllAndReleaseCapacity(evicted);
        if (adopted != null) {
            return adopted;
        }
        backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            ensureOpen();
            if (managedCountLocked(backendPending) < options.maxActiveSandboxes()) {
                return createAdoptedEntryLocked(sessionKey, sessionHash, resumed);
            }
        }
        return null;
    }

    private ManagedEntry createAdoptedEntryLocked(
            SessionKey sessionKey, String sessionHash, SandboxSession resumed) {
        ManagedEntry entry = new ManagedEntry(
                sessionKey, sessionHash, resumed.state(), resumed, nanoClock.getAsLong());
        entry.activeHandles = 1;
        entry.addOpenSession(resumed);
        reusableEntries.put(sessionHash, entry);
        return entry;
    }

    private void reserveCreateSlot() {
        List<PendingDestroy> evicted = new ArrayList<>();
        List<SandboxSession> toStop = new ArrayList<>();
        boolean reserved = false;
        int backendPending = backend.pendingCleanupCount();
        synchronized (stateLock) {
            ensureOpen();
            int targetSize = Math.max(0, availableReusableTargetLocked(backendPending) - 1);
            collectIdleAndOverflowLocked(nanoClock.getAsLong(), evicted, toStop, targetSize);
            if (managedCountLocked(backendPending) < options.maxActiveSandboxes()) {
                creatingSandboxes++;
                reserved = true;
            }
        }
        stopAllQuietly(toStop);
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
            throw SandboxException.limitExceeded(
                    "Sandbox capacity exhausted (maxActiveSandboxes="
                            + options.maxActiveSandboxes() + ")");
        }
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
                    PendingDestroy pending = new PendingDestroy(sessionKey, created.state(), created);
                    pendingDestroys.put(created.state().sandboxId(), pending);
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
                destroyAllAndReleaseCapacity(
                        List.of(new PendingDestroy(sessionKey, created.state(), created)));
            } else {
                stopQuietly(created);
            }
            throw new IllegalStateException("ManagedSandboxProvider is closed");
        }
        return new AcquiredHandle(createdEntry, created, created.state());
    }

    private void releaseCreatingAfterLostRace(
            SessionKey sessionKey, SandboxSession orphan, boolean destroyed) {
        synchronized (stateLock) {
            creatingSandboxes = Math.max(0, creatingSandboxes - 1);
            if (!destroyed) {
                PendingDestroy pending = new PendingDestroy(sessionKey, orphan.state(), orphan);
                pendingDestroys.put(orphan.state().sandboxId(), pending);
            }
        }
    }

    /**
     * Releases a reusable handle while holding the session lock (acquired before {@code stateLock})
     * so {@code stop()} on this handle never races with a concurrent {@code tryResume()} for the
     * same session. Unrelated evicted entries are stopped and destroyed after releasing both locks.
     */
    private void releaseReusableHandle(ManagedEntry entry, SandboxSession handleSession) {
        List<PendingDestroy> toDestroy = new ArrayList<>();
        List<SandboxSession> toStop = new ArrayList<>();
        boolean shouldStop = false;
        boolean entryDestroyScheduled = false;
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
                    boolean healthy = !entry.isTainted()
                            && !entry.destroyScheduled
                            && !wasDetachedActive
                            && matchesPolicy(entry.state);
                    if (!options.destroyOnClose() && healthy) {
                        if (closed || expired) {
                            // Graceful multi-replica close or idle expiry detaches locally and stops
                            // only so other replicas can resume the remote sandbox.
                            reusableEntries.remove(entry.sessionHash, entry);
                        }
                        shouldStop = true;
                    } else if (entry.isTainted()
                            || closed
                            || detached
                            || expired
                            || !matchesPolicy(entry.state)) {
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

    /** Transitions a non-reusable active sandbox atomically to pending destroy before destroying it. */
    private void releaseNonReusableHandle(SessionKey sessionKey, SandboxSession session) {
        PendingDestroy pending = new PendingDestroy(sessionKey, session.state(), session);
        synchronized (stateLock) {
            detachedActiveSandboxes = Math.max(0, detachedActiveSandboxes - 1);
            pendingDestroys.put(session.state().sandboxId(), pending);
        }
        destroyAllAndReleaseCapacity(List.of(pending));
    }

    private SandboxSession createSession(SessionKey sessionKey, String workspaceId) {
        SandboxCreateRequest request = new SandboxCreateRequest(
                sessionKey, workspaceId, policy, policyFingerprint, options.labels());
        SandboxSession session = backend.create(request);
        if (session == null) {
            throw SandboxException.ioFailure(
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

    private boolean destroySessionOnly(SandboxSession session) {
        try {
            session.destroy();
            return true;
        } catch (RuntimeException error) {
            LOG.warn(
                    "Failed to destroy orphan sandbox backend={} id={}; retaining for retry",
                    session.state().backendType(),
                    session.state().sandboxId(),
                    error);
            return false;
        }
    }

    /** Atomically removes the state binding only when it still points at {@code destroyedSandboxId}. */
    private void deleteStoreIfMatching(SessionKey sessionKey, String destroyedSandboxId) {
        try {
            stateStore.deleteIfMatches(sessionKey, destroyedSandboxId);
        } catch (RuntimeException error) {
            LOG.warn(
                    "Failed to delete sandbox state binding for id={}",
                    destroyedSandboxId,
                    error);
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
            long nowNanos,
            List<PendingDestroy> toDestroy,
            List<SandboxSession> toStop,
            int targetSize) {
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

    /**
     * Destroys evicted healthy idle entries when {@code destroyOnClose=true}, or only queues a
     * local session stop when {@code destroyOnClose=false} so multi-replica sandboxes remain
     * resumable from the shared state store.
     */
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

    /**
     * Immutable lifecycle options governing {@link ManagedSandboxProvider}.
     *
     * @author kongweiguang
     * @param maxActiveSandboxes maximum concurrent sandboxes (active, idle, creating, or pending destroy)
     * @param idleTtl duration an unused reusable sandbox may remain idle before eviction
     * @param reuseSandbox whether sandboxes are cached per session ({@code true}) or destroyed on handle close
     * @param workspaceIdPrefix optional prefix for tenant-hashed workspace IDs; {@code null} uses backend type
     * @param labels immutable labels forwarded to {@link SandboxCreateRequest}
     * @param policyFingerprint optional override digest; {@code null} computes from backend type and policy
     * @param closeBackendOnClose whether {@link #close()} also closes the supplied {@link SandboxBackend}
     * @param destroyOnClose whether {@link #close()} destroys cached sandboxes and deletes their
     *     {@link SandboxStateStore} bindings ({@code true} for single-node Docker; set {@code false}
     *     for multi-replica deployments sharing remote sandboxes)
     */
    public record Options(
            int maxActiveSandboxes,
            Duration idleTtl,
            boolean reuseSandbox,
            String workspaceIdPrefix,
            Map<String, String> labels,
            String policyFingerprint,
            boolean closeBackendOnClose,
            boolean destroyOnClose) {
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

        /**
         * Returns a copy of these options with {@code policyFingerprint} replaced while preserving
         * every other lifecycle option (such as {@code destroyOnClose}).
         */
        public Options withPolicyFingerprint(String value) {
            return new Options(
                    maxActiveSandboxes,
                    idleTtl,
                    reuseSandbox,
                    workspaceIdPrefix,
                    labels,
                    value,
                    closeBackendOnClose,
                    destroyOnClose);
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
                    true,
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
        private boolean destroyOnClose = true;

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

        /**
         * Controls whether closing the provider destroys cached reusable sandboxes and deletes
         * their {@link SandboxStateStore} bindings ({@code true} by default).
         */
        public Builder destroyOnClose(boolean value) {
            this.destroyOnClose = value;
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
                    closeBackendOnClose,
                    destroyOnClose);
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

        /** Increments the lease count for {@code leasedSession} using reference identity. */
        private void addOpenSession(SandboxSession leasedSession) {
            if (leasedSession != null) {
                openSessions.merge(leasedSession, 1, Integer::sum);
            }
        }

        /** Decrements the lease count for {@code leasedSession}, removing it when unreferenced. */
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

        /** Clears all tracked leased sessions when no active handles remain. */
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
