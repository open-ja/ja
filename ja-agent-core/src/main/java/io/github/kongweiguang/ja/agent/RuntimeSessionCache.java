/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Bounded in-memory cache of {@link AgentSession} facades with LRU idle eviction, admission
 * pinning, and concurrent open mutex synchronization.
 *
 * <p>Active, suspended, unknown, or compacting sessions are never evicted because
 * {@link AgentSession#tryClaimIdleForEviction()} refuses to claim them. The mutex around
 * {@link #publishSessionIfOpen} ensures teardown never leaves newly published facades orphaned.
 *
 * @author kongweiguang
 */
final class RuntimeSessionCache {
    private static final String DEFAULT_TITLE = "New session";

    private final AgentStore store;
    private final ToolOutputStore toolOutputStore;
    private final RuntimeLifecycleManager lifecycle;
    private final int maxCachedSessions;
    private final Supplier<AgentSession.SessionDependencies> dependenciesSupplier;
    private final ConcurrentHashMap<SessionKey, AgentSession> sessions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<AgentSession, Long> sessionAccessOrder =
            new ConcurrentHashMap<>();
    private final AtomicLong accessSequence = new AtomicLong();
    private final Object sessionLifecycleLock = new Object();
    private final Object evictionLock = new Object();

    /** Creates a bounded session facade cache backed by {@code store}. */
    RuntimeSessionCache(
            AgentStore store,
            RuntimeLifecycleManager lifecycle,
            int maxCachedSessions,
            Supplier<AgentSession.SessionDependencies> dependenciesSupplier) {
        this(store, null, lifecycle, maxCachedSessions, dependenciesSupplier);
    }

    /** Creates a bounded session facade cache backed by {@code store} and optional {@code toolOutputStore}. */
    RuntimeSessionCache(
            AgentStore store,
            ToolOutputStore toolOutputStore,
            RuntimeLifecycleManager lifecycle,
            int maxCachedSessions,
            Supplier<AgentSession.SessionDependencies> dependenciesSupplier) {
        this.store = Objects.requireNonNull(store, "store");
        this.toolOutputStore = toolOutputStore;
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
        this.maxCachedSessions = maxCachedSessions;
        this.dependenciesSupplier = Objects.requireNonNull(dependenciesSupplier, "dependenciesSupplier");
    }

    /** Returns the cached facade for {@code key} without hitting the store or updating LRU order. */
    AgentSession getCached(SessionKey key) {
        return sessions.get(key);
    }

    /** Returns a live view of cached sessions for periodic reconciliation and diagnostics. */
    Collection<AgentSession> values() {
        return sessions.values();
    }

    /** Returns an immutable snapshot of currently cached session facades. */
    List<AgentSession> snapshot() {
        return List.copyOf(sessions.values());
    }

    /** Counts cached sessions that are currently active (not idle). */
    int activeSessionCount() {
        int active = 0;
        for (AgentSession session : sessions.values()) {
            if (!session.isIdle()) {
                active++;
            }
        }
        return active;
    }

    /** Returns the configured maximum number of cached idle session facades. */
    int maxCachedSessions() {
        return maxCachedSessions;
    }

    /** Atomically detaches and clears all cached sessions for runtime shutdown. */
    List<AgentSession> detachAll() {
        synchronized (sessionLifecycleLock) {
            List<AgentSession> openSessions = List.copyOf(sessions.values());
            sessions.clear();
            sessionAccessOrder.clear();
            return openSessions;
        }
    }

    /** Opens or creates one session and caches its facade under {@link #maxCachedSessions()}. */
    AgentSession openSession(SessionKey key) {
        lifecycle.ensureOpen();
        Objects.requireNonNull(key, "key");
        return openSessionInternal(key, false, false);
    }

    /**
     * Opens or creates the session facade for a child run that already passed the runtime drain
     * barrier and was durably admitted, allowing dispatch handoff to finish if {@code DRAINING}
     * starts concurrently while still rejecting {@code CLOSING}/{@code CLOSED}.
     */
    AgentSession openSessionForAdmittedChild(SessionKey key) {
        lifecycle.ensureSessionStateAllowed(true);
        Objects.requireNonNull(key, "key");
        return openSessionInternal(key, false, true);
    }

    /** Opens and pins a child session facade so cache eviction cannot steal it before permit handoff. */
    AgentSession openPinnedSessionForAdmittedChild(SessionKey key) {
        lifecycle.ensureSessionStateAllowed(true);
        Objects.requireNonNull(key, "key");
        return openSessionInternal(key, true, true);
    }

    /** Opens and pins an existing durable session facade for resume/wakeup without eviction races. */
    Optional<AgentSession> openPinnedSessionForResume(SessionKey key) {
        if (lifecycle.isNotAccepting()) {
            return Optional.empty();
        }
        if (store.find(key).isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(openSessionInternal(key, true, false));
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.EXECUTION_REJECTED && lifecycle.isNotAccepting()) {
                return Optional.empty();
            }
            throw error;
        }
    }

    /** Returns an existing session facade by full tenant-scoped identity. */
    AgentSession getSession(SessionKey key) {
        lifecycle.ensureOpen();
        Objects.requireNonNull(key, "key");
        AgentSession cached = sessions.get(key);
        if (cached != null) {
            touchSession(cached);
            return cached;
        }
        SessionSnapshot snapshot = store.find(key)
                .orElseThrow(() -> new SessionNotFoundException(key.sessionId()));
        if (!snapshot.key().equals(key)) {
            throw new SessionConflictException(
                    key.sessionId(), "Session identity mismatch for requested tenant or user");
        }
        AgentSession session = publishSessionIfOpen(key, snapshot.key(), false);
        evictIdleSessionsIfNeeded(key);
        return session;
    }

    /** Returns an existing session facade when present by full tenant-scoped identity. */
    Optional<AgentSession> findSession(SessionKey key) {
        lifecycle.ensureOpen();
        Objects.requireNonNull(key, "key");
        AgentSession cached = sessions.get(key);
        if (cached != null) {
            lifecycle.ensureOpen();
            touchSession(cached);
            return Optional.of(cached);
        }
        Optional<SessionSnapshot> snapshot = store.find(key);
        if (snapshot.isEmpty()) {
            return Optional.empty();
        }
        if (!snapshot.get().key().equals(key)) {
            throw new SessionConflictException(
                    key.sessionId(), "Session identity mismatch for requested tenant or user");
        }
        AgentSession session = publishSessionIfOpen(key, snapshot.get().key(), false);
        evictIdleSessionsIfNeeded(key);
        return Optional.of(session);
    }

    /** Closes a cached facade and permanently purges the idle session from the durable store. */
    void deleteSession(SessionKey key) {
        lifecycle.ensureOpen();
        Objects.requireNonNull(key, "key");
        AgentSession session = sessions.remove(key);
        if (session != null) {
            sessionAccessOrder.remove(session);
            session.close();
        }
        store.purge(key);
        if (toolOutputStore != null) {
            toolOutputStore.deleteBySession(key);
        }
    }

    /** Removes a closed facade without affecting durable store state. */
    void removeSession(AgentSession session) {
        sessions.remove(session.key(), session);
        sessionAccessOrder.remove(session);
    }

    /** Shared session facade lookup/creation helper with optional atomic eviction pinning. */
    private AgentSession openSessionInternal(
            SessionKey key, boolean pinForAdmission, boolean allowDraining) {
        for (int attempt = 0; attempt < 4; attempt++) {
            AgentSession session = sessions.get(key);
            if (session != null) {
                lifecycle.ensureSessionStateAllowed(allowDraining);
                touchSession(session);
            } else {
                SessionKey canonicalKey = resolveOrCreateSessionKey(key, allowDraining);
                session = publishSessionIfOpen(key, canonicalKey, allowDraining);
            }
            if (pinForAdmission && !session.tryPinForAdmission()) {
                sessions.remove(key, session);
                continue;
            }
            try {
                evictIdleSessionsIfNeeded(key);
            } catch (RuntimeException error) {
                if (pinForAdmission) {
                    session.unpinForAdmission();
                }
                throw error;
            }
            return session;
        }
        throw JaException.runAdmissionOutcomeUnknown(
                "Session '" + key.sessionId() + "' remained closing during admission handoff",
                null);
    }

    /** Resolves or creates the durable session key outside {@code sessionLifecycleLock}. */
    private SessionKey resolveOrCreateSessionKey(SessionKey requested, boolean allowDraining) {
        Optional<SessionSnapshot> existing = store.find(requested);
        if (existing.isEmpty()) {
            lifecycle.ensureSessionStateAllowed(allowDraining);
            try {
                store.create(requested, DEFAULT_TITLE, Map.of());
                return requested;
            } catch (SessionConflictException conflict) {
                existing = store.find(requested);
                if (existing.isEmpty()) {
                    throw conflict;
                }
            }
        }
        if (!existing.get().key().equals(requested)) {
            throw new SessionConflictException(
                    requested.sessionId(),
                    "Session identity is already bound to a different tenant or user");
        }
        return existing.get().key();
    }

    /** Atomically publishes a session facade only if shutdown teardown has not begun. */
    private AgentSession publishSessionIfOpen(
            SessionKey key, SessionKey canonicalKey, boolean allowDraining) {
        synchronized (sessionLifecycleLock) {
            lifecycle.ensureSessionStateAllowed(allowDraining);
            AgentSession session = sessions.computeIfAbsent(
                    key, ignored -> new AgentSession(canonicalKey, dependenciesSupplier.get()));
            touchSession(session);
            return session;
        }
    }

    /** Records the latest access sequence for LRU idle-session eviction. */
    private void touchSession(AgentSession session) {
        sessions.computeIfPresent(session.key(), (ignored, current) -> {
            if (current == session) {
                sessionAccessOrder.put(session, accessSequence.incrementAndGet());
            }
            return current;
        });
    }

    /**
     * Evicts least-recently-used idle session facades when the cache exceeds
     * {@link #maxCachedSessions()}, leaving active, suspended, unknown, or compacting sessions pinned.
     */
    private void evictIdleSessionsIfNeeded(SessionKey protectedKey) {
        if (sessions.size() <= maxCachedSessions) {
            return;
        }
        List<AgentSession> evicted = new ArrayList<>();
        try {
            synchronized (evictionLock) {
                int excess = sessions.size() - maxCachedSessions;
                if (excess <= 0) {
                    return;
                }
                List<Map.Entry<SessionKey, AgentSession>> candidates = new ArrayList<>(sessions.entrySet());
                candidates.sort(Comparator.comparingLong(
                        entry -> sessionAccessOrder.getOrDefault(entry.getValue(), 0L)));
                for (Map.Entry<SessionKey, AgentSession> entry : candidates) {
                    if (excess <= 0) {
                        break;
                    }
                    SessionKey candidateKey = entry.getKey();
                    if (candidateKey.equals(protectedKey)) {
                        continue;
                    }
                    AgentSession candidate = entry.getValue();
                    if (!candidate.tryClaimIdleForEviction()) {
                        continue;
                    }
                    evicted.add(candidate);
                    if (sessions.remove(candidateKey, candidate)) {
                        sessionAccessOrder.remove(candidate);
                        excess--;
                    }
                }
            }
        } finally {
            for (AgentSession session : evicted) {
                RuntimeLifecycleManager.closeQuietly(
                        "evictedSession:" + session.key().sessionId(), session::finishEvictedClose);
            }
        }
    }
}
