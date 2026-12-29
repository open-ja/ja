/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.backend;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link SandboxStateStore} suited for single-node deployments and tests.
 *
 * @author kongweiguang
 */
public final class InMemorySandboxStateStore implements SandboxStateStore {
    private final ConcurrentHashMap<SessionKey, SandboxState> states = new ConcurrentHashMap<>();

    /** Stores {@code state} under {@code sessionKey}, replacing any previous binding. */
    @Override
    public void save(SessionKey sessionKey, SandboxState state) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(state, "state");
        states.put(sessionKey, state);
    }

    /** Atomically binds {@code state} to {@code sessionKey} if absent via {@link ConcurrentHashMap#putIfAbsent}. */
    @Override
    public Optional<SandboxState> putIfAbsent(SessionKey sessionKey, SandboxState state) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(state, "state");
        return Optional.ofNullable(states.putIfAbsent(sessionKey, state));
    }

    /** Returns the stored {@link SandboxState} for {@code sessionKey}, if present. */
    @Override
    public Optional<SandboxState> find(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return Optional.ofNullable(states.get(sessionKey));
    }

    /** Deletes the stored binding for {@code sessionKey}, if any. */
    @Override
    public void delete(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        states.remove(sessionKey);
    }

    /**
     * Atomically removes the binding for {@code sessionKey} when its sandbox ID matches
     * {@code expectedSandboxId}, retrying if a concurrent writer swaps the mapped entry.
     */
    @Override
    public boolean deleteIfMatches(SessionKey sessionKey, String expectedSandboxId) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(expectedSandboxId, "expectedSandboxId");
        while (true) {
            SandboxState current = states.get(sessionKey);
            if (current == null || !expectedSandboxId.equals(current.sandboxId())) {
                return false;
            }
            if (states.remove(sessionKey, current)) {
                return true;
            }
        }
    }

    /** Returns the number of session bindings currently retained in memory. */
    public int size() {
        return states.size();
    }
}
