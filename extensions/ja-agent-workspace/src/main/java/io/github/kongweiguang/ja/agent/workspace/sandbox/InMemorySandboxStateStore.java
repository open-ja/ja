/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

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

    /** Returns the number of session bindings currently retained in memory. */
    public int size() {
        return states.size();
    }
}
