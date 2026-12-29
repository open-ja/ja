/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.backend;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Optional;

/**
 * Persistence port binding a {@link SessionKey} to its active {@link SandboxState}.
 *
 * <p>Single-node runtimes default to {@link InMemorySandboxStateStore}. Multi-replica clusters can
 * plug in a JDBC or Redis implementation so requests routed to different nodes resume the same
 * remote sandbox instance. Implementations must enforce atomic conditional semantics for both
 * {@link #putIfAbsent} and {@link #deleteIfMatches} so concurrent replicas never overwrite or
 * delete another replica's active binding.
 *
 * @author kongweiguang
 */
public interface SandboxStateStore {
    /** Persists or replaces the sandbox state bound to {@code sessionKey}. */
    void save(SessionKey sessionKey, SandboxState state);

    /**
     * Atomically binds {@code state} to {@code sessionKey} only if no binding currently exists.
     *
     * <p>Returns {@link Optional#empty()} when this call established the binding, or the existing
     * winner state when another caller or replica already bound {@code sessionKey}. Implementations
     * must use an atomic conditional write (for example a database unique constraint / CAS update
     * or Redis {@code SETNX}); no non-atomic default fallback is provided.
     */
    Optional<SandboxState> putIfAbsent(SessionKey sessionKey, SandboxState state);

    /** Returns the sandbox state currently bound to {@code sessionKey}, if any. */
    Optional<SandboxState> find(SessionKey sessionKey);

    /** Removes any sandbox state bound to {@code sessionKey}. */
    void delete(SessionKey sessionKey);

    /**
     * Atomically removes the binding for {@code sessionKey} only if its stored sandbox ID matches
     * {@code expectedSandboxId}.
     *
     * <p>Returns {@code true} only when a matching binding existed and was removed by this call.
     * Implementations must perform the compare-and-delete atomically so cleaning up a stale or
     * evicted sandbox never erases a newer binding written concurrently by another replica.
     */
    boolean deleteIfMatches(SessionKey sessionKey, String expectedSandboxId);
}
