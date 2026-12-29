/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Optional;

/**
 * Persistence port binding a {@link SessionKey} to its active {@link SandboxState}.
 *
 * <p>Single-node runtimes default to {@link InMemorySandboxStateStore}. Multi-replica clusters can
 * plug in a JDBC or Redis implementation so requests routed to different nodes resume the same
 * remote sandbox instance.
 *
 * @author kongweiguang
 */
public interface SandboxStateStore {
    /** Persists or replaces the sandbox state bound to {@code sessionKey}. */
    void save(SessionKey sessionKey, SandboxState state);

    /** Returns the sandbox state currently bound to {@code sessionKey}, if any. */
    Optional<SandboxState> find(SessionKey sessionKey);

    /** Removes any sandbox state bound to {@code sessionKey}. */
    void delete(SessionKey sessionKey);
}
