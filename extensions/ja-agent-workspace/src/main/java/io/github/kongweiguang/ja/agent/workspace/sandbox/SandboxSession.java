/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

import io.github.kongweiguang.ja.agent.workspace.WorkspaceFiles;
import io.github.kongweiguang.ja.agent.workspace.command.CommandExecutor;

/**
 * Active handle to a provisioned sandbox instance distinguishing soft release from termination.
 *
 * <p>{@link #stop()} releases local resources while permitting the remote container or Pod to stay
 * alive for reuse or resumption. {@link #destroy()} terminates the remote resource permanently.
 *
 * @author kongweiguang
 */
public interface SandboxSession extends AutoCloseable {
    /** Returns the immutable {@link SandboxState} identifying this sandbox instance. */
    SandboxState state();

    /** Returns the logical filesystem port bound to this sandbox. */
    WorkspaceFiles files();

    /** Returns the command execution port bound to this sandbox, or {@code null} when disabled. */
    CommandExecutor commands();

    /**
     * Reports whether an ambiguous timeout, disconnect, or cancellation compromised this session's
     * isolation so {@link ManagedSandboxWorkspaceProvider} destroys rather than reuses it.
     */
    default boolean isTainted() {
        return false;
    }

    /** Releases local handles without terminating the underlying sandbox instance. */
    void stop();

    /** Permanently terminates the underlying remote container, Pod, or sandbox instance. */
    void destroy();

    /** Delegates to {@link #stop()} so try-with-resources never destroys reusable sandboxes implicitly. */
    @Override
    default void close() {
        stop();
    }
}
