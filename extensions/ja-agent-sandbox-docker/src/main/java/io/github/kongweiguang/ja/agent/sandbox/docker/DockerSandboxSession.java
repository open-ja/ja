/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.docker;

import io.github.kongweiguang.ja.agent.workspace.WorkspaceFiles;
import io.github.kongweiguang.ja.agent.workspace.command.CommandExecutor;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSession;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxState;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@link SandboxSession} handle bound to a single Docker container.
 *
 * <p>{@link #stop()} detaches the local handle without stopping or removing the container so
 * {@code ManagedSandboxWorkspaceProvider} can reuse it across calls. {@link #destroy()} invokes
 * idempotent container removal via {@link DockerSandboxBackend}.
 *
 * @author kongweiguang
 */
public final class DockerSandboxSession implements SandboxSession {
    private final SandboxState state;
    private final WorkspaceFiles files;
    private final CommandExecutor commands;
    private final Runnable destroyer;
    private final AtomicBoolean tainted = new AtomicBoolean(false);
    private final AtomicBoolean destroyed = new AtomicBoolean(false);
    private final Object destroyLock = new Object();

    DockerSandboxSession(
            SandboxState state,
            WorkspaceFiles files,
            CommandExecutor commands,
            Runnable destroyer) {
        this.state = Objects.requireNonNull(state, "state");
        this.files = Objects.requireNonNull(files, "files");
        this.commands = commands;
        this.destroyer = Objects.requireNonNull(destroyer, "destroyer");
    }

    /** Returns the immutable {@link SandboxState} describing this Docker container. */
    @Override
    public SandboxState state() {
        return state;
    }

    /** Returns the container-backed logical filesystem port. */
    @Override
    public WorkspaceFiles files() {
        return files;
    }

    /** Returns the container-backed command executor, or {@code null} when disabled by policy. */
    @Override
    public CommandExecutor commands() {
        return commands;
    }

    /** Returns whether an ambiguous command failure tainted this container against reuse. */
    @Override
    public boolean isTainted() {
        return tainted.get();
    }

    /** Marks this container tainted so the manager destroys rather than reuses it on release. */
    void markTainted() {
        tainted.set(true);
    }

    /** Releases only the local handle while keeping the container running for reuse. */
    @Override
    public void stop() {
        // Container stays alive for subsequent resume/reuse until destroy() is called.
    }

    /**
     * Force-removes the backing Docker container idempotently.
     *
     * <p>Marks the session destroyed only after {@code destroyer} confirms removal so transient
     * daemon failures remain retryable without leaking containers or falsely freeing quota slots.
     */
    @Override
    public void destroy() {
        if (destroyed.get()) {
            return;
        }
        synchronized (destroyLock) {
            if (destroyed.get()) {
                return;
            }
            destroyer.run();
            destroyed.set(true);
        }
    }
}
