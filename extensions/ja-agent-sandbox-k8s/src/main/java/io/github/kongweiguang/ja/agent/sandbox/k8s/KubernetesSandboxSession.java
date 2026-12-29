/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import io.github.kongweiguang.ja.agent.workspace.WorkspaceFiles;
import io.github.kongweiguang.ja.agent.workspace.command.CommandExecutor;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSession;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxState;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@link SandboxSession} handle attached to a single Kubernetes sandbox Pod.
 *
 * <p>{@link #stop()} releases local state without deleting the Pod so subsequent turns or replicas
 * can resume the same Pod via {@link KubernetesSandboxBackend#resume(SandboxState)}.
 * {@link #destroy()} deletes the Pod idempotently with the configured grace period.
 *
 * @author kongweiguang
 */
public final class KubernetesSandboxSession implements SandboxSession {
    private final SandboxState state;
    private final WorkspaceFiles files;
    private final CommandExecutor commands;
    private final Runnable destroyer;
    private final AtomicBoolean tainted = new AtomicBoolean(false);
    private final AtomicBoolean destroyed = new AtomicBoolean(false);
    private final Object destroyLock = new Object();

    KubernetesSandboxSession(
            SandboxState state,
            WorkspaceFiles files,
            CommandExecutor commands,
            Runnable destroyer) {
        this.state = Objects.requireNonNull(state, "state");
        this.files = Objects.requireNonNull(files, "files");
        this.commands = commands;
        this.destroyer = Objects.requireNonNull(destroyer, "destroyer");
    }

    /** Returns the immutable {@link SandboxState} describing this sandbox Pod. */
    @Override
    public SandboxState state() {
        return state;
    }

    /** Returns the Pod-backed logical filesystem port. */
    @Override
    public WorkspaceFiles files() {
        return files;
    }

    /** Returns the Pod-backed command executor, or {@code null} when disabled by policy. */
    @Override
    public CommandExecutor commands() {
        return commands;
    }

    /** Returns whether an ambiguous exec timeout or disconnect tainted this Pod against reuse. */
    @Override
    public boolean isTainted() {
        return tainted.get();
    }

    /** Marks this Pod tainted so the lifecycle manager deletes instead of reusing it. */
    void markTainted() {
        tainted.set(true);
    }

    /** Detaches local session state without terminating the remote Pod. */
    @Override
    public void stop() {
        // Pod remains running for subsequent resume/reuse until destroy() is called.
    }

    /**
     * Deletes the remote sandbox Pod idempotently.
     *
     * <p>Marks the session destroyed only after {@code destroyer} succeeds so transient API
     * failures remain retryable without leaking Pods or falsely freeing quota slots.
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
