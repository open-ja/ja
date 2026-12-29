/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.backend;

import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxFiles;
import io.github.kongweiguang.ja.sandbox.command.CommandExecutor;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@link Sandbox} handle returned by {@link ManagedSandboxProvider} carrying the
 * underlying {@link SandboxState} snapshot for backend wrappers and observability.
 *
 * <p>{@link #close()} is idempotent and releases only this handle's lease; whether the backing
 * remote resource is stopped for reuse or destroyed immediately is governed by provider options.
 *
 * @author kongweiguang
 */
public final class ManagedSandbox implements Sandbox {
    private final String id;
    private final SandboxState state;
    private final SandboxFiles files;
    private final CommandExecutor commands;
    private final Runnable onClose;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    ManagedSandbox(
            String id,
            SandboxState state,
            SandboxFiles files,
            CommandExecutor commands,
            Runnable onClose) {
        this.id = Objects.requireNonNull(id, "id");
        this.state = Objects.requireNonNull(state, "state");
        this.files = Objects.requireNonNull(files, "files");
        this.commands = commands;
        this.onClose = Objects.requireNonNull(onClose, "onClose");
    }

    /** Returns the tenant-hashed logical workspace identifier. */
    @Override
    public String id() {
        return id;
    }

    /** Returns the immutable {@link SandboxState} backing this workspace handle. */
    public SandboxState state() {
        return state;
    }

    /** Returns the sandbox-backed logical filesystem port. */
    @Override
    public SandboxFiles files() {
        return files;
    }

    /** Returns the sandbox-backed command executor, or empty when disabled by policy. */
    @Override
    public Optional<CommandExecutor> commands() {
        return Optional.ofNullable(commands);
    }

    /** Releases this handle idempotently without throwing checked exceptions. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            onClose.run();
        }
    }
}
