/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.local;

import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxFiles;
import io.github.kongweiguang.ja.sandbox.command.CommandExecutor;
import java.util.Objects;
import java.util.Optional;

/**
 * Local directory-backed {@link Sandbox} handle exposing confined files and optional commands.
 *
 * @author kongweiguang
 */
final class LocalSandbox implements Sandbox {
    private final String id;
    private final SandboxFiles files;
    private final CommandExecutor commands;

    LocalSandbox(String id, SandboxFiles files, CommandExecutor commands) {
        this.id = Objects.requireNonNull(id, "id");
        this.files = Objects.requireNonNull(files, "files");
        this.commands = commands;
    }

    /** Returns the hashed workspace identifier without revealing raw host paths or session IDs. */
    @Override
    public String id() {
        return id;
    }

    /** Returns the confined local filesystem port. */
    @Override
    public SandboxFiles files() {
        return files;
    }

    /** Returns the local command executor only when explicitly enabled by policy. */
    @Override
    public Optional<CommandExecutor> commands() {
        return Optional.ofNullable(commands);
    }
}
