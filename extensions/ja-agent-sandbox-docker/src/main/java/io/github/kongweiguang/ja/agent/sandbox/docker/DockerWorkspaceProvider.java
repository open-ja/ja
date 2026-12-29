/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.docker;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.workspace.Workspace;
import io.github.kongweiguang.ja.agent.workspace.WorkspacePolicy;
import io.github.kongweiguang.ja.agent.workspace.WorkspaceProvider;
import io.github.kongweiguang.ja.agent.workspace.sandbox.InMemorySandboxStateStore;
import io.github.kongweiguang.ja.agent.workspace.sandbox.ManagedSandboxWorkspace;
import io.github.kongweiguang.ja.agent.workspace.sandbox.ManagedSandboxWorkspaceProvider;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSessionIdentity;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * {@link WorkspaceProvider} isolating each session's workspace files and commands inside a Docker
 * container managed through {@link DockerSandboxBackend} and
 * {@link ManagedSandboxWorkspaceProvider}.
 *
 * <p>Preserves all existing constructors, public methods, container hardening flags, and
 * tenant-isolation invariants while delegating locking, quotas, idle TTL eviction, and policy drift
 * tracking to the shared workspace sandbox lifecycle manager.
 *
 * <p><strong>Isolation boundary:</strong> Only workspace file operations and commands submitted via
 * {@link Workspace} run inside containers. Host JVM {@code @JaTool} Java methods are never moved
 * into containers.
 *
 * @author kongweiguang
 */
public final class DockerWorkspaceProvider implements WorkspaceProvider {
    private final DockerSandboxOptions options;
    private final DockerSandboxBackend backend;
    private final ManagedSandboxWorkspaceProvider delegate;

    /** Creates a provider backed by {@link ProcessDockerCliRunner}. */
    public DockerWorkspaceProvider(DockerSandboxOptions options) {
        this(options, new ProcessDockerCliRunner());
    }

    /** Creates a provider backed by a caller-supplied {@link DockerCliRunner} (useful for tests). */
    public DockerWorkspaceProvider(DockerSandboxOptions options, DockerCliRunner cliRunner) {
        this(options, cliRunner, System::nanoTime);
    }

    /** Creates a provider with an injectable monotonic clock for deterministic TTL testing. */
    DockerWorkspaceProvider(
            DockerSandboxOptions options, DockerCliRunner cliRunner, LongSupplier nanoClock) {
        this.options = Objects.requireNonNull(options, "options");
        this.backend = new DockerSandboxBackend(options, Objects.requireNonNull(cliRunner, "cliRunner"));
        String policyFingerprint = SandboxSessionIdentity.sha256Hex(
                "v1|" + options.digest() + "|" + options.policy().fingerprint());
        ManagedSandboxWorkspaceProvider.Options lifecycleOptions =
                ManagedSandboxWorkspaceProvider.Options.builder()
                        .maxActiveSandboxes(options.maxReusableContainers())
                        .idleTtl(options.containerIdleTtl())
                        .reuseSandbox(options.reuseContainer())
                        .workspaceIdPrefix("docker-sandbox-")
                        .policyFingerprint(policyFingerprint)
                        .closeBackendOnClose(true)
                        .build();
        this.delegate = new ManagedSandboxWorkspaceProvider(
                backend,
                new InMemorySandboxStateStore(),
                options.policy(),
                lifecycleOptions,
                Objects.requireNonNull(nanoClock, "nanoClock"));
    }

    /** Returns the immutable sandbox options governing this provider. */
    public DockerSandboxOptions options() {
        return options;
    }

    /** Returns the {@link WorkspacePolicy} enforced by this provider. */
    @Override
    public WorkspacePolicy policy() {
        return options.policy();
    }

    /**
     * Returns the number of managed reusable containers currently tracked by this provider,
     * including entries being created, actively held, idle in the cache, detached while still
     * referenced by open handles, or awaiting confirmed removal.
     */
    public int activeContainerCount() {
        return delegate.activeSandboxCount();
    }

    /** Returns the unique instance identifier embedded in owned container names and labels. */
    String providerInstanceId() {
        return backend.providerInstanceId();
    }

    /** Acquires a session-isolated {@link DockerWorkspace}, creating a container if needed. */
    @Override
    public Workspace acquire(ToolCallContext context, CancellationToken cancellation) {
        Workspace acquired = delegate.acquire(context, cancellation);
        if (acquired instanceof ManagedSandboxWorkspace managed) {
            String containerId = managed.state().sandboxId();
            DockerWorkspaceFiles files = (DockerWorkspaceFiles) managed.files();
            DockerCommandExecutor commands = (DockerCommandExecutor) managed.commands().orElse(null);
            return new DockerWorkspace(managed.id(), containerId, files, commands, managed::close);
        }
        return acquired;
    }

    /**
     * Lists managed containers matching {@code ja.managed=true} and, when provided,
     * {@code ja.namespace=<namespaceFilter>}.
     */
    public List<ManagedContainerInfo> listManagedContainers(String namespaceFilter) {
        return backend.listManagedContainers(namespaceFilter);
    }

    /**
     * Force-removes containers owned by {@code ownerId} strictly within this provider's configured
     * {@code namespace}.
     *
     * @return number of containers removed successfully
     */
    public int removeOwnedContainers(String ownerId) {
        Set<String> removedIds = backend.removeOwnedContainers(ownerId);
        if (!removedIds.isEmpty() && backend.providerInstanceId().equals(ownerId)) {
            delegate.forgetDestroyed(removedIds);
        }
        return removedIds.size();
    }

    /** Returns a per-session fingerprint combining policy digest and hashed session partition. */
    @Override
    public String environmentFingerprint(ToolCallContext context) {
        return delegate.environmentFingerprint(context);
    }

    /** Returns the static digest combining {@link DockerSandboxOptions#digest()} and policy hash. */
    @Override
    public String policyFingerprint() {
        return delegate.policyFingerprint();
    }

    /** Destroys all cached reusable containers and retries any pending removals. */
    @Override
    public void close() {
        delegate.close();
    }

    /** Retries pending container removals outside provider state locks. */
    void reapPendingRemovals() {
        delegate.reapPendingDestroys();
    }

    /** Hashes {@code (tenantId, userId, sessionId)} with length prefixes for collision safety. */
    static String sessionHash(SessionKey sessionKey) {
        return SandboxSessionIdentity.sessionHash(sessionKey);
    }
}
