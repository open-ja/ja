/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.docker;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.SandboxProvider;
import io.github.kongweiguang.ja.sandbox.backend.InMemorySandboxStateStore;
import io.github.kongweiguang.ja.sandbox.backend.ManagedSandbox;
import io.github.kongweiguang.ja.sandbox.backend.ManagedSandboxProvider;
import io.github.kongweiguang.ja.sandbox.backend.SandboxSessionIdentity;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * {@link SandboxProvider} isolating each session's workspace files and commands inside a Docker
 * container managed through {@link DockerSandboxBackend} and
 * {@link ManagedSandboxProvider}.
 *
 * <p>Preserves all existing constructors, public methods, container hardening flags, and
 * tenant-isolation invariants while delegating locking, quotas, idle TTL eviction, and policy drift
 * tracking to the shared workspace sandbox lifecycle manager.
 *
 * <p><strong>Isolation boundary:</strong> Only workspace file operations and commands submitted via
 * {@link Sandbox} run inside containers. Host JVM {@code @JaTool} Java methods are never moved
 * into containers.
 *
 * @author kongweiguang
 */
public final class DockerSandboxProvider implements SandboxProvider {
    private final DockerSandboxOptions options;
    private final DockerSandboxBackend backend;
    private final ManagedSandboxProvider delegate;

    /** Creates a provider backed by {@link ProcessDockerCliRunner}. */
    public DockerSandboxProvider(DockerSandboxOptions options) {
        this(options, new ProcessDockerCliRunner());
    }

    /** Creates a provider backed by a caller-supplied {@link DockerCliRunner} (useful for tests). */
    public DockerSandboxProvider(DockerSandboxOptions options, DockerCliRunner cliRunner) {
        this(options, cliRunner, System::nanoTime);
    }

    /** Creates a provider with an injectable monotonic clock for deterministic TTL testing. */
    DockerSandboxProvider(
            DockerSandboxOptions options, DockerCliRunner cliRunner, LongSupplier nanoClock) {
        this.options = Objects.requireNonNull(options, "options");
        this.backend = new DockerSandboxBackend(options, Objects.requireNonNull(cliRunner, "cliRunner"));
        String policyFingerprint = SandboxSessionIdentity.sha256Hex(
                "v1|" + options.digest() + "|" + options.policy().fingerprint());
        ManagedSandboxProvider.Options lifecycleOptions =
                ManagedSandboxProvider.Options.builder()
                        .maxActiveSandboxes(options.maxReusableContainers())
                        .idleTtl(options.containerIdleTtl())
                        .reuseSandbox(options.reuseContainer())
                        .workspaceIdPrefix("docker-sandbox-")
                        .policyFingerprint(policyFingerprint)
                        .closeBackendOnClose(true)
                        .build();
        this.delegate = new ManagedSandboxProvider(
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

    /** Returns the {@link SandboxPolicy} enforced by this provider. */
    @Override
    public SandboxPolicy policy() {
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

    /** Acquires a session-isolated {@link DockerSandbox}, creating a container if needed. */
    @Override
    public Sandbox acquire(ToolCallContext context, CancellationToken cancellation) {
        Sandbox acquired = delegate.acquire(context, cancellation);
        if (acquired instanceof ManagedSandbox managed) {
            String containerId = managed.state().sandboxId();
            DockerSandboxFiles files = (DockerSandboxFiles) managed.files();
            DockerCommandExecutor commands = (DockerCommandExecutor) managed.commands().orElse(null);
            return new DockerSandbox(managed.id(), containerId, files, commands, managed::close);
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
