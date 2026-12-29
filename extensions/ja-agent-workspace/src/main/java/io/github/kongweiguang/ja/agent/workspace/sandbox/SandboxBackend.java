/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

/**
 * Pluggable backend factory implementing container, Pod, or remote sandbox lifecycle operations.
 *
 * <p>Implementations focus strictly on talking to their target runtime (Docker CLI, Kubernetes API,
 * or remote sandbox API). Concurrency locking, tenant-hashed workspace IDs, quotas, idle TTL
 * eviction, and policy drift detection are centralized in {@link ManagedSandboxWorkspaceProvider}.
 *
 * @author kongweiguang
 */
public interface SandboxBackend extends AutoCloseable {
    /** Returns the stable backend type identifier (for example {@code "docker"} or {@code "k8s"}). */
    String backendType();

    /** Provisions a new isolated sandbox instance matching {@code request}. */
    SandboxSession create(SandboxCreateRequest request);

    /**
     * Reattaches to a previously created sandbox and verifies liveness.
     *
     * <p>Throws when the remote instance no longer exists or is no longer ready so the manager can
     * discard stale state and provision a replacement.
     */
    SandboxSession resume(SandboxState state);

    /**
     * Terminates the remote sandbox identified by {@code state} idempotently.
     *
     * <p>Should succeed without error when the resource is already absent, and throw when deletion
     * cannot be confirmed so {@link ManagedSandboxWorkspaceProvider} retains quota capacity and
     * retries later.
     */
    void destroy(SandboxState state);

    /** Reports whether the backing runtime API or daemon is reachable and healthy. */
    boolean healthCheck();

    /**
     * Reports backend-side orphan resources created during failed or timed-out {@link #create}
     * calls that still await confirmed deletion.
     */
    default int pendingCleanupCount() {
        return 0;
    }

    /** Retries deletion for any backend-side orphan resources outside provider state locks. */
    default void reapPendingCleanups() {
        // Default no-op: backends without deferred create-cleanup queues hold no orphan entries.
    }

    /** Releases backend-owned client resources without throwing checked exceptions. */
    @Override
    default void close() {
        // Default no-op: stateless or caller-owned clients require no teardown.
    }
}
