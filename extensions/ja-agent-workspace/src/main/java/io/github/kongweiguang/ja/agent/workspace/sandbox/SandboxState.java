/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable, serializable snapshot binding a session to a live or resumable sandbox instance.
 *
 * <p>Metadata values are defensively copied so callers and {@link SandboxStateStore} backends
 * cannot mutate tracked state across threads or replicas.
 *
 * @author kongweiguang
 * @param backendType stable backend identifier (for example {@code "docker"} or {@code "k8s"})
 * @param sandboxId backend-specific instance identifier (container ID, Pod name, remote sandbox ID)
 * @param endpoint optional remote endpoint address; {@code null} for local/API-mediated backends
 * @param createdAt timestamp when the sandbox instance was created
 * @param policyFingerprint digest of backend options and {@code WorkspacePolicy} at creation time
 * @param metadata immutable backend metadata map (never {@code null})
 */
public record SandboxState(
        String backendType,
        String sandboxId,
        String endpoint,
        Instant createdAt,
        String policyFingerprint,
        Map<String, String> metadata) {
    /** Validates required identity fields and freezes {@code metadata} defensively. */
    public SandboxState {
        backendType = requireNonBlank(backendType, "backendType");
        sandboxId = requireNonBlank(sandboxId, "sandboxId");
        Objects.requireNonNull(createdAt, "createdAt");
        policyFingerprint = policyFingerprint == null ? "" : policyFingerprint;
        if (endpoint != null && endpoint.isBlank()) {
            endpoint = null;
        }
        metadata = metadata == null || metadata.isEmpty() ? Map.of() : Map.copyOf(metadata);
    }

    /** Returns an immutable snapshot of backend metadata without exposing the backing field directly. */
    @Override
    public Map<String, String> metadata() {
        return Map.copyOf(metadata);
    }

    /** Rejects null or blank identifiers so state stores never persist ambiguous sandbox bindings. */
    private static String requireNonBlank(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName);
        if (value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " cannot be blank");
        }
        return value;
    }
}
