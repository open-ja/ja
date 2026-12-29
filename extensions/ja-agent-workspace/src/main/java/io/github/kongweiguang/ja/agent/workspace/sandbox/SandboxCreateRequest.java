/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.workspace.WorkspacePolicy;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable creation request passed to {@link SandboxBackend#create(SandboxCreateRequest)}.
 *
 * <p>{@code workspaceId} is derived by {@link ManagedSandboxWorkspaceProvider} from a length-prefixed
 * SHA-256 hash of {@code sessionKey} so backends never have to expose raw tenant identifiers in
 * resource names or labels.
 *
 * @author kongweiguang
 * @param sessionKey tenant-, user-, and session-scoped identity
 * @param workspaceId tenant-hashed logical workspace identifier
 * @param policy effective resource and command policy for the sandbox
 * @param policyFingerprint deterministic digest recorded on the resulting {@link SandboxState}
 * @param labels immutable caller-supplied labels to attach when supported by the backend
 */
public record SandboxCreateRequest(
        SessionKey sessionKey,
        String workspaceId,
        WorkspacePolicy policy,
        String policyFingerprint,
        Map<String, String> labels) {
    /** Validates required creation fields and copies {@code labels} defensively. */
    public SandboxCreateRequest {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(workspaceId, "workspaceId");
        if (workspaceId.isBlank()) {
            throw new IllegalArgumentException("workspaceId cannot be blank");
        }
        Objects.requireNonNull(policy, "policy");
        policyFingerprint = policyFingerprint == null ? "" : policyFingerprint;
        labels = labels == null || labels.isEmpty() ? Map.of() : Map.copyOf(labels);
    }

    /** Returns an immutable snapshot of request labels without exposing the backing field directly. */
    @Override
    public Map<String, String> labels() {
        return Map.copyOf(labels);
    }
}
