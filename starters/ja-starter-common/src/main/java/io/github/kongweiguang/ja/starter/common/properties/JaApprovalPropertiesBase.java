/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import java.time.Duration;
import java.util.Set;

/**
 * Approval policy timeout, policy revision identity, and extra required-approval tool names.
 *
 * @author kongweiguang
 */
public class JaApprovalPropertiesBase {
    private Duration timeout = Duration.ofHours(24L);
    private String policyRevision = "v1";
    private Set<String> requiredTools = Set.of();

    /** Returns the lifetime applied to newly created approval requests. */
    public Duration getTimeout() {
        return timeout;
    }

    /** Sets the lifetime applied to newly created approval requests. */
    public void setTimeout(Duration timeout) {
        this.timeout = timeout;
    }

    /** Returns the persisted approval policy revision. */
    public String getPolicyRevision() {
        return policyRevision;
    }

    /** Sets the persisted approval policy revision. */
    public void setPolicyRevision(String policyRevision) {
        this.policyRevision = policyRevision;
    }

    /** Returns an immutable snapshot of tool names forced to require approval by policy. */
    public Set<String> getRequiredTools() {
        return Set.copyOf(requiredTools);
    }

    /** Sets tool names forced to require approval by policy. */
    public void setRequiredTools(Set<String> requiredTools) {
        this.requiredTools = requiredTools == null ? Set.of() : Set.copyOf(requiredTools);
    }
}
