/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import java.time.Duration;

/**
 * Global, per-tenant, and tool-level concurrency admission caps.
 *
 * @author kongweiguang
 */
public class JaAdmissionPropertiesBase {
    private int maxGlobalConcurrentRuns = 64;
    private int maxTenantConcurrentRuns = 16;
    private int maxConcurrentToolsPerRun = 4;
    private int maxGlobalConcurrentTools = 32;
    private Duration acquireTimeout = Duration.ofSeconds(10L);

    /** Builds an immutable {@link ExecutionAdmissionPolicy}. */
    public ExecutionAdmissionPolicy toExecutionAdmissionPolicy() {
        return new ExecutionAdmissionPolicy(
                maxGlobalConcurrentRuns,
                maxTenantConcurrentRuns,
                maxConcurrentToolsPerRun,
                maxGlobalConcurrentTools,
                acquireTimeout);
    }

    /** Returns the global concurrent active run limit. */
    public int getMaxGlobalConcurrentRuns() {
        return maxGlobalConcurrentRuns;
    }

    /** Sets the global concurrent active run limit. */
    public void setMaxGlobalConcurrentRuns(int maxGlobalConcurrentRuns) {
        this.maxGlobalConcurrentRuns = maxGlobalConcurrentRuns;
    }

    /** Returns the per-tenant concurrent active run limit. */
    public int getMaxTenantConcurrentRuns() {
        return maxTenantConcurrentRuns;
    }

    /** Sets the per-tenant concurrent active run limit. */
    public void setMaxTenantConcurrentRuns(int maxTenantConcurrentRuns) {
        this.maxTenantConcurrentRuns = maxTenantConcurrentRuns;
    }

    /** Returns the concurrent tool limit per run. */
    public int getMaxConcurrentToolsPerRun() {
        return maxConcurrentToolsPerRun;
    }

    /** Sets the concurrent tool limit per run. */
    public void setMaxConcurrentToolsPerRun(int maxConcurrentToolsPerRun) {
        this.maxConcurrentToolsPerRun = maxConcurrentToolsPerRun;
    }

    /** Returns the global concurrent tool limit. */
    public int getMaxGlobalConcurrentTools() {
        return maxGlobalConcurrentTools;
    }

    /** Sets the global concurrent tool limit. */
    public void setMaxGlobalConcurrentTools(int maxGlobalConcurrentTools) {
        this.maxGlobalConcurrentTools = maxGlobalConcurrentTools;
    }

    /** Returns the maximum wait duration when acquiring an admission permit. */
    public Duration getAcquireTimeout() {
        return acquireTimeout;
    }

    /** Sets the maximum wait duration when acquiring an admission permit. */
    public void setAcquireTimeout(Duration acquireTimeout) {
        this.acquireTimeout = acquireTimeout;
    }
}
