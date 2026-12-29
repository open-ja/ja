/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.time.Duration;
import java.util.Optional;

/**
 * Pluggable concurrency admission SPI governing tenant/global run permits and per-run/global tool
 * permits.
 *
 * <p>{@link ExecutionAdmissionController} provides the zero-dependency single-node default; multi-
 * node deployments may supply a distributed implementation (for example Redis semaphore backed) via
 * {@code AgentRuntime.Builder#admissionPort(ExecutionAdmissionPort)}.
 *
 * @author kongweiguang
 */
public interface ExecutionAdmissionPort {
    /** Returns the admission policy enforced by this port. */
    ExecutionAdmissionPolicy policy();

    /** Acquires both tenant-scoped and global run execution permits. */
    ExecutionAdmissionController.AdmissionPermit acquireRun(
            String tenantId, CancellationToken cancellation);

    /**
     * Acquires both tenant-scoped and global run execution permits bounded by the tighter of
     * {@link ExecutionAdmissionPolicy#acquireTimeout()} and {@code maxWait}.
     */
    ExecutionAdmissionController.AdmissionPermit acquireRun(
            String tenantId, CancellationToken cancellation, Duration maxWait);

    /** Attempts a non-blocking acquisition of both tenant-scoped and global run permits. */
    Optional<ExecutionAdmissionController.AdmissionPermit> tryAcquireRun(String tenantId);

    /** Acquires both per-run and global tool execution permits. */
    ExecutionAdmissionController.AdmissionPermit acquireTool(
            RunKey runKey, CancellationToken cancellation);

    /**
     * Acquires both per-run and global tool permits within the tighter of the admission policy and
     * an optional run-budget deadline.
     */
    ExecutionAdmissionController.AdmissionPermit acquireTool(
            RunKey runKey, CancellationToken cancellation, Duration remainingBudget);

    /** Returns the approximate count of currently active global run permits. */
    int activeGlobalRuns();

    /** Returns the approximate count of currently active global tool permits. */
    int activeGlobalTools();

    /** Returns the count of tenant slots currently retained by waiting or active runs. */
    int activeTenantSlots();

    /** Releases per-run admission state once a run reaches a terminal state. */
    void releaseRun(RunKey runKey);
}
