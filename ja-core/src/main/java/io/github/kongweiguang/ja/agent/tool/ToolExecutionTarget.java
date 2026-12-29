/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

/**
 * Declares where a model-callable tool executes.
 *
 * <p>{@link #HOST} tools execute directly inside the server JVM under {@code ToolBatchExecutor}.
 * {@link #EXTERNAL} tools are never invoked on the host; instead they suspend the run with an
 * {@code EXTERNAL_CALL} suspension so a client, device, or remote service executes the call and
 * returns the outcome through {@code submitSuspension}.
 *
 * @author kongweiguang
 */
public enum ToolExecutionTarget {
    /** Executes inside the host runtime process (default). */
    HOST,
    /** Executes externally on a client or remote worker via an {@code EXTERNAL_CALL} suspension. */
    EXTERNAL
}
