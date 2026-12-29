/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.middleware;

import io.github.kongweiguang.ja.ai.model.AssistantMessage;

/**
 * Functional safety and policy boundary evaluated before an assistant message is committed.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface OutputGuardrail {
    /**
     * Evaluates the candidate assistant message and returns an allow, transform, reject, or retry
     * decision.
     *
     * @param context immutable evaluation context
     * @param output candidate assistant message
     * @return content guard decision
     */
    ContentGuardDecision evaluate(OutputGuardContext context, AssistantMessage output);

    /**
     * Returns a stable diagnostic name for audit events and logs.
     *
     * @return guardrail name, falling back to the runtime class name for anonymous lambdas
     */
    default String name() {
        String simpleName = getClass().getSimpleName();
        return simpleName.isEmpty() ? getClass().getName() : simpleName;
    }
}
