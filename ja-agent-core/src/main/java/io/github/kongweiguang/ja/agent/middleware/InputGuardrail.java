/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.middleware;

import io.github.kongweiguang.ja.ai.model.UserMessage;

/**
 * Functional safety and policy boundary evaluated before a user message enters model context.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface InputGuardrail {
    /**
     * Evaluates the candidate user message and returns an allow, transform, or reject decision.
     *
     * @param context immutable evaluation context
     * @param input candidate user message
     * @return content guard decision
     */
    ContentGuardDecision evaluate(InputGuardContext context, UserMessage input);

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
