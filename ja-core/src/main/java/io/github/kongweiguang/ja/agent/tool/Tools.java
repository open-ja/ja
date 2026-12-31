/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;

/**
 * Composition factories for functional tools and service-loaded reflective tool scanning.
 *
 * @author kongweiguang
 */
public final class Tools {
    /** Prevents instantiation of this factory holder. */
    private Tools() {
    }

    /** Defines a functional tool with default flags. */
    public static AgentTool define(
            String name, String description, Map<String, Object> parameters, ToolFunction function) {
        return define(name, description, parameters, ToolFlags.defaults(), function);
    }

    /** Defines a functional tool with explicit capabilities and no reflective adapter. */
    public static AgentTool define(
            String name,
            String description,
            Map<String, Object> parameters,
            ToolFlags flags,
            ToolFunction function) {
        return define(new ToolDefinition(name, description, parameters), flags, function);
    }

    /** Defines a functional tool from an existing immutable definition. */
    public static AgentTool define(ToolDefinition definition, ToolFlags flags, ToolFunction function) {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(flags, "flags");
        Objects.requireNonNull(function, "function");
        return new AgentTool() {
            @Override
            public ToolDefinition definition() {
                return definition;
            }

            @Override
            public ToolFlags flags() {
                return flags;
            }

            @Override
            public java.util.concurrent.CompletionStage<ToolResult> execute(
                    ToolCallContext context,
                    Map<String, Object> arguments,
                    io.github.kongweiguang.ja.ai.stream.CancellationToken cancellation,
                    ToolUpdateSink updates) {
                return function.execute(context, arguments, cancellation, updates);
            }
        };
    }

    /**
     * Declares a client- or externally-executed tool with default flags forced to
     * {@link ToolExecutionTarget#EXTERNAL}.
     */
    public static AgentTool external(ToolDefinition definition) {
        return external(definition, ToolFlags.defaults());
    }

    /**
     * Declares a client- or externally-executed tool with custom flags forced to
     * {@link ToolExecutionTarget#EXTERNAL}.
     *
     * <p>External tools suspend the run via {@code EXTERNAL_CALL} and must never invoke host code;
     * calling {@link AgentTool#execute} directly throws an internal guard exception.
     */
    public static AgentTool external(ToolDefinition definition, ToolFlags flags) {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(flags, "flags");
        ToolFlags externalFlags = flags.executionTarget() == ToolExecutionTarget.EXTERNAL
                ? flags
                : flags.toBuilder().executionTarget(ToolExecutionTarget.EXTERNAL).build();
        return new AgentTool() {
            @Override
            public ToolDefinition definition() {
                return definition;
            }

            @Override
            public ToolFlags flags() {
                return externalFlags;
            }

            @Override
            public java.util.concurrent.CompletionStage<ToolResult> execute(
                    ToolCallContext context,
                    Map<String, Object> arguments,
                    io.github.kongweiguang.ja.ai.stream.CancellationToken cancellation,
                    ToolUpdateSink updates) {
                throw JaException.internalError(
                        "External tool '" + definition.name()
                                + "' must be executed externally via EXTERNAL_CALL suspension "
                                + "and cannot be invoked on the host runtime",
                        null);
            }
        };
    }

    /**
     * Scans {@link JaTool} methods through the service-loaded infrastructure port.
     *
     * @throws JaException when no scanner is installed on the module classpath
     */
    public static List<AgentTool> fromObject(Object bean) {
        Objects.requireNonNull(bean, "bean");
        return ServiceLoader.load(ToolObjectScanner.class)
                .findFirst()
                .orElseThrow(() -> JaException.internalError(
                        "No ToolObjectScanner service is installed", null))
                .scan(bean);
    }
}
