/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.internal;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.JaTool;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionTarget;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Reflective {@link JaTool} scanner and argument binder adapted to the uniform {@link AgentTool} port.
 *
 * @author kongweiguang
 */
public final class ReflectiveToolRegistrar {
    private static final ObjectMapper SHARED_OBJECT_MAPPER = new ObjectMapper()
            .registerModule(new Jdk8Module())
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
    private static final JacksonJsonCodec SHARED_CODEC = new JacksonJsonCodec(SHARED_OBJECT_MAPPER);
    private static final ReflectiveToolRegistrar INSTANCE = new ReflectiveToolRegistrar();

    private final JavaTypeSchemaGenerator schemaGenerator;

    /** Creates the shared stateless registrar backed by the Jackson 2 Record and Java Time mapper. */
    private ReflectiveToolRegistrar() {
        schemaGenerator = new JavaTypeSchemaGenerator();
    }

    /** Returns the shared stateless registrar instance. */
    public static ReflectiveToolRegistrar shared() {
        return INSTANCE;
    }

    /** Scans public non-bridge, non-synthetic methods annotated with {@link JaTool}. */
    public List<AgentTool> scan(Object bean) {
        Objects.requireNonNull(bean, "bean");
        List<AgentTool> tools = new ArrayList<>();
        Set<String> names = new HashSet<>();
        for (Method method : bean.getClass().getMethods()) {
            if (method.isBridge() || method.isSynthetic()) {
                continue;
            }
            JaTool annotation = method.getAnnotation(JaTool.class);
            if (annotation == null) {
                continue;
            }
            String name = annotation.name().isBlank() ? method.getName() : annotation.name();
            if (!names.add(name)) {
                throw JaException.invalidArgument("Duplicate tool name: " + name);
            }
            if (!method.trySetAccessible()) {
                throw JaException.invalidArgument("Tool method is not accessible: " + method.getName());
            }
            ToolFlags flags = ToolFlags.builder()
                    .readOnly(annotation.readOnly())
                    .concurrencySafe(annotation.concurrencySafe())
                    .evictable(annotation.evictable())
                    .prunable(annotation.prunable())
                    .requiresApproval(annotation.requiresApproval())
                    .returnDirect(annotation.returnDirect())
                    .replayPolicy(annotation.replayPolicy())
                    .executionTarget(annotation.target())
                    .deferred(annotation.deferred())
                    .tags(annotation.tags())
                    .build();
            ToolDefinition definition = new ToolDefinition(
                    name, annotation.description(), schemaGenerator.generateForMethod(method));
            tools.add(new ReflectiveAgentTool(bean, method, definition, flags));
        }
        return List.copyOf(tools);
    }

    /** Binds model arguments and runtime inputs in declared parameter order before reflection. */
    private Object[] bindArguments(
            Method method,
            ToolCallContext context,
            Map<String, Object> arguments,
            CancellationToken cancellation,
            ToolUpdateSink updates) {
        CancellationToken effectiveCancellation =
                cancellation == null ? context.cancellation() : cancellation;
        ToolUpdateSink effectiveUpdates =
                updates == null ? context.updateSink() : updates;
        Parameter[] parameters = method.getParameters();
        Object[] bound = new Object[parameters.length];
        for (int index = 0; index < parameters.length; index++) {
            Parameter parameter = parameters[index];
            Class<?> type = parameter.getType();
            if (ToolCallContext.class.isAssignableFrom(type)) {
                bound[index] = context;
                continue;
            }
            if (CancellationToken.class.isAssignableFrom(type)) {
                bound[index] = effectiveCancellation;
                continue;
            }
            if (ToolUpdateSink.class.isAssignableFrom(type)) {
                bound[index] = effectiveUpdates;
                continue;
            }
            // Match JavaTypeSchemaGenerator so @JsonProperty aliases bind to the advertised schema name.
            String name = parameterName(parameter);
            Object value = arguments.get(name);
            if (value == null) {
                if (type.isPrimitive()) {
                    throw JaException.invalidArgument("Missing primitive parameter: " + name);
                }
                bound[index] = type == Optional.class ? Optional.empty() : null;
                continue;
            }
            bound[index] = convert(value, parameter.getParameterizedType(), name);
        }
        return bound;
    }

    /** Resolves a non-blank {@link JsonProperty} override or falls back to the compiled parameter name. */
    private static String parameterName(Parameter parameter) {
        JsonProperty annotation = parameter.getAnnotation(JsonProperty.class);
        if (annotation != null) {
            String value = annotation.value();
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return parameter.getName();
    }

    /** Uses Jackson 2 only at the reflection boundary for Records, POJOs, and scalar values. */
    private Object convert(Object value, Type targetType, String parameterName) {
        if (targetType instanceof Class<?> clazz && clazz.isInstance(value)) {
            return value;
        }
        try {
            JavaType javaType = SHARED_OBJECT_MAPPER.getTypeFactory().constructType(targetType);
            return SHARED_OBJECT_MAPPER.convertValue(value, javaType);
        } catch (Exception error) {
            throw new JaException(
                    JaErrorCode.INVALID_ARGUMENT,
                    false,
                    null,
                    null,
                    "Cannot bind tool parameter '" + parameterName + "': " + error.getMessage(),
                    error);
        }
    }

    /** Adapts synchronous, asynchronous, text, JSON, content, and arbitrary DTO returns. */
    private CompletionStage<ToolResult> toResultStage(Object value) {
        if (value instanceof CompletionStage<?> stage) {
            return stage.thenApply(this::toToolResult);
        }
        return CompletableFuture.completedFuture(toToolResult(value));
    }

    /** Converts one reflective return value without exposing Jackson types to the domain. */
    private ToolResult toToolResult(Object value) {
        if (value == null) {
            return ToolResult.text("");
        }
        if (value instanceof ToolResult result) {
            return result;
        }
        if (value instanceof String text) {
            return ToolResult.text(text);
        }
        if (value instanceof ContentBlock block) {
            return ToolResult.of(List.of(block), null, false);
        }
        if (value instanceof List<?> list && list.stream().allMatch(ContentBlock.class::isInstance)) {
            List<ContentBlock> content = list.stream().map(ContentBlock.class::cast).toList();
            return ToolResult.of(content, null, false);
        }
        String json = SHARED_CODEC.toJson(value);
        Map<String, Object> details = null;
        try {
            Object parsed = SHARED_CODEC.parse(json);
            if (parsed instanceof Map<?, ?> map) {
                details = JsonMaps.copyObject(map);
            }
        } catch (JaException ignored) {
            details = null;
        }
        return ToolResult.of(List.of(TextContent.of(json)), details, false);
    }

    /** One immutable annotated-method adapter. */
    private final class ReflectiveAgentTool implements AgentTool {
        private final Object bean;
        private final Method method;
        private final ToolDefinition definition;
        private final ToolFlags flags;

        /** Captures the scanned method and its immutable contract. */
        private ReflectiveAgentTool(
                Object bean, Method method, ToolDefinition definition, ToolFlags flags) {
            this.bean = bean;
            this.method = method;
            this.definition = definition;
            this.flags = flags;
        }

        /** Returns the generated model contract. */
        @Override
        public ToolDefinition definition() {
            return definition;
        }

        /** Returns flags declared by {@link JaTool}. */
        @Override
        public ToolFlags flags() {
            return flags;
        }

        /** Invokes the method and converts synchronous throws into an exceptional completion stage. */
        @Override
        public CompletionStage<ToolResult> execute(
                ToolCallContext context,
                Map<String, Object> arguments,
                CancellationToken cancellation,
                ToolUpdateSink updates) {
            if (flags.executionTarget() == ToolExecutionTarget.EXTERNAL) {
                return CompletableFuture.failedFuture(JaException.internalError(
                        "External tool '" + definition.name()
                                + "' must be executed externally via EXTERNAL_CALL suspension "
                                + "and cannot be invoked on the host runtime",
                        null));
            }
            try {
                Objects.requireNonNull(context, "context");
                Objects.requireNonNull(arguments, "arguments");
                Object[] bound = bindArguments(method, context, arguments, cancellation, updates);
                return toResultStage(method.invoke(bean, bound));
            } catch (InvocationTargetException error) {
                return CompletableFuture.failedFuture(error.getCause());
            } catch (Throwable error) {
                return CompletableFuture.failedFuture(error);
            }
        }
    }
}
