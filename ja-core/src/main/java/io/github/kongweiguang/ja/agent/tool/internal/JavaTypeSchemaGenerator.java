/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.internal;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.kongweiguang.ja.agent.tool.JaParam;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Parameter;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.net.URL;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Generates Draft 2020-12 object schemas from Java parameters, Records, enums, and POJO fields.
 *
 * <p>Tool schemas keep their historical permissive handling for untyped empty objects, while
 * structured-output schemas are closed and reject cyclic Java types deterministically.
 *
 * @author kongweiguang
 */
public final class JavaTypeSchemaGenerator {
    /** Creates a stateless generator. */
    public JavaTypeSchemaGenerator() {
    }

    /** Generates a root object schema while omitting all runtime-injected parameter types. */
    public Map<String, Object> generateForMethod(Method method) {
        Objects.requireNonNull(method, "method");
        SchemaContext context = new SchemaContext(false);
        JsonMaps.Builder properties = JsonMaps.builder();
        Set<String> required = new LinkedHashSet<>();
        for (Parameter parameter : method.getParameters()) {
            if (isRuntimeInjected(parameter.getType())) {
                continue;
            }
            JaParam annotation = parameter.getAnnotation(JaParam.class);
            Type parameterType = parameter.getParameterizedType();
            if (annotation != null && !annotation.required() && parameter.getType().isPrimitive()) {
                throw JaException.invalidArgument(
                        "Primitive tool parameter '" + parameter.getName()
                                + "' cannot be marked required=false; use a boxed type or Optional");
            }
            String name = propertyName(parameter.getAnnotation(JsonProperty.class), parameter.getName());
            properties.put(name, schemaForType(
                    context, parameterType, annotation == null ? "" : annotation.description()));
            if (isRequired(annotation, parameterType)) {
                required.add(name);
            }
        }
        return rootObject(properties.build(), required);
    }

    /** Generates a schema for an arbitrary supported Java type. */
    public Map<String, Object> generateForType(Type type) {
        return schemaForType(new SchemaContext(false), type, "");
    }

    /**
     * Generates a closed root-object schema for structured output.
     *
     * <p>The generated schema always rejects additional root properties, respects Jackson property
     * names, keeps Optional components optional, and fails fast on cyclic type graphs instead of
     * overflowing the stack.
     *
     * @param type Java Record, POJO, or object-shaped type to describe
     * @return Draft 2020-12 object schema
     */
    public Map<String, Object> generateForStructuredOutput(Type type) {
        if (type == null) {
            throw JaException.invalidArgument("structured output type is required");
        }
        Map<String, Object> schema = schemaForType(new SchemaContext(true), type, "");
        Object rootType = schema.get("type");
        if (!"object".equals(rootType)) {
            throw JaException.invalidArgument(
                    "Structured output root schema must be an object: " + type.getTypeName());
        }
        return schema;
    }

    /** Returns whether a parameter is supplied by the runtime rather than model arguments. */
    public boolean isRuntimeInjected(Class<?> type) {
        return ToolCallContext.class.isAssignableFrom(type)
                || CancellationToken.class.isAssignableFrom(type)
                || ToolUpdateSink.class.isAssignableFrom(type);
    }

    /** Recursively maps Java types to JSON Schema while tracking the active type stack. */
    private Map<String, Object> schemaForType(SchemaContext context, Type type, String description) {
        if (type == null) {
            return described(Map.of(), description);
        }
        if (!context.visiting.add(type)) {
            throw JaException.invalidArgument(
                    "Cyclic schema type is not supported: " + type.getTypeName());
        }
        try {
            if (type instanceof Class<?> clazz) {
                return schemaForClass(context, clazz, description);
            }
            if (type instanceof ParameterizedType parameterized) {
                return schemaForParameterizedType(context, parameterized, description);
            }
            if (type instanceof GenericArrayType array) {
                return described(JsonMaps.builder()
                        .put("type", "array")
                        .put("items", schemaForType(context, array.getGenericComponentType(), ""))
                        .build(), description);
            }
            if (type instanceof WildcardType wildcard) {
                Type[] bounds = wildcard.getUpperBounds();
                return bounds.length == 0 ? described(Map.of(), description)
                        : schemaForType(context, bounds[0], description);
            }
            if (type instanceof TypeVariable<?>) {
                return described(Map.of(), description);
            }
            return described(Map.of(), description);
        } finally {
            context.visiting.remove(type);
        }
    }

    /** Maps raw classes, including nested Records and field-based POJOs. */
    private Map<String, Object> schemaForClass(SchemaContext context, Class<?> clazz, String description) {
        if (clazz == String.class || clazz == Character.class || clazz == char.class
                || clazz == UUID.class || clazz == URI.class || clazz == URL.class
                || clazz == Instant.class || clazz == Duration.class
                || clazz == LocalDate.class || clazz == LocalDateTime.class || clazz == LocalTime.class
                || clazz == OffsetDateTime.class || clazz == OffsetTime.class
                || clazz == ZonedDateTime.class || clazz == ZoneId.class
                || clazz == Year.class || clazz == YearMonth.class || clazz == MonthDay.class
                || clazz == Period.class) {
            return described(JsonMaps.of("type", "string"), description);
        }
        if (clazz == boolean.class || clazz == Boolean.class) {
            return described(JsonMaps.of("type", "boolean"), description);
        }
        if (clazz == byte.class || clazz == Byte.class || clazz == short.class || clazz == Short.class
                || clazz == int.class || clazz == Integer.class || clazz == long.class || clazz == Long.class
                || clazz == BigInteger.class) {
            return described(JsonMaps.of("type", "integer"), description);
        }
        if (clazz == float.class || clazz == Float.class || clazz == double.class || clazz == Double.class
                || clazz == BigDecimal.class) {
            return described(JsonMaps.of("type", "number"), description);
        }
        if (clazz.isEnum()) {
            List<String> values = new ArrayList<>();
            for (Object constant : clazz.getEnumConstants()) {
                values.add(((Enum<?>) constant).name());
            }
            return described(JsonMaps.builder()
                    .put("type", "string")
                    .put("enum", List.copyOf(values))
                    .build(), description);
        }
        if (clazz.isArray()) {
            return described(JsonMaps.builder()
                    .put("type", "array")
                    .put("items", schemaForType(context, clazz.getComponentType(), ""))
                    .build(), description);
        }
        if (Collection.class.isAssignableFrom(clazz)) {
            return described(JsonMaps.of("type", "array"), description);
        }
        if (Map.class.isAssignableFrom(clazz)) {
            return described(JsonMaps.of("type", "object"), description);
        }
        if (clazz.isRecord()) {
            return schemaForRecord(context, clazz, description);
        }
        return schemaForPojo(context, clazz, description);
    }

    /** Maps generic containers before falling back to their raw class. */
    private Map<String, Object> schemaForParameterizedType(
            SchemaContext context, ParameterizedType type, String description) {
        Type raw = type.getRawType();
        if (!(raw instanceof Class<?> clazz)) {
            return described(Map.of(), description);
        }
        Type[] arguments = type.getActualTypeArguments();
        if (Optional.class.isAssignableFrom(clazz) && arguments.length == 1) {
            return nullableSchema(schemaForType(context, arguments[0], description), description);
        }
        if (Collection.class.isAssignableFrom(clazz) && arguments.length == 1) {
            return described(JsonMaps.builder()
                    .put("type", "array")
                    .put("items", schemaForType(context, arguments[0], ""))
                    .build(), description);
        }
        if (Map.class.isAssignableFrom(clazz) && arguments.length == 2) {
            return described(JsonMaps.builder()
                    .put("type", "object")
                    .put("additionalProperties", schemaForType(context, arguments[1], ""))
                    .build(), description);
        }
        return schemaForClass(context, clazz, description);
    }

    /** Wraps an inner schema so JSON {@code null} is accepted alongside the present value. */
    private static Map<String, Object> nullableSchema(Map<String, Object> inner, String description) {
        Object typeValue = inner.get("type");
        if (typeValue instanceof String singleType
                && !"null".equals(singleType)
                && !inner.containsKey("enum")
                && !inner.containsKey("const")
                && !inner.containsKey("$ref")
                && !inner.containsKey("anyOf")
                && !inner.containsKey("oneOf")
                && !inner.containsKey("allOf")) {
            JsonMaps.Builder builder = JsonMaps.builder();
            inner.forEach((key, value) -> {
                if ("type".equals(key)) {
                    builder.put("type", List.of(singleType, "null"));
                } else {
                    builder.put(key, value);
                }
            });
            return described(builder.build(), description);
        }
        return described(JsonMaps.builder()
                .put("anyOf", List.of(inner, JsonMaps.of("type", "null")))
                .build(), description);
    }

    /** Generates nested object properties directly from Record component metadata. */
    private Map<String, Object> schemaForRecord(SchemaContext context, Class<?> recordType, String description) {
        JsonMaps.Builder properties = JsonMaps.builder();
        Set<String> required = new LinkedHashSet<>();
        for (RecordComponent component : recordType.getRecordComponents()) {
            JaParam annotation = component.getAnnotation(JaParam.class);
            JsonProperty jsonProperty = findJsonProperty(component, recordType);
            String name = propertyName(jsonProperty, component.getName());
            Type componentType = component.getGenericType();
            properties.put(name, schemaForType(
                    context, componentType, annotation == null ? "" : annotation.description()));
            if (isRequired(annotation, componentType)) {
                required.add(name);
            }
        }
        return described(rootObject(properties.build(), required), description);
    }

    /** Generates properties from non-static POJO fields, including private fields used by Jackson. */
    private Map<String, Object> schemaForPojo(SchemaContext context, Class<?> pojoType, String description) {
        JsonMaps.Builder properties = JsonMaps.builder();
        Set<String> required = new LinkedHashSet<>();
        for (Class<?> current = pojoType; current != null && current != Object.class; current = current.getSuperclass()) {
            for (Field field : current.getDeclaredFields()) {
                if (Modifier.isStatic(field.getModifiers()) || field.isSynthetic()) {
                    continue;
                }
                JaParam annotation = field.getAnnotation(JaParam.class);
                JsonProperty jsonProperty = field.getAnnotation(JsonProperty.class);
                String name = propertyName(jsonProperty, field.getName());
                Type fieldType = field.getGenericType();
                properties.put(name, schemaForType(
                        context, fieldType, annotation == null ? "" : annotation.description()));
                if (isRequired(annotation, fieldType)) {
                    required.add(name);
                }
            }
        }
        Map<String, Object> propertiesObject = properties.build();
        if (propertiesObject.isEmpty()) {
            if (context.structured && pojoType != Object.class) {
                return described(rootObject(propertiesObject, required), description);
            }
            return described(JsonMaps.builder()
                    .put("type", "object")
                    .put("additionalProperties", true)
                    .build(), description);
        }
        return described(rootObject(propertiesObject, required), description);
    }

    /** Resolves a Jackson property name from the record component, backing field, or accessor. */
    private static JsonProperty findJsonProperty(RecordComponent component, Class<?> recordType) {
        JsonProperty direct = component.getAnnotation(JsonProperty.class);
        if (direct != null) {
            return direct;
        }
        try {
            Field field = recordType.getDeclaredField(component.getName());
            JsonProperty onField = field.getAnnotation(JsonProperty.class);
            if (onField != null) {
                return onField;
            }
        } catch (NoSuchFieldException ignored) {
            // Record components normally have a backing field; fall through to the accessor lookup.
        }
        return component.getAccessor().getAnnotation(JsonProperty.class);
    }

    /** Uses a non-blank Jackson override or falls back to the reflected member name. */
    private static String propertyName(JsonProperty annotation, String fallback) {
        if (annotation != null) {
            String value = annotation.value();
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return fallback;
    }

    /** Treats Optional components as optional unless the caller explicitly requires them. */
    private static boolean isRequired(JaParam annotation, Type type) {
        if (annotation != null) {
            return annotation.required();
        }
        return !isOptionalType(type);
    }

    /** Detects parameterized or raw Optional declarations before unwrapping their value type. */
    private static boolean isOptionalType(Type type) {
        if (type instanceof ParameterizedType parameterized) {
            return parameterized.getRawType() == Optional.class;
        }
        return type == Optional.class;
    }

    /** Builds a closed object root with an optional required array. */
    private static Map<String, Object> rootObject(Map<String, Object> properties, Collection<String> required) {
        JsonMaps.Builder root = JsonMaps.builder()
                .put("$schema", "https://json-schema.org/draft/2020-12/schema")
                .put("type", "object")
                .put("properties", properties)
                .put("additionalProperties", false);
        if (!required.isEmpty()) {
            root.put("required", List.copyOf(required));
        }
        return root.build();
    }

    /** Adds a non-blank description without changing the underlying schema. */
    private static Map<String, Object> described(Map<String, Object> schema, String description) {
        if (description == null || description.isBlank()) {
            return schema;
        }
        return JsonMaps.builder().putAll(schema).put("description", description).build();
    }

    /** Holds per-generation cycle detection and schema mode so generator instances stay stateless. */
    private static final class SchemaContext {
        private final Set<Type> visiting = new LinkedHashSet<>();
        private final boolean structured;

        /** Creates a context for either historical tool schemas or closed structured-output schemas. */
        private SchemaContext(boolean structured) {
            this.structured = structured;
        }
    }
}
