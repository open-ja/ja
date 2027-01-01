/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.codec;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.DeserializationConfig;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializationConfig;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.deser.BeanDeserializerModifier;
import com.fasterxml.jackson.databind.deser.ResolvableDeserializer;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.introspect.Annotated;
import com.fasterxml.jackson.databind.introspect.AnnotatedConstructor;
import com.fasterxml.jackson.databind.introspect.JacksonAnnotationIntrospector;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.ser.BeanPropertyWriter;
import com.fasterxml.jackson.databind.ser.BeanSerializerModifier;
import com.fasterxml.jackson.databind.type.LogicalType;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildOutcomeSummary;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.InputSubmission;
import io.github.kongweiguang.ja.agent.suspension.SuspensionAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.io.IOException;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Shared thread-safe Jackson 2 {@link ObjectMapper} for Ja 1.0 domain records and sealed types.
 *
 * <p>Serializes Java 21 {@code record}s directly from their declared record components (excluding
 * derived helper methods such as {@code isTerminal()} or {@code effectiveState()}), persists
 * {@link MoneyAmount} as exact plain decimal strings, and passes optional attachment hooks via
 * Jackson {@code ContextAttributes} rather than {@code ThreadLocal}s for virtual-thread safety.
 *
 * @author kongweiguang
 */
public final class JaDomainJackson {
    static final String ATTR_ATTACHMENT_WRITER = "ja.attachmentWriter";
    static final String ATTR_ATTACHMENT_RESOLVER = "ja.attachmentResolver";
    static final String ATTR_OMIT_EXTERNAL_ATTACHMENTS = "ja.omitExternalAttachments";

    private static final Map<Class<?>, List<String>> REQUIRED_FIELDS = Map.of(
            RunBudget.class, List.of("costPolicy"),
            PromptCachePolicy.class, List.of("stableToolPrefixCount"),
            SubRunPolicy.class, List.of("forwardChildLiveEvents"),
            RunProfileSnapshot.class, List.of("toolScope", "mcpServerScope", "approvalConstraints", "fingerprintVersion"),
            TurnSnapshot.class, List.of("returnDirectRequested", "deferredCandidateTools"),
            RunCheckpoint.class, List.of("discoveredTools"),
            ToolIntent.class, List.of("origin"),
            CancellationIntent.class, List.of("actor", "operationKey", "reason", "requestedAt"));

    private static final int DEFAULT_MAX_STRING_LENGTH = 100_000_000;
    private static final ObjectMapper MAPPER = createMapper();
    private static final ObjectReader STRICT_TREE_READER =
            MAPPER.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private JaDomainJackson() {
    }

    /** Creates a new empty Jackson {@link ObjectNode} using the shared mapper's node factory. */
    public static ObjectNode createObjectNode() {
        return MAPPER.createObjectNode();
    }

    /** Converts a domain value to a Jackson {@link JsonNode} using the shared domain mapper. */
    public static JsonNode valueToTree(Object value) {
        return MAPPER.valueToTree(value);
    }

    /**
     * Parses one JSON object line directly into an {@link ObjectNode} while rejecting glued or
     * trailing tokens so crash-corrupted JSONL tails cannot silently pass replay.
     */
    public static ObjectNode readObjectNode(String json) {
        Objects.requireNonNull(json, "json");
        try {
            JsonNode node = STRICT_TREE_READER.readTree(json);
            if (!(node instanceof ObjectNode objectNode)) {
                throw JaException.protocolError("Expected a JSON object root");
            }
            return objectNode;
        } catch (JaException error) {
            throw error;
        } catch (JacksonException | RuntimeException error) {
            throw protocolFailure("Invalid JSON object", error);
        }
    }

    /** Decodes a Jackson {@link JsonNode} directly into {@code type} without intermediate map copies. */
    public static <T> T fromJsonNode(JsonNode node, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return fromJsonNode(node, type, null, false);
    }

    /** Decodes and validates an {@link AttachmentRef} directly from a Jackson {@link JsonNode}. */
    public static AttachmentRef attachmentRefFromNode(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw JaException.protocolError("Expected object field: attachmentRef");
        }
        return decodeAttachmentRefNode(node);
    }

    /** Serializes a domain value directly to a compact JSON string. */
    public static String toJsonString(Object value) {
        return toJsonString(value, null);
    }

    /** Serializes a domain value directly to a compact JSON string with an optional attachment writer. */
    public static String toJsonString(Object value, AttachmentWriter writer) {
        Objects.requireNonNull(value, "value");
        try {
            ObjectWriter w = writer == null
                    ? MAPPER.writer()
                    : MAPPER.writer().withAttribute(ATTR_ATTACHMENT_WRITER, writer);
            return w.writeValueAsString(value);
        } catch (JacksonException error) {
            throw JaException.protocolError("Failed to encode " + value.getClass().getSimpleName(), error);
        }
    }

    /** Deserializes a domain value directly from JSON text, translating failures to protocol errors. */
    public static <T> T fromJsonString(String json, Class<T> type) {
        return fromJsonString(json, type, null, false);
    }

    /** Deserializes a domain value from JSON text with optional attachment resolution controls. */
    public static <T> T fromJsonString(
            String json, Class<T> type, AttachmentResolver resolver, boolean omitExternalAttachments) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(type, "type");
        try {
            JsonNode node = STRICT_TREE_READER.readTree(json);
            return fromJsonNode(node, type, resolver, omitExternalAttachments);
        } catch (JaException error) {
            throw error;
        } catch (JacksonException | RuntimeException error) {
            throw protocolFailure("Invalid " + type.getSimpleName(), error);
        }
    }

    /** Converts a domain value into an immutable insertion-ordered JSON map via Jackson tree mapping. */
    public static Map<String, Object> toJsonObject(Object value) {
        return toJsonObject(value, null);
    }

    /** Converts a domain value into an immutable insertion-ordered JSON map with an optional attachment writer. */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> toJsonObject(Object value, AttachmentWriter writer) {
        Objects.requireNonNull(value, "value");
        try {
            JsonNode node = writer == null
                    ? MAPPER.valueToTree(value)
                    : MAPPER.readTree(toJsonString(value, writer));
            if (!(node instanceof ObjectNode objNode)) {
                throw JaException.protocolError(
                        "Expected object representation for " + value.getClass().getSimpleName());
            }
            return JsonMaps.copyObject(MAPPER.treeToValue(objNode, LinkedHashMap.class));
        } catch (JaException error) {
            throw error;
        } catch (JacksonException | RuntimeException error) {
            throw protocolFailure("Failed to encode " + value.getClass().getSimpleName(), error);
        }
    }

    /** Decodes a pure-JDK JSON object value into {@code type}, enforcing fail-closed required fields. */
    public static <T> T fromJsonValue(Object value, Class<T> type) {
        return fromJsonValue(value, type, null, false);
    }

    /** Decodes a pure-JDK JSON object value into {@code type} with optional attachment resolution controls. */
    public static <T> T fromJsonValue(
            Object value, Class<T> type, AttachmentResolver resolver, boolean omitExternalAttachments) {
        Objects.requireNonNull(type, "type");
        if (!(value instanceof Map<?, ?> map)) {
            throw JaException.protocolError("Expected object field: " + type.getSimpleName());
        }
        requireFields(map, type);
        try {
            JsonNode node = toExactNode(map);
            return fromJsonNode(node, type, resolver, omitExternalAttachments);
        } catch (JaException error) {
            throw error;
        } catch (RuntimeException error) {
            throw protocolFailure("Invalid " + type.getSimpleName(), error);
        }
    }

    /**
     * Converts pure-JDK JSON values into exact Jackson nodes, emitting integral nodes for
     * {@code scale <= 0} {@link BigDecimal}s so canonicalized maps satisfy strict float-to-int
     * coercion rejection while real decimals (e.g. {@code 1.5}) remain rejected.
     */
    private static JsonNode toExactNode(Object value) {
        JsonNodeFactory factory = MAPPER.getNodeFactory();
        if (value == null) {
            return factory.nullNode();
        }
        if (value instanceof Boolean bool) {
            return factory.booleanNode(bool);
        }
        if (value instanceof BigDecimal decimal) {
            if (decimal.scale() <= 0) {
                try {
                    return factory.numberNode(decimal.toBigIntegerExact());
                } catch (ArithmeticException ignored) {
                    // Fall through to a decimal node for unexpected non-integral scales.
                }
            }
            return factory.numberNode(decimal);
        }
        if (value instanceof BigInteger bigInteger) {
            return factory.numberNode(bigInteger);
        }
        if (value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte) {
            return factory.numberNode(((Number) value).longValue());
        }
        if (value instanceof Number number) {
            return factory.numberNode(JsonMaps.toBigDecimal(number));
        }
        if (value instanceof String string) {
            return factory.textNode(string);
        }
        if (value instanceof Collection<?> collection) {
            ArrayNode node = factory.arrayNode();
            for (Object item : collection) {
                node.add(toExactNode(item));
            }
            return node;
        }
        if (value instanceof Map<?, ?> map) {
            ObjectNode node = factory.objectNode();
            map.forEach((key, item) -> node.set(
                    String.valueOf(Objects.requireNonNull(key, "JSON object key")),
                    toExactNode(item)));
            return node;
        }
        throw JaException.protocolError("Unsupported JSON value type: " + value.getClass().getName());
    }

    /** Decodes a Jackson {@link JsonNode} into {@code type} enforcing fail-closed required fields. */
    static <T> T fromJsonNode(
            JsonNode node, Class<T> type, AttachmentResolver resolver, boolean omitExternalAttachments) {
        if (node == null || !node.isObject()) {
            throw JaException.protocolError("Expected object field: " + type.getSimpleName());
        }
        requireFields(node, type);
        try {
            ObjectReader reader = MAPPER.readerFor(type);
            if (resolver != null) {
                reader = reader.withAttribute(ATTR_ATTACHMENT_RESOLVER, resolver);
            }
            if (omitExternalAttachments) {
                reader = reader.withAttribute(ATTR_OMIT_EXTERNAL_ATTACHMENTS, Boolean.TRUE);
            }
            return reader.readValue(node);
        } catch (JaException error) {
            throw error;
        } catch (IOException | RuntimeException error) {
            Throwable cause = error;
            while (cause != null) {
                if (cause instanceof JaException ja) {
                    throw ja;
                }
                cause = cause.getCause();
            }
            throw protocolFailure("Invalid " + type.getSimpleName(), error);
        }
    }

    private static void requireFields(Map<?, ?> object, Class<?> type) {
        List<String> required = REQUIRED_FIELDS.get(type);
        if (required == null) {
            return;
        }
        for (String field : required) {
            if (object.get(field) == null) {
                throw JaException.protocolError("Missing required field '" + field + "' on " + type.getSimpleName());
            }
        }
    }

    private static void requireFields(JsonNode node, Class<?> type) {
        List<String> required = REQUIRED_FIELDS.get(type);
        if (required == null) {
            return;
        }
        for (String field : required) {
            JsonNode val = node.get(field);
            if (val == null || val.isNull() || val.isMissingNode()) {
                throw JaException.protocolError("Missing required field '" + field + "' on " + type.getSimpleName());
            }
        }
    }

    private static JaException protocolFailure(String message, Throwable error) {
        if (error instanceof JaException ja && ja.errorCode() == JaErrorCode.PROTOCOL_ERROR) {
            return ja;
        }
        return JaException.protocolError(message + ": " + error.getMessage(), error);
    }

    private static ObjectMapper createMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.registerModule(new Jdk8Module());
        mapper.registerModule(createDomainModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
        mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        mapper.enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        mapper.setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
        mapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxStringLength(DEFAULT_MAX_STRING_LENGTH)
                .build());
        mapper.coercionConfigFor(LogicalType.Integer)
                .setCoercion(CoercionInputShape.String, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail);
        mapper.coercionConfigFor(LogicalType.Float)
                .setCoercion(CoercionInputShape.String, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail);
        mapper.coercionConfigFor(LogicalType.Boolean)
                .setCoercion(CoercionInputShape.String, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Float, CoercionAction.Fail);
        mapper.setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.NONE);
        mapper.setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);
        mapper.setAnnotationIntrospector(new JacksonAnnotationIntrospector() {
            @Override
            public JsonCreator.Mode findCreatorAnnotation(
                    com.fasterxml.jackson.databind.cfg.MapperConfig<?> config, Annotated a) {
                if (a instanceof AnnotatedConstructor ctor && ctor.getDeclaringClass().isRecord()) {
                    RecordComponent[] components = ctor.getDeclaringClass().getRecordComponents();
                    Class<?>[] params = ctor.getAnnotated().getParameterTypes();
                    if (params.length == components.length) {
                        boolean match = true;
                        for (int i = 0; i < params.length; i++) {
                            if (params[i] != components[i].getType()) {
                                match = false;
                                break;
                            }
                        }
                        if (match) {
                            return JsonCreator.Mode.PROPERTIES;
                        }
                    }
                }
                return super.findCreatorAnnotation(config, a);
            }
        });
        return mapper;
    }

    private static SimpleModule createDomainModule() {
        SimpleModule module = new SimpleModule("JaDomainModule");

        // Keep only declared record components on Java 21 records so helper methods never leak.
        module.setSerializerModifier(new BeanSerializerModifier() {
            @Override
            public List<BeanPropertyWriter> changeProperties(
                    SerializationConfig config,
                    BeanDescription beanDesc,
                    List<BeanPropertyWriter> beanProperties) {
                Class<?> raw = beanDesc.getBeanClass();
                if (!raw.isRecord()) {
                    return beanProperties;
                }
                Set<String> components = Arrays.stream(raw.getRecordComponents())
                        .map(RecordComponent::getName)
                        .collect(Collectors.toSet());
                return beanProperties.stream()
                        .filter(p -> components.contains(p.getName()))
                        .toList();
            }
        });

        // Enforce REQUIRED_FIELDS recursively even when records are nested inside parents.
        module.setDeserializerModifier(new BeanDeserializerModifier() {
            @Override
            public JsonDeserializer<?> modifyDeserializer(
                    DeserializationConfig config,
                    BeanDescription beanDesc,
                    JsonDeserializer<?> deserializer) {
                Class<?> raw = beanDesc.getBeanClass();
                List<String> required = REQUIRED_FIELDS.get(raw);
                if (required == null || required.isEmpty()) {
                    return deserializer;
                }
                return new RequiredFieldsDeserializer(raw, required, deserializer);
            }
        });

        // Exact plain decimal string persistence for MoneyAmount.
        module.addSerializer(MoneyAmount.class, new JsonSerializer<>() {
            @Override
            public void serialize(MoneyAmount value, JsonGenerator gen, SerializerProvider serializers)
                    throws IOException {
                gen.writeStartObject();
                gen.writeStringField("amount", value.amount().toPlainString());
                gen.writeStringField("currency", value.currency());
                gen.writeEndObject();
            }
        });
        module.addDeserializer(MoneyAmount.class, new JsonDeserializer<>() {
            @Override
            public MoneyAmount deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                JsonNode n = p.readValueAsTree();
                return new MoneyAmount(new BigDecimal(reqText(n, "amount")), reqText(n, "currency"));
            }
        });

        // ToolOrigin sealed hierarchy.
        JsonSerializer<ToolOrigin> toolOriginSer = new JsonSerializer<>() {
            @Override
            public void serialize(ToolOrigin value, JsonGenerator gen, SerializerProvider serializers)
                    throws IOException {
                gen.writeStartObject();
                switch (value) {
                    case ToolOrigin.Local ignored -> gen.writeStringField("kind", "LOCAL");
                    case ToolOrigin.Extension ext -> {
                        gen.writeStringField("kind", "EXTENSION");
                        gen.writeStringField("extensionId", ext.extensionId());
                    }
                    case ToolOrigin.Mcp mcp -> {
                        gen.writeStringField("kind", "MCP");
                        gen.writeStringField("serverId", mcp.serverId());
                        gen.writeStringField("remoteToolName", mcp.remoteToolName());
                    }
                }
                gen.writeEndObject();
            }
        };
        module.addSerializer(ToolOrigin.class, toolOriginSer);
        registerSealedSerializer(module, ToolOrigin.class, toolOriginSer);
        module.addDeserializer(ToolOrigin.class, new JsonDeserializer<>() {
            @Override
            public ToolOrigin deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                JsonNode n = p.readValueAsTree();
                return switch (reqText(n, "kind")) {
                    case "LOCAL" -> ToolOrigin.local();
                    case "EXTENSION" -> ToolOrigin.extension(reqText(n, "extensionId"));
                    case "MCP" -> ToolOrigin.mcp(reqText(n, "serverId"), reqText(n, "remoteToolName"));
                    default -> throw JaException.protocolError("Unknown tool origin kind");
                };
            }
        });

        // Sealed Message & ContentBlock hierarchies with ContextAttributes attachment hooks.
        JsonSerializer<Message> messageSer = new JsonSerializer<>() {
            @Override
            public void serialize(Message value, JsonGenerator gen, SerializerProvider serializers)
                    throws IOException {
                AttachmentWriter writer = (AttachmentWriter) serializers.getAttribute(ATTR_ATTACHMENT_WRITER);
                gen.writeStartObject();
                switch (value) {
                    case UserMessage u -> {
                        gen.writeStringField("type", "user");
                        writeContent(gen, serializers, u.content(), writer);
                        gen.writeStringField("timestamp", u.timestamp().toString());
                    }
                    case AssistantMessage a -> {
                        gen.writeStringField("type", "assistant");
                        writeContent(gen, serializers, a.content(), writer);
                        gen.writeStringField("api", a.api());
                        gen.writeStringField("provider", a.provider());
                        gen.writeStringField("model", a.model());
                        writeNullableString(gen, "responseId", a.responseId());
                        gen.writeObjectField("usage", a.usage());
                        gen.writeStringField("stopReason", a.stopReason().name());
                        writeNullableString(gen, "errorMessage", a.errorMessage());
                        gen.writeStringField("timestamp", a.timestamp().toString());
                        gen.writeStringField("duration", a.duration().toString());
                    }
                    case ToolResultMessage r -> {
                        gen.writeStringField("type", "tool-result");
                        gen.writeStringField("toolCallId", r.toolCallId());
                        gen.writeStringField("toolName", r.toolName());
                        writeContent(gen, serializers, r.content(), writer);
                        gen.writeBooleanField("isError", r.isError());
                        gen.writeStringField("timestamp", r.timestamp().toString());
                        gen.writeStringField("duration", r.duration().toString());
                    }
                    case SystemMessage s -> {
                        gen.writeStringField("type", "system");
                        gen.writeStringField("content", s.content());
                        gen.writeObjectFieldStart("sections");
                        for (Map.Entry<String, String> entry : s.sections().entrySet()) {
                            writeNullableString(gen, entry.getKey(), entry.getValue());
                        }
                        gen.writeEndObject();
                        gen.writeStringField("timestamp", s.timestamp().toString());
                    }
                    default -> throw JaException.protocolError(
                            "Unsupported message type: " + value.getClass().getName());
                }
                gen.writeEndObject();
            }
        };
        module.addSerializer(Message.class, messageSer);
        registerSealedSerializer(module, Message.class, messageSer);
        module.addDeserializer(Message.class, new JsonDeserializer<>() {
            @Override
            public Message deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                JsonNode n = p.readValueAsTree();
                return decodeMessageNode(n, ctxt);
            }
        });
        module.addDeserializer(UserMessage.class, new JsonDeserializer<>() {
            @Override
            public UserMessage deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                Message m = decodeMessageNode(p.readValueAsTree(), ctxt);
                if (!(m instanceof UserMessage u)) {
                    throw JaException.protocolError("Expected UserMessage");
                }
                return u;
            }
        });
        module.addDeserializer(AssistantMessage.class, new JsonDeserializer<>() {
            @Override
            public AssistantMessage deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                Message m = decodeMessageNode(p.readValueAsTree(), ctxt);
                if (!(m instanceof AssistantMessage a)) {
                    throw JaException.protocolError("Expected AssistantMessage");
                }
                return a;
            }
        });
        module.addDeserializer(ToolResultMessage.class, new JsonDeserializer<>() {
            @Override
            public ToolResultMessage deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                Message m = decodeMessageNode(p.readValueAsTree(), ctxt);
                if (!(m instanceof ToolResultMessage r)) {
                    throw JaException.protocolError("Expected ToolResultMessage");
                }
                return r;
            }
        });
        module.addDeserializer(SystemMessage.class, new JsonDeserializer<>() {
            @Override
            public SystemMessage deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                Message m = decodeMessageNode(p.readValueAsTree(), ctxt);
                if (!(m instanceof SystemMessage s)) {
                    throw JaException.protocolError("Expected SystemMessage");
                }
                return s;
            }
        });
        module.addDeserializer(ImageContent.class, new JsonDeserializer<>() {
            @Override
            public ImageContent deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                ContentBlock b = decodeContentBlockNode(p.readValueAsTree(), ctxt);
                if (!(b instanceof ImageContent img)) {
                    throw JaException.protocolError("Expected ImageContent");
                }
                return img;
            }
        });

        JsonSerializer<ContentBlock> contentBlockSer = new JsonSerializer<>() {
            @Override
            public void serialize(ContentBlock value, JsonGenerator gen, SerializerProvider serializers)
                    throws IOException {
                writeContentBlock(gen, value);
            }
        };
        module.addSerializer(ContentBlock.class, contentBlockSer);
        registerSealedSerializer(module, ContentBlock.class, contentBlockSer);
        module.addDeserializer(ContentBlock.class, new JsonDeserializer<>() {
            @Override
            public ContentBlock deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                return decodeContentBlockNode(p.readValueAsTree(), ctxt);
            }
        });

        // Sealed SuspensionRequest & SuspensionAnswer hierarchies.
        JsonSerializer<SuspensionRequest> suspReqSer = new JsonSerializer<>() {
            @Override
            public void serialize(SuspensionRequest value, JsonGenerator gen, SerializerProvider serializers)
                    throws IOException {
                gen.writeStartObject();
                switch (value) {
                    case ApprovalRequest a -> {
                        gen.writeStringField("kind", SuspensionKind.APPROVAL.name());
                        gen.writeStringField("toolCallId", a.toolCallId());
                        gen.writeStringField("toolName", a.toolName());
                        gen.writeObjectField("argumentSummary", a.argumentSummary());
                        writeNullableString(gen, "reason", a.reason());
                    }
                    case InputRequest i -> {
                        gen.writeStringField("kind", SuspensionKind.USER_INPUT.name());
                        gen.writeStringField("title", i.title());
                        writeNullableString(gen, "description", i.description());
                        gen.writeObjectField("schema", i.schema());
                    }
                    case ChildWaitRequest w -> {
                        gen.writeStringField("kind", SuspensionKind.CHILD_WAIT.name());
                        gen.writeObjectField("childRuns", w.childRuns());
                        gen.writeBooleanField("requireAll", w.requireAll());
                        writeNullableString(gen, "waitUntil", w.waitUntil() == null ? null : w.waitUntil().toString());
                    }
                    case ExternalCallRequest e -> {
                        gen.writeStringField("kind", SuspensionKind.EXTERNAL_CALL.name());
                        gen.writeStringField("toolCallId", e.toolCallId());
                        gen.writeStringField("toolName", e.toolName());
                        gen.writeObjectField("arguments", e.arguments());
                        writeNullableString(gen, "targetHint", e.targetHint());
                        gen.writeStringField("executionKey", e.executionKey());
                        writeNullableString(gen, "expiresAt", e.expiresAt() == null ? null : e.expiresAt().toString());
                    }
                    default -> throw JaException.protocolError(
                            "Unsupported suspension request type: " + value.getClass().getName());
                }
                gen.writeEndObject();
            }
        };
        module.addSerializer(SuspensionRequest.class, suspReqSer);
        registerSealedSerializer(module, SuspensionRequest.class, suspReqSer);
        module.addDeserializer(SuspensionRequest.class, new JsonDeserializer<>() {
            @Override
            public SuspensionRequest deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                JsonNode n = p.readValueAsTree();
                SuspensionKind kind = SuspensionKind.valueOf(reqText(n, "kind"));
                return switch (kind) {
                    case APPROVAL -> new ApprovalRequest(
                            reqText(n, "toolCallId"),
                            reqText(n, "toolName"),
                            reqObj(n, "argumentSummary"),
                            optText(n, "reason"));
                    case USER_INPUT -> new InputRequest(
                            reqText(n, "title"),
                            optText(n, "description"),
                            reqObj(n, "schema"));
                    case CHILD_WAIT -> {
                        JsonNode runsNode = n.get("childRuns");
                        if (runsNode == null || !runsNode.isArray()) {
                            throw JaException.protocolError("Expected array field: childRuns");
                        }
                        List<RunKey> runs = new ArrayList<>(runsNode.size());
                        for (JsonNode child : runsNode) {
                            runs.add(MAPPER.treeToValue(child, RunKey.class));
                        }
                        yield new ChildWaitRequest(runs, reqBool(n, "requireAll"), optInstant(n, "waitUntil"));
                    }
                    case EXTERNAL_CALL -> new ExternalCallRequest(
                            reqText(n, "toolCallId"),
                            reqText(n, "toolName"),
                            reqObj(n, "arguments"),
                            optText(n, "targetHint"),
                            reqText(n, "executionKey"),
                            optInstant(n, "expiresAt"));
                    default -> throw JaException.protocolError("Unsupported suspension kind: " + kind);
                };
            }
        });

        JsonSerializer<SuspensionAnswer> suspAnsSer = new JsonSerializer<>() {
            @Override
            public void serialize(SuspensionAnswer value, JsonGenerator gen, SerializerProvider serializers)
                    throws IOException {
                gen.writeStartObject();
                switch (value) {
                    case ApprovalAnswer a -> {
                        gen.writeStringField("kind", SuspensionKind.APPROVAL.name());
                        gen.writeBooleanField("approved", a.approved());
                        writeNullableString(gen, "reason", a.reason());
                    }
                    case InputSubmission i -> {
                        gen.writeStringField("kind", SuspensionKind.USER_INPUT.name());
                        gen.writeObjectField("values", i.values());
                    }
                    case ChildWaitResult w -> {
                        gen.writeStringField("kind", SuspensionKind.CHILD_WAIT.name());
                        gen.writeObjectField("outcomes", w.outcomes());
                        gen.writeBooleanField("timedOut", w.timedOut());
                    }
                    case ExternalCallAnswer e -> {
                        gen.writeStringField("kind", SuspensionKind.EXTERNAL_CALL.name());
                        gen.writeObjectField("result", e.result());
                    }
                    default -> throw JaException.protocolError(
                            "Unsupported suspension answer type: " + value.getClass().getName());
                }
                gen.writeEndObject();
            }
        };
        module.addSerializer(SuspensionAnswer.class, suspAnsSer);
        registerSealedSerializer(module, SuspensionAnswer.class, suspAnsSer);
        module.addDeserializer(SuspensionAnswer.class, new JsonDeserializer<>() {
            @Override
            public SuspensionAnswer deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                JsonNode n = p.readValueAsTree();
                SuspensionKind kind = SuspensionKind.valueOf(reqText(n, "kind"));
                return switch (kind) {
                    case APPROVAL -> new ApprovalAnswer(reqBool(n, "approved"), optText(n, "reason"));
                    case USER_INPUT -> new InputSubmission(reqObj(n, "values"));
                    case CHILD_WAIT -> {
                        JsonNode outNode = n.get("outcomes");
                        if (outNode == null || !outNode.isArray()) {
                            throw JaException.protocolError("Expected array field: outcomes");
                        }
                        List<ChildOutcomeSummary> outcomes = new ArrayList<>(outNode.size());
                        for (JsonNode child : outNode) {
                            outcomes.add(MAPPER.treeToValue(child, ChildOutcomeSummary.class));
                        }
                        yield new ChildWaitResult(outcomes, reqBool(n, "timedOut"));
                    }
                    case EXTERNAL_CALL -> {
                        JsonNode resultNode = n.get("result");
                        if (resultNode == null || resultNode.isNull() || !resultNode.isObject()) {
                            throw JaException.protocolError("Expected object field: result");
                        }
                        yield new ExternalCallAnswer(MAPPER.treeToValue(resultNode, ToolResult.class));
                    }
                    default -> throw JaException.protocolError("Unsupported suspension kind: " + kind);
                };
            }
        });

        // Strict AccessScope check to reject malformed strings cleanly.
        module.addDeserializer(
                io.github.kongweiguang.ja.agent.profile.AccessScope.class,
                new JsonDeserializer<>() {
                    @Override
                    public io.github.kongweiguang.ja.agent.profile.AccessScope deserialize(
                            JsonParser p, DeserializationContext ctxt) throws IOException {
                        JsonNode n = p.readValueAsTree();
                        if (!n.isObject()) {
                            throw JaException.protocolError("Expected object field: AccessScope");
                        }
                        String mode = reqText(n, "mode");
                        JsonNode idsNode = n.get("allowedIds");
                        Set<String> ids = new java.util.LinkedHashSet<>();
                        if (idsNode != null && !idsNode.isNull()) {
                            if (!idsNode.isArray()) {
                                throw JaException.protocolError("Expected array field: allowedIds");
                            }
                            for (JsonNode item : idsNode) {
                                if (!item.isTextual()) {
                                    throw JaException.protocolError("Expected string element in allowedIds");
                                }
                                ids.add(item.textValue());
                            }
                        }
                        io.github.kongweiguang.ja.agent.profile.AccessScope.Mode parsedMode =
                                io.github.kongweiguang.ja.agent.profile.AccessScope.Mode.valueOf(mode);
                        if (parsedMode == io.github.kongweiguang.ja.agent.profile.AccessScope.Mode.ONLY
                                && ids.isEmpty()) {
                            throw JaException.protocolError(
                                    "ONLY access scope requires at least one allowedId");
                        }
                        return new io.github.kongweiguang.ja.agent.profile.AccessScope(parsedMode, ids);
                    }
                });

        return module;
    }

    private static void writeContent(
            JsonGenerator gen, SerializerProvider serializers, List<ContentBlock> content, AttachmentWriter writer)
            throws IOException {
        gen.writeArrayFieldStart("content");
        for (ContentBlock block : content) {
            if (writer != null && block instanceof AttachmentContent attachment && attachment.isInline()) {
                AttachmentRef ref = writer.write(attachment);
                if (ref == null) {
                    throw JaException.protocolError("AttachmentWriter returned null reference");
                }
                writeAttachmentRef(gen, ref);
            } else {
                writeContentBlock(gen, block);
            }
        }
        gen.writeEndArray();
    }

    static void writeContentBlock(JsonGenerator gen, ContentBlock block) throws IOException {
        gen.writeStartObject();
        switch (block) {
            case TextContent t -> {
                gen.writeStringField("type", "text");
                gen.writeStringField("text", t.text());
                writeNullableString(gen, "textSignature", t.textSignature());
            }
            case ThinkingContent th -> {
                gen.writeStringField("type", "thinking");
                gen.writeStringField("thinking", th.thinking());
                writeNullableString(gen, "thinkingSignature", th.thinkingSignature());
                gen.writeBooleanField("redacted", th.redacted());
            }
            case ImageContent img -> {
                gen.writeStringField("type", "image");
                if (img.isUrl()) {
                    gen.writeStringField("url", img.url());
                    writeNullableString(gen, "mimeType", img.mimeType());
                } else {
                    gen.writeStringField("base64Data", img.base64Data());
                    gen.writeStringField("mimeType", img.mimeType());
                }
            }
            case DocumentContent d -> {
                gen.writeStringField("type", "document");
                gen.writeStringField("base64Data", d.base64Data());
                gen.writeStringField("mimeType", d.mimeType());
                gen.writeStringField("fileName", d.fileName());
            }
            case ToolCall c -> {
                gen.writeStringField("type", "tool-call");
                gen.writeStringField("id", c.id());
                gen.writeStringField("name", c.name());
                gen.writeObjectField("arguments", c.arguments());
                writeNullableString(gen, "argumentsError", c.argumentsError());
                if (c.thoughtSignature() != null) {
                    gen.writeStringField("thoughtSignature", c.thoughtSignature());
                }
            }
            default -> throw JaException.protocolError("Unsupported content type: " + block.getClass().getName());
        }
        gen.writeEndObject();
    }

    private static void writeAttachmentRef(JsonGenerator gen, AttachmentRef ref) throws IOException {
        gen.writeStartObject();
        gen.writeStringField("type", "attachment");
        gen.writeStringField("attachmentId", ref.attachmentId());
        gen.writeStringField("modality", ref.modality().name());
        gen.writeStringField("mimeType", ref.mimeType());
        writeNullableString(gen, "fileName", ref.fileName());
        gen.writeNumberField("sizeBytes", ref.sizeBytes());
        gen.writeStringField("sha256", ref.sha256());
        gen.writeEndObject();
    }

    private static Message decodeMessageNode(JsonNode n, DeserializationContext ctxt) throws IOException {
        if (n == null || !n.isObject()) {
            throw JaException.protocolError("Expected object field: message");
        }
        AttachmentResolver resolver = (AttachmentResolver) ctxt.getAttribute(ATTR_ATTACHMENT_RESOLVER);
        boolean omit = Boolean.TRUE.equals(ctxt.getAttribute(ATTR_OMIT_EXTERNAL_ATTACHMENTS));
        String type = reqText(n, "type");
        return switch (type) {
            case "user" -> new UserMessage(
                    decodeContentList(n.get("content"), resolver, omit),
                    Instant.parse(reqText(n, "timestamp")));
            case "assistant" -> {
                JsonNode usageNode = n.get("usage");
                Usage usage = (usageNode == null || usageNode.isNull())
                        ? null
                        : MAPPER.treeToValue(usageNode, Usage.class);
                yield new AssistantMessage(
                        decodeContentList(n.get("content"), resolver, omit),
                        reqText(n, "api"),
                        reqText(n, "provider"),
                        reqText(n, "model"),
                        optText(n, "responseId"),
                        usage,
                        StopReason.valueOf(reqText(n, "stopReason")),
                        optText(n, "errorMessage"),
                        Instant.parse(reqText(n, "timestamp")),
                        Duration.parse(reqText(n, "duration")));
            }
            case "tool-result" -> new ToolResultMessage(
                    reqText(n, "toolCallId"),
                    reqText(n, "toolName"),
                    decodeContentList(n.get("content"), resolver, omit),
                    reqBool(n, "isError"),
                    Instant.parse(reqText(n, "timestamp")),
                    Duration.parse(reqText(n, "duration")));
            case "system" -> {
                JsonNode sectionsNode = n.get("sections");
                if (sectionsNode == null || !sectionsNode.isObject()) {
                    throw JaException.protocolError("Expected object field: sections");
                }
                Map<String, String> sections = new LinkedHashMap<>();
                Iterator<Map.Entry<String, JsonNode>> it = sectionsNode.fields();
                while (it.hasNext()) {
                    Map.Entry<String, JsonNode> e = it.next();
                    JsonNode v = e.getValue();
                    if (v == null || v.isNull()) {
                        sections.put(e.getKey(), null);
                    } else if (v.isTextual()) {
                        sections.put(e.getKey(), v.textValue());
                    } else {
                        throw JaException.protocolError("Expected nullable string field: section " + e.getKey());
                    }
                }
                yield new SystemMessage(reqText(n, "content"), sections, Instant.parse(reqText(n, "timestamp")));
            }
            default -> throw JaException.protocolError("Unknown persisted message type: " + type);
        };
    }

    private static List<ContentBlock> decodeContentList(
            JsonNode arrayNode, AttachmentResolver resolver, boolean omit) {
        if (arrayNode == null || !arrayNode.isArray()) {
            throw JaException.protocolError("Expected array field: content");
        }
        List<ContentBlock> result = new ArrayList<>(arrayNode.size());
        for (JsonNode child : arrayNode) {
            ContentBlock decoded = decodeContentBlockNode(child, resolver, omit);
            if (decoded != null) {
                result.add(decoded);
            }
        }
        return List.copyOf(result);
    }

    private static ContentBlock decodeContentBlockNode(JsonNode n, DeserializationContext ctxt) {
        AttachmentResolver resolver = (AttachmentResolver) ctxt.getAttribute(ATTR_ATTACHMENT_RESOLVER);
        boolean omit = Boolean.TRUE.equals(ctxt.getAttribute(ATTR_OMIT_EXTERNAL_ATTACHMENTS));
        return decodeContentBlockNode(n, resolver, omit);
    }

    private static ContentBlock decodeContentBlockNode(
            JsonNode n, AttachmentResolver resolver, boolean omit) {
        if (n == null || !n.isObject()) {
            throw JaException.protocolError("Expected object field: content block");
        }
        String type = reqText(n, "type");
        return switch (type) {
            case "text" -> new TextContent(reqText(n, "text"), optText(n, "textSignature"));
            case "thinking" -> new ThinkingContent(
                    reqText(n, "thinking"), optText(n, "thinkingSignature"), reqBool(n, "redacted"));
            case "image" -> {
                String url = optText(n, "url");
                String base64 = optText(n, "base64Data");
                if (url != null && base64 != null) {
                    throw JaException.protocolError("Image block cannot contain both url and base64Data");
                }
                yield url != null
                        ? ImageContent.url(url, optText(n, "mimeType"))
                        : new ImageContent(reqText(n, "base64Data"), reqText(n, "mimeType"));
            }
            case "document" -> new DocumentContent(
                    reqText(n, "base64Data"), reqText(n, "mimeType"), reqText(n, "fileName"));
            case "attachment" -> {
                AttachmentRef ref = decodeAttachmentRefNode(n);
                if (omit) {
                    yield null;
                }
                if (resolver == null) {
                    throw JaException.protocolError(
                            "AttachmentResolver is required to materialize attachment reference: "
                                    + ref.attachmentId());
                }
                AttachmentContent resolved = resolver.resolve(ref);
                if (resolved == null) {
                    throw JaException.protocolError(
                            "AttachmentResolver returned null for attachment reference: "
                                    + ref.attachmentId());
                }
                yield resolved;
            }
            case "tool-call" -> new ToolCall(
                    reqText(n, "id"),
                    reqText(n, "name"),
                    reqObj(n, "arguments"),
                    optText(n, "argumentsError"),
                    optText(n, "thoughtSignature"));
            default -> throw JaException.protocolError("Unknown persisted content type: " + type);
        };
    }

    static AttachmentRef decodeAttachmentRefNode(JsonNode n) {
        try {
            String modalityName = reqText(n, "modality");
            MediaModality modality;
            try {
                modality = MediaModality.valueOf(modalityName);
            } catch (IllegalArgumentException error) {
                throw JaException.protocolError("Unknown attachment modality: " + modalityName, error);
            }
            return new AttachmentRef(
                    reqText(n, "attachmentId"),
                    modality,
                    reqText(n, "mimeType"),
                    optText(n, "fileName"),
                    reqLong(n, "sizeBytes"),
                    reqText(n, "sha256"));
        } catch (JaException error) {
            throw error;
        } catch (RuntimeException error) {
            throw JaException.protocolError("Invalid attachment reference: " + error.getMessage(), error);
        }
    }

    private static void writeNullableString(JsonGenerator gen, String name, String value) throws IOException {
        if (value == null) {
            gen.writeNullField(name);
        } else {
            gen.writeStringField(name, value);
        }
    }

    private static String reqText(JsonNode node, String field) {
        JsonNode val = node == null ? null : node.get(field);
        if (val == null || !val.isTextual()) {
            throw JaException.protocolError("Expected string field: " + field);
        }
        return val.textValue();
    }

    private static String optText(JsonNode node, String field) {
        JsonNode val = node == null ? null : node.get(field);
        if (val == null || val.isNull() || val.isMissingNode()) {
            return null;
        }
        if (!val.isTextual()) {
            throw JaException.protocolError("Expected nullable string field: " + field);
        }
        return val.textValue();
    }

    private static boolean reqBool(JsonNode node, String field) {
        JsonNode val = node == null ? null : node.get(field);
        if (val == null || !val.isBoolean()) {
            throw JaException.protocolError("Expected boolean field: " + field);
        }
        return val.booleanValue();
    }

    private static long reqLong(JsonNode node, String field) {
        JsonNode val = node == null ? null : node.get(field);
        if (val == null || !val.isNumber() || !val.canConvertToLong()) {
            throw JaException.protocolError("Expected numeric field: " + field);
        }
        if (!val.isIntegralNumber()) {
            try {
                return val.decimalValue().longValueExact();
            } catch (ArithmeticException error) {
                throw JaException.protocolError("Numeric field is not an exact long: " + field, error);
            }
        }
        return val.longValue();
    }

    private static Instant optInstant(JsonNode node, String field) {
        String text = optText(node, field);
        return text == null ? null : Instant.parse(text);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> reqObj(JsonNode node, String field) {
        JsonNode val = node == null ? null : node.get(field);
        if (val == null || !val.isObject()) {
            throw JaException.protocolError("Expected object field: " + field);
        }
        try {
            return JsonMaps.copyObject(MAPPER.treeToValue(val, LinkedHashMap.class));
        } catch (JacksonException error) {
            throw protocolFailure("Invalid object field: " + field, error);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <T> void registerSealedSerializer(
            SimpleModule module, Class<T> base, JsonSerializer<T> serializer) {
        Class<?>[] permitted = base.getPermittedSubclasses();
        if (permitted == null) {
            return;
        }
        for (Class<?> sub : permitted) {
            if (sub.isSealed()) {
                registerSealedSerializer(module, (Class) sub, serializer);
            } else if (!sub.isInterface()) {
                module.addSerializer((Class) sub, serializer);
            }
        }
    }

    private static final class RequiredFieldsDeserializer
            extends StdDeserializer<Object> implements ResolvableDeserializer {
        private final Class<?> targetType;
        private final List<String> requiredFields;
        private final JsonDeserializer<?> delegate;

        private RequiredFieldsDeserializer(
                Class<?> targetType, List<String> requiredFields, JsonDeserializer<?> delegate) {
            super(targetType);
            this.targetType = targetType;
            this.requiredFields = requiredFields;
            this.delegate = delegate;
        }

        @Override
        public void resolve(DeserializationContext ctxt) throws JsonMappingException {
            if (delegate instanceof ResolvableDeserializer resolvable) {
                resolvable.resolve(ctxt);
            }
        }

        @Override
        public Object deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
            JsonNode node = p.readValueAsTree();
            if (node == null || !node.isObject()) {
                throw JaException.protocolError("Expected object field: " + targetType.getSimpleName());
            }
            for (String field : requiredFields) {
                JsonNode val = node.get(field);
                if (val == null || val.isNull() || val.isMissingNode()) {
                    throw JaException.protocolError(
                            "Missing required field '" + field + "' on " + targetType.getSimpleName());
                }
            }
            try (JsonParser treeParser = node.traverse(p.getCodec())) {
                treeParser.nextToken();
                return delegate.deserialize(treeParser, ctxt);
            }
        }
    }
}
