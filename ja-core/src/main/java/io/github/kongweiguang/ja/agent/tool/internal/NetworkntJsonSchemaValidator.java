/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.internal;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import com.networknt.schema.resource.SchemaLoader;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * NetworkNT 1.5.9 Draft 2020-12 adapter with Jackson nodes confined to infrastructure.
 *
 * <p>Exact decimal parsing prevents binary floating-point rounding from distorting numeric schema
 * checks such as {@code multipleOf} and bounds, while {@code typeLoose=false} and
 * {@code formatAssertionsEnabled=true} enforce strict Draft 2020-12 validation semantics.
 * All external URI {@code $ref} schema loaders are cleared and replaced with a fail-closed loader
 * to prevent SSRF or local file probing, and compiled schemas are cached in a bounded LRU map
 * keyed by canonical schema JSON.
 *
 * @author kongweiguang
 */
public final class NetworkntJsonSchemaValidator implements JsonSchemaValidator {
    private static final int MAX_CACHED_SCHEMAS = 256;

    private final ObjectMapper objectMapper;
    private final JsonSchemaFactory schemaFactory;
    private final SchemaValidatorsConfig validatorsConfig;
    private final Map<String, JsonSchema> schemaCache;

    /** Creates a thread-safe validator using a private Jackson 2 mapper with exact decimals. */
    public NetworkntJsonSchemaValidator() {
        objectMapper = new ObjectMapper()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
        SchemaLoader denyExternal = iri -> () -> {
            throw new IOException("External JSON Schema $ref resolution is disabled");
        };
        schemaFactory = JsonSchemaFactory.builder(
                        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012))
                .schemaLoaders(loaders -> {
                    loaders.values(List::clear);
                    loaders.add(denyExternal);
                })
                .build();
        validatorsConfig = SchemaValidatorsConfig.builder()
                .typeLoose(false)
                .formatAssertionsEnabled(true)
                .build();
        schemaCache = Collections.synchronizedMap(new LinkedHashMap<>(64, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, JsonSchema> eldest) {
                return size() > MAX_CACHED_SCHEMAS;
            }
        });
    }

    /** Returns sorted validation messages so model feedback and tests are deterministic. */
    @Override
    public List<String> validate(Map<String, Object> schema, Map<String, Object> arguments) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(arguments, "arguments");
        try {
            JsonSchema validationSchema = resolveCompiledSchema(schema);
            JsonNode argumentNode = objectMapper.valueToTree(arguments);
            Set<ValidationMessage> messages = validationSchema.validate(argumentNode);
            return messages.stream().map(ValidationMessage::getMessage).sorted().toList();
        } catch (JaException error) {
            throw error;
        } catch (Exception error) {
            throw JaException.internalError("JSON Schema validation failed", error);
        }
    }

    private JsonSchema resolveCompiledSchema(Map<String, Object> schema) {
        String key = JsonMaps.canonical(schema);
        JsonSchema cached = schemaCache.get(key);
        if (cached != null) {
            return cached;
        }
        JsonNode schemaNode = objectMapper.valueToTree(schema);
        JsonSchema compiled = schemaFactory.getSchema(schemaNode, validatorsConfig);
        schemaCache.put(key, compiled);
        return compiled;
    }
}
