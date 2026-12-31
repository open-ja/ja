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
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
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
 *
 * @author kongweiguang
 */
public final class NetworkntJsonSchemaValidator implements JsonSchemaValidator {
    private final ObjectMapper objectMapper;
    private final JsonSchemaFactory schemaFactory;
    private final SchemaValidatorsConfig validatorsConfig;

    /** Creates a thread-safe validator using a private Jackson 2 mapper with exact decimals. */
    public NetworkntJsonSchemaValidator() {
        objectMapper = new ObjectMapper()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
        schemaFactory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
        validatorsConfig = SchemaValidatorsConfig.builder()
                .typeLoose(false)
                .formatAssertionsEnabled(true)
                .build();
    }

    /** Returns sorted validation messages so model feedback and tests are deterministic. */
    @Override
    public List<String> validate(Map<String, Object> schema, Map<String, Object> arguments) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(arguments, "arguments");
        try {
            JsonNode schemaNode = objectMapper.valueToTree(schema);
            JsonNode argumentNode = objectMapper.valueToTree(arguments);
            JsonSchema validationSchema = schemaFactory.getSchema(schemaNode, validatorsConfig);
            Set<ValidationMessage> messages = validationSchema.validate(argumentNode);
            return messages.stream().map(ValidationMessage::getMessage).sorted().toList();
        } catch (JaException error) {
            throw error;
        } catch (Exception error) {
            throw JaException.internalError("JSON Schema validation failed", error);
        }
    }
}
