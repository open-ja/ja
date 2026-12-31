/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import io.github.kongweiguang.ja.agent.tool.internal.JavaTypeSchemaGenerator;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.Map;

/**
 * Factory for validated structured-output contracts with stable default policy values.
 *
 * @author kongweiguang
 */
public final class OutputContracts {
    /** Default number of correction attempts after the initial invalid answer. */
    public static final int DEFAULT_MAX_CORRECTION_ATTEMPTS = 2;
    /** Default structured-output strategy selection mode. */
    public static final OutputStrategyMode DEFAULT_STRATEGY = OutputStrategyMode.AUTO;
    /** Stable sentinel contract identifier representing plain-text {@code AgentRun<String>} output. */
    public static final String TEXT_CONTRACT_ID = "text";
    @SuppressWarnings("unchecked")
    private static final Class<Map<String, Object>> JSON_OBJECT_TYPE =
            (Class<Map<String, Object>>) (Class<?>) Map.class;
    private static final Map<String, Object> TEXT_SCHEMA = JsonMaps.builder()
            .put("$schema", "https://json-schema.org/draft/2020-12/schema")
            .put("type", "object")
            .put("properties", Map.of())
            .put("additionalProperties", false)
            .put("description", "Sentinel contract representing plain-text AgentRun<String> output.")
            .build();
    private static final OutputContract<String> TEXT_CONTRACT =
            new OutputContract<>(TEXT_CONTRACT_ID, String.class, TEXT_SCHEMA, DEFAULT_STRATEGY, 0);
    private static final JavaTypeSchemaGenerator SCHEMA_GENERATOR = new JavaTypeSchemaGenerator();

    /** Prevents instantiation of this utility class. */
    private OutputContracts() {
    }

    /**
     * Returns the sentinel contract used to represent plain-text {@code AgentRun<String>} runs.
     *
     * <p>{@link OutputContract} requires an object-root schema and non-null concrete result type,
     * so this sentinel uses a closed empty Draft 2020-12 object schema with zero correction
     * attempts. Request planners and the run engine recognize {@link #TEXT_CONTRACT_ID} via
     * {@link #isText(OutputContract)} and bypass structured JSON response formatting.
     *
     * @return reusable immutable plain-text sentinel contract
     */
    public static OutputContract<String> text() {
        return TEXT_CONTRACT;
    }

    /**
     * Returns whether the given contract is the plain-text sentinel contract.
     *
     * @param contract contract to inspect, possibly {@code null}
     * @return {@code true} only for the {@value #TEXT_CONTRACT_ID} {@link String} sentinel contract
     */
    public static boolean isText(OutputContract<?> contract) {
        return contract != null
                && TEXT_CONTRACT_ID.equals(contract.id())
                && contract.resultType() == String.class;
    }

    /** Builds a Record contract with generated strict schema and default policy values. */
    public static <T extends Record> OutputContract<T> forRecord(String id, Class<T> resultType) {
        return forRecord(id, resultType, DEFAULT_STRATEGY, DEFAULT_MAX_CORRECTION_ATTEMPTS);
    }

    /** Builds a Record contract with generated strict schema and explicit policy values. */
    public static <T extends Record> OutputContract<T> forRecord(
            String id,
            Class<T> resultType,
            OutputStrategyMode strategy,
            int maxCorrectionAttempts) {
        if (resultType == null) {
            throw JaException.invalidArgument("record resultType is required");
        }
        if (!resultType.isRecord()) {
            throw JaException.invalidArgument(
                    "forRecord requires a Record resultType: " + resultType.getName());
        }
        Map<String, Object> schema = SCHEMA_GENERATOR.generateForStructuredOutput(resultType);
        return new OutputContract<>(id, resultType, schema, strategy, maxCorrectionAttempts);
    }

    /** Builds a contract from an explicit schema using default policy values. */
    public static <T> OutputContract<T> of(String id, Class<T> resultType, Map<String, Object> schema) {
        return of(id, resultType, schema, DEFAULT_STRATEGY, DEFAULT_MAX_CORRECTION_ATTEMPTS);
    }

    /** Builds a contract from an explicit schema and explicit policy values. */
    public static <T> OutputContract<T> of(
            String id,
            Class<T> resultType,
            Map<String, Object> schema,
            OutputStrategyMode strategy,
            int maxCorrectionAttempts) {
        return new OutputContract<>(id, resultType, schema, strategy, maxCorrectionAttempts);
    }

    /** Builds a JSON-object map contract from an explicit schema using default policy values. */
    public static OutputContract<Map<String, Object>> json(String id, Map<String, Object> schema) {
        return json(id, schema, DEFAULT_STRATEGY, DEFAULT_MAX_CORRECTION_ATTEMPTS);
    }

    /** Builds a JSON-object map contract from an explicit schema and explicit policy values. */
    public static OutputContract<Map<String, Object>> json(
            String id,
            Map<String, Object> schema,
            OutputStrategyMode strategy,
            int maxCorrectionAttempts) {
        return new OutputContract<>(id, JSON_OBJECT_TYPE, schema, strategy, maxCorrectionAttempts);
    }
}
