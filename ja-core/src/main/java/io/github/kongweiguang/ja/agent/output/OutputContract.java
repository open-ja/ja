/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Immutable structured-output contract binding a stable identity to a result type and strict schema.
 *
 * <p>The contract validates its schema locally without any JSON codec dependency so the domain layer
 * stays pure Java and fingerprints stay deterministic across processes and serialization libraries.
 *
 * @author kongweiguang
 * @param id stable contract identity matching {@code [a-zA-Z0-9._-]{1,128}}
 * @param resultType concrete Java result type decoded from the validated JSON value
 * @param schema root-object JSON Schema describing the accepted payload
 * @param strategy explicit or automatic structured-output strategy mode
 * @param maxCorrectionAttempts bounded correction budget in the inclusive range 0..5
 * @param <T> decoded result type
 */
public record OutputContract<T>(
        String id,
        Class<T> resultType,
        Map<String, Object> schema,
        OutputStrategyMode strategy,
        int maxCorrectionAttempts) {
    private static final Pattern VALID_ID = Pattern.compile("^[a-zA-Z0-9._-]{1,128}$");
    private static final int MAX_CORRECTION_ATTEMPTS = 5;

    /** Validates identity, result type, schema root and references, strategy, and correction budget. */
    public OutputContract {
        if (id == null || id.isBlank() || !VALID_ID.matcher(id).matches()) {
            throw JaException.invalidArgument(
                    "output contract id must match [a-zA-Z0-9._-]{1,128}");
        }
        validateResultType(resultType);
        if (schema == null) {
            throw JaException.invalidArgument("output contract schema is required");
        }
        schema = JsonMaps.copyObject(schema);
        validateSchema(schema);
        if (strategy == null) {
            throw JaException.invalidArgument("output contract strategy is required");
        }
        if (maxCorrectionAttempts < 0 || maxCorrectionAttempts > MAX_CORRECTION_ATTEMPTS) {
            throw JaException.invalidArgument(
                    "maxCorrectionAttempts must be between 0 and " + MAX_CORRECTION_ATTEMPTS);
        }
    }

    /**
     * Computes a stable SHA-256 fingerprint over identity, result type, and canonical schema JSON.
     *
     * <p>Strategy and correction budget are execution policy rather than contract shape, so changing
     * them through the wither helpers intentionally preserves the fingerprint.
     *
     * @return lowercase hexadecimal SHA-256 digest
     */
    public String fingerprint() {
        String material = id + "|" + resultType.getName() + "|" + JsonMaps.canonical(schema);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(material.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException error) {
            throw JaException.internalError("SHA-256 is unavailable", error);
        }
    }

    /** Returns a copy using a different strategy mode while preserving the contract shape. */
    public OutputContract<T> withStrategy(OutputStrategyMode strategy) {
        return new OutputContract<>(id, resultType, schema, strategy, maxCorrectionAttempts);
    }

    /** Returns a copy using a different correction budget while preserving the contract shape. */
    public OutputContract<T> withMaxCorrectionAttempts(int maxCorrectionAttempts) {
        return new OutputContract<>(id, resultType, schema, strategy, maxCorrectionAttempts);
    }

    /** Rejects non-reference, array, void, and untyped Object result types. */
    private static void validateResultType(Class<?> resultType) {
        if (resultType == null) {
            throw JaException.invalidArgument("output contract resultType is required");
        }
        if (resultType.isPrimitive()
                || resultType.isArray()
                || resultType == void.class
                || resultType == Void.class
                || resultType == Object.class) {
            throw JaException.invalidArgument(
                    "output contract resultType must be a concrete non-array reference type: "
                            + resultType.getName());
        }
    }

    /** Requires an object-root schema and rejects every external or malformed reference. */
    private static void validateSchema(Map<String, Object> schema) {
        Object rootType = schema.get("type");
        if (!"object".equals(rootType)) {
            throw JaException.invalidArgument("output contract schema root type must be object");
        }
        validateRefs(schema, "$");
    }

    /** Walks objects and arrays so nested references cannot bypass local-only enforcement. */
    private static void validateRefs(Object value, String path) {
        if (value instanceof Map<?, ?> object) {
            for (Map.Entry<?, ?> entry : object.entrySet()) {
                String key = String.valueOf(entry.getKey());
                String fieldPath = path + "." + key;
                if ("$ref".equals(key)) {
                    validateRef(entry.getValue(), fieldPath);
                } else {
                    validateRefs(entry.getValue(), fieldPath);
                }
            }
            return;
        }
        if (value instanceof List<?> values) {
            for (int index = 0; index < values.size(); index++) {
                validateRefs(values.get(index), path + "[" + index + "]");
            }
        }
    }

    /** Accepts only local JSON-pointer references and rejects network or relative targets. */
    private static void validateRef(Object value, String path) {
        if (!(value instanceof String target)) {
            throw JaException.invalidArgument(
                    "output contract schema $ref at " + path + " must be a string");
        }
        if (target.contains("://") || !target.startsWith("#/")) {
            throw JaException.invalidArgument(
                    "output contract schema $ref at " + path
                            + " must be a local JSON pointer (#/...): " + target);
        }
    }
}
