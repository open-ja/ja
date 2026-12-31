/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.List;
import java.util.Map;

/**
 * Result of the strict structured-output validation pipeline.
 *
 * <p>Only a validated outcome carries a decoded value and canonical JSON; invalid outcomes carry
 * sanitized, bounded violations suitable for a correction request without exposing raw candidates.
 *
 * @author kongweiguang
 * @param <T> decoded result type
 */
public sealed interface ValidationOutcome<T>
        permits ValidationOutcome.Valid, ValidationOutcome.Invalid {
    /**
     * Successfully parsed, schema-validated, decoded, and canonicalized structured output.
     *
     * @param value decoded value
     * @param jsonObject validated parsed JSON object
     * @param canonicalJson deterministic compact JSON serialization
     * @param <T> decoded result type
     * @author kongweiguang
     */
    record Valid<T>(T value, Map<String, Object> jsonObject, String canonicalJson) implements ValidationOutcome<T> {
        /** Requires all validated artifacts so callers can rely on their presence. */
        public Valid {
            if (value == null) {
                throw JaException.invalidArgument("valid outcome value is required");
            }
            if (jsonObject == null) {
                throw JaException.invalidArgument("valid outcome jsonObject is required");
            }
            jsonObject = JsonMaps.copyObject(jsonObject);
            if (canonicalJson == null || canonicalJson.isBlank()) {
                throw JaException.invalidArgument("valid outcome canonicalJson is required");
            }
        }
    }

    /**
     * Failed validation carrying at least one sanitized violation.
     *
     * @param violations bounded validation failures
     * @param <T> decoded result type
     * @author kongweiguang
     */
    record Invalid<T>(List<OutputViolation> violations) implements ValidationOutcome<T> {
        /** Copies violations and rejects an empty result because invalid means at least one failure. */
        public Invalid {
            if (violations == null || violations.isEmpty()) {
                throw JaException.invalidArgument("invalid outcome violations must not be empty");
            }
            violations = List.copyOf(violations);
        }
    }
}
