/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Deterministic JSON writer facade delegating to {@link JsonMaps} for structured-output
 * strategies, diagnostics, and legacy cross-package callers.
 *
 * @author kongweiguang
 */
public final class StructuredOutputJson {
    /** Prevents instantiation of this stateless utility. */
    private StructuredOutputJson() {
    }

    /**
     * Serializes a JSON-compatible value into compact canonical JSON with recursively sorted keys.
     *
     * @param value JSON value to serialize
     * @return deterministic compact JSON text
     */
    public static String canonical(Object value) {
        Objects.requireNonNull(value, "value");
        return JsonMaps.canonical(value);
    }

    /**
     * Quotes one Java string as a JSON string literal with standard escapes for control characters.
     *
     * @param value string value to quote
     * @return quoted JSON string literal
     */
    public static String quote(String value) {
        return JsonMaps.quote(value);
    }

    /**
     * Formats one decimal with bounded allocation so hostile exponents cannot exhaust memory.
     *
     * @param value decimal to format
     * @return deterministic bounded decimal text
     */
    public static String formatNumber(BigDecimal value) {
        Objects.requireNonNull(value, "value");
        return JsonMaps.canonical(value);
    }
}
