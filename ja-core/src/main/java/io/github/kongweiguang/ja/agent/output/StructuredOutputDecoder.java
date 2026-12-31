/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import java.util.Map;

/**
 * Dependency-inversion port for strict JSON parsing, strict Java decoding, and canonical serialization.
 *
 * <p>Keeping this port in the application layer lets the validator enforce the fixed five-step
 * pipeline while infrastructure owns the Jackson configuration and exception translation.
 *
 * @author kongweiguang
 */
public interface StructuredOutputDecoder {
    /**
     * Parses raw candidate JSON strictly and requires an object root without duplicate keys or trailing tokens.
     *
     * @param rawJson raw candidate JSON text
     * @return immutable JSON object map
     * @throws StructuredOutputParseException when parsing, duplicate detection, root typing, or token checks fail
     */
    Map<String, Object> parseStrictObject(String rawJson);

    /**
     * Decodes a validated JSON object into the requested concrete reference type.
     *
     * @param jsonObject parsed candidate object
     * @param resultType concrete target type
     * @param <T> target type
     * @return decoded value, or an immutable copy of the map when {@code resultType == Map.class}
     * @throws StructuredOutputParseException when strict binding or coercion rules reject the value
     */
    <T> T decode(Map<String, Object> jsonObject, Class<T> resultType);

    /**
     * Serializes a JSON object into compact deterministic canonical JSON.
     *
     * @param jsonObject validated candidate object
     * @return canonical JSON text
     */
    String toCanonicalJson(Map<String, Object> jsonObject);
}
