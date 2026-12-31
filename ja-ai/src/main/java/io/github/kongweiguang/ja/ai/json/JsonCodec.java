/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.json;

import java.util.Map;

/**
 * Minimal pure-JDK JSON codec SPI keeping Jackson-specific types outside domain contracts.
 *
 * @author kongweiguang
 */
public interface JsonCodec {
    /** Serializes a JSON-compatible value ({@code Map}, {@code List}, scalar, {@code null}, or DTO). */
    String toJson(Object value);

    /** Parses any JSON value into pure JDK types ({@code Map}, {@code List}, {@code String}, {@code Long}/{@code BigDecimal}, {@code Boolean}, {@code null}). */
    Object parse(String json);

    /** Parses a JSON object root and rejects non-object roots with {@code JaException}. */
    Map<String, Object> parseObject(String json);

    /**
     * Parses a tool-argument JSON object with strict duplicate-key, trailing-token, and parser
     * size/depth rejection at the first raw JSON boundary.
     */
    Map<String, Object> parseStrictObject(String json);

    /** Deserializes a DTO or concrete Java type from JSON text. */
    <T> T fromJson(String json, Class<T> type);
}
