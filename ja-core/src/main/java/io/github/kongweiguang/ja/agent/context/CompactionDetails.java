/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.context;

import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.util.Map;

/**
 * Optional versioned telemetry and provenance metadata stored alongside a {@link CompactionPayload}.
 *
 * <p>All fields beyond basic counters are optional when decoding so future or partially populated
 * persisted rows remain readable without breaking session replay.
 *
 * @author kongweiguang
 * @param version schema version of this metadata object
 * @param trigger compaction trigger name (e.g. {@code MANUAL}, {@code THRESHOLD}, {@code OVERFLOW})
 * @param strategy summarization strategy identifier
 * @param previousCompactionId prior compaction entry id chained into this summary, if any
 * @param splitTurn whether this compaction split an oversized turn
 * @param removedMessages number of message entries replaced by the summary
 * @param retainedMessages number of message entries retained verbatim before the boundary
 * @param estimateSource provenance name for token accounting
 * @param durationMillis wall-clock duration of the compaction attempt in milliseconds
 * @param customInstructions optional custom instructions applied during summarization
 * @param summaryUsage optional token usage consumed by model-backed summarization
 */
public record CompactionDetails(
        int version,
        String trigger,
        String strategy,
        String previousCompactionId,
        boolean splitTurn,
        int removedMessages,
        int retainedMessages,
        String estimateSource,
        long durationMillis,
        String customInstructions,
        Usage summaryUsage) {
    /** Current serialized schema version for compaction details metadata. */
    public static final int CURRENT_VERSION = 2;

    /** Rejects impossible versions and negative counts or durations. */
    public CompactionDetails {
        if (version < 1) {
            throw new IllegalArgumentException("version must be at least 1");
        }
        if (removedMessages < 0) {
            throw new IllegalArgumentException("removedMessages cannot be negative");
        }
        if (retainedMessages < 0) {
            throw new IllegalArgumentException("retainedMessages cannot be negative");
        }
        if (durationMillis < 0L) {
            throw new IllegalArgumentException("durationMillis cannot be negative");
        }
    }

    /** Encodes populated metadata fields, omitting absent optional values for compact logs. */
    public Map<String, Object> toJson() {
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("version", version)
                .put("splitTurn", splitTurn)
                .put("removedMessages", removedMessages)
                .put("retainedMessages", retainedMessages)
                .put("durationMillis", durationMillis);
        putOptional(builder, "trigger", trigger);
        putOptional(builder, "strategy", strategy);
        putOptional(builder, "previousCompactionId", previousCompactionId);
        putOptional(builder, "estimateSource", estimateSource);
        putOptional(builder, "customInstructions", customInstructions);
        if (summaryUsage != null) {
            builder.put("summaryUsage", MessageCodec.usageToJson(summaryUsage));
        }
        return builder.build();
    }

    /** Decodes metadata tolerantly while rejecting malformed non-null field types. */
    @SuppressWarnings("unchecked")
    public static CompactionDetails fromJson(Object value) {
        if (!(value instanceof Map<?, ?> raw)) {
            throw JaException.protocolError("Compaction details must be a JSON object");
        }
        Map<String, Object> object = (Map<String, Object>) raw;
        try {
            int version = optionalInt(object, "version", CURRENT_VERSION);
            String trigger = optionalString(object, "trigger");
            String strategy = optionalString(object, "strategy");
            String previousCompactionId = optionalString(object, "previousCompactionId");
            boolean splitTurn = optionalBoolean(object, "splitTurn", false);
            int removedMessages = optionalInt(object, "removedMessages", 0);
            int retainedMessages = optionalInt(object, "retainedMessages", 0);
            String estimateSource = optionalString(object, "estimateSource");
            long durationMillis = optionalLong(object, "durationMillis", 0L);
            String customInstructions = optionalString(object, "customInstructions");
            Usage summaryUsage = optionalUsage(object, "summaryUsage");
            return new CompactionDetails(
                    version,
                    trigger,
                    strategy,
                    previousCompactionId,
                    splitTurn,
                    removedMessages,
                    retainedMessages,
                    estimateSource,
                    durationMillis,
                    customInstructions,
                    summaryUsage);
        } catch (JaException error) {
            throw error;
        } catch (IllegalArgumentException | ArithmeticException error) {
            throw JaException.protocolError(
                    "Invalid compaction details: " + error.getMessage(), error);
        }
    }

    /** Writes an optional string field only when non-null. */
    private static void putOptional(JsonMaps.Builder builder, String name, String value) {
        if (value != null) {
            builder.put(name, value);
        }
    }

    /** Reads an optional string, treating missing and JSON null values as null. */
    private static String optionalString(Map<String, Object> object, String name) {
        Object value = object.get(name);
        if (value == null) {
            return null;
        }
        if (value instanceof String string) {
            return string;
        }
        throw new IllegalArgumentException(name + " must be a string");
    }

    /** Reads an optional boolean field with a fallback for absent or null values. */
    private static boolean optionalBoolean(
            Map<String, Object> object, String name, boolean fallback) {
        Object value = object.get(name);
        if (value == null) {
            return fallback;
        }
        if (value instanceof Boolean bool) {
            return bool;
        }
        throw new IllegalArgumentException(name + " must be a boolean");
    }

    /** Reads an optional exact int field with a fallback for absent or null values. */
    private static int optionalInt(Map<String, Object> object, String name, int fallback) {
        Object value = object.get(name);
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return JsonMaps.toBigDecimal(number).intValueExact();
        }
        throw new IllegalArgumentException(name + " must be an integer");
    }

    /** Reads an optional exact long field with a fallback for absent or null values. */
    private static long optionalLong(Map<String, Object> object, String name, long fallback) {
        Object value = object.get(name);
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return JsonMaps.toBigDecimal(number).longValueExact();
        }
        throw new IllegalArgumentException(name + " must be an integer");
    }

    /** Reads an optional nested usage object when present. */
    @SuppressWarnings("unchecked")
    private static Usage optionalUsage(Map<String, Object> object, String name) {
        Object value = object.get(name);
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> usageObject) {
            return MessageCodec.usageFromJson((Map<String, Object>) usageObject);
        }
        throw new IllegalArgumentException(name + " must be an object");
    }
}
