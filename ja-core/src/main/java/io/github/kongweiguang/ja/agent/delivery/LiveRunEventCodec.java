/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.context.CompactionTrigger;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.context.EstimateSource;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Lossless JSON codec for {@link LiveRunEvent} envelopes transported over cross-node
 * {@link LiveEventChannel} brokers (for example Redis Pub/Sub).
 *
 * <p>Delegates event payload encoding to {@link AgentEventWireCodec#encodeLosslessEventPayload}
 * and domain record decoding to {@link StoreRecordCodec} and {@link MessageCodec}, preserving full
 * event fidelity for subscriber reconstruction without duplicating encoder switches.
 *
 * @author kongweiguang
 */
public final class LiveRunEventCodec {
    private static final int SCHEMA_VERSION = 1;

    private final JsonCodec jsonCodec;

    /** Creates a codec using the default {@link JacksonJsonCodec}. */
    public LiveRunEventCodec() {
        this(new JacksonJsonCodec());
    }

    /** Creates a codec backed by the supplied provider-neutral {@link JsonCodec}. */
    public LiveRunEventCodec(JsonCodec jsonCodec) {
        this.jsonCodec = Objects.requireNonNull(jsonCodec, "jsonCodec");
    }

    /** Encodes a {@link LiveRunEvent} envelope into a self-contained UTF-8 JSON string. */
    public String encode(LiveRunEvent liveEvent) {
        Objects.requireNonNull(liveEvent, "liveEvent");
        JsonObject.Builder root = JsonObject.builder()
                .put("v", SCHEMA_VERSION)
                .put("runKey", StoreRecordCodec.runKeyToJson(liveEvent.runKey()))
                .put("streamEpoch", liveEvent.streamEpoch())
                .put("liveSequence", liveEvent.liveSequence())
                .put("eventKind", AgentEvent.eventType(liveEvent.event()))
                .put("eventType", liveEvent.event().getClass().getSimpleName())
                .put("event", AgentEventWireCodec.encodeLosslessEventPayload(
                        liveEvent.event(), jsonCodec));
        if (liveEvent.journalCursor() == null) {
            root.putNull("journalCursor");
        } else {
            root.put("journalCursor", liveEvent.journalCursor());
        }
        return jsonCodec.toJson(root.build());
    }

    /** Decodes a JSON string previously produced by {@link #encode(LiveRunEvent)}. */
    public LiveRunEvent decode(String json) {
        Objects.requireNonNull(json, "json");
        JsonObject root = jsonCodec.parseObject(json);
        RunKey runKey = StoreRecordCodec.runKeyFromJson(requireValue(root, "runKey"));
        long streamEpoch = requireLong(root, "streamEpoch");
        long liveSequence = requireLong(root, "liveSequence");
        Long journalCursor = nullableLong(root, "journalCursor");
        String eventType = requireString(root, "eventType");
        JsonObject payload = requireObject(root, "event");
        return new LiveRunEvent(
                runKey, streamEpoch, liveSequence, journalCursor,
                decodeEvent(eventType, runKey, payload));
    }

    /** Decodes one typed {@link AgentEvent} variant from its simple type name and payload. */
    private AgentEvent decodeEvent(String eventType, RunKey runKey, JsonObject p) {
        return switch (eventType) {
            case "RunStarted" -> new AgentEvent.RunStarted(runKey, nullableString(p, "profileId"));
            case "TurnStarted" -> new AgentEvent.TurnStarted(
                    runKey, requireInt(p, "turnIndex"),
                    StoreRecordCodec.modelRefFromJson(requireValue(p, "model")));
            case "ModelCallStarted" -> new AgentEvent.ModelCallStarted(
                    runKey, requireInt(p, "turnIndex"), requireString(p, "attemptId"),
                    StoreRecordCodec.modelRefFromJson(requireValue(p, "model")),
                    requireString(p, "purpose"));
            case "ModelCallEnded" -> new AgentEvent.ModelCallEnded(
                    runKey, requireInt(p, "turnIndex"), requireString(p, "attemptId"),
                    StoreRecordCodec.modelRefFromJson(requireValue(p, "model")),
                    requireString(p, "purpose"),
                    isAbsent(p.get("usage")) ? null : MessageCodec.usageFromJson(requireObject(p, "usage")),
                    Duration.ofMillis(requireLong(p, "durationMs")),
                    nullableString(p, "stopReason"),
                    isAbsent(p.get("error")) ? null : decodeException(requireObject(p, "error")));
            case "MessageStart" -> new AgentEvent.MessageStart(
                    runKey, requireString(p, "attemptId"),
                    MessageCodec.fromJson(requireValue(p, "message")));
            case "MessageDelta" -> new AgentEvent.MessageDelta(
                    runKey, requireString(p, "attemptId"),
                    decodeAssistantDelta(requireObject(p, "delta")));
            case "MessageEnd" -> new AgentEvent.MessageEnd(
                    runKey, requireString(p, "attemptId"),
                    MessageCodec.fromJson(requireValue(p, "message")));
            case "DraftReset" -> new AgentEvent.DraftReset(
                    runKey, requireString(p, "oldAttemptId"),
                    requireString(p, "newAttemptId"), requireString(p, "reason"));
            case "ToolExecutionStart" -> new AgentEvent.ToolExecutionStart(
                    runKey, requireString(p, "toolCallId"), requireString(p, "toolName"),
                    requireString(p, "executionKey"), requireInt(p, "attempt"),
                    requireObject(p, "arguments"));
            case "ToolExecutionUpdate" -> new AgentEvent.ToolExecutionUpdate(
                    runKey, requireString(p, "toolCallId"), requireString(p, "toolName"),
                    StoreRecordCodec.toolResultFromJson(requireValue(p, "partial")));
            case "ToolExecutionEnd" -> new AgentEvent.ToolExecutionEnd(
                    runKey, requireString(p, "toolCallId"), requireString(p, "toolName"),
                    requireString(p, "executionKey"),
                    StoreRecordCodec.toolResultFromJson(requireValue(p, "result")));
            case "ToolOutcomeUnknown" -> new AgentEvent.ToolOutcomeUnknown(
                    runKey, requireString(p, "batchId"), requireInt(p, "callIndex"),
                    requireString(p, "toolCallId"), requireString(p, "toolName"),
                    requireString(p, "executionKey"), requireString(p, "reason"));
            case "ToolOutcomeResolved" -> new AgentEvent.ToolOutcomeResolved(
                    runKey, requireString(p, "batchId"), requireInt(p, "callIndex"),
                    requireString(p, "toolCallId"),
                    parseEnum(OutcomeDisposition.class, requireString(p, "disposition"), "disposition"),
                    requireString(p, "actor"), requireString(p, "reason"));
            case "ContextUsageUpdated" -> new AgentEvent.ContextUsageUpdated(
                    runKey, decodeContextUsage(requireObject(p, "usage")));
            case "ContextCompactionStarted" -> new AgentEvent.ContextCompactionStarted(
                    runKey, parseEnum(CompactionTrigger.class, requireString(p, "trigger"), "trigger"),
                    requireLong(p, "tokensBefore"));
            case "ContextCompactionEnded" -> new AgentEvent.ContextCompactionEnded(
                    runKey, parseEnum(CompactionTrigger.class, requireString(p, "trigger"), "trigger"),
                    decodeCompactionOutcome(requireObject(p, "outcome")));
            case "SuspensionOpened" -> new AgentEvent.SuspensionOpened(
                    runKey, StoreRecordCodec.suspensionBatchFromJson(requireValue(p, "batch")));
            case "SuspensionItemResolved" -> new AgentEvent.SuspensionItemResolved(
                    runKey, requireString(p, "batchId"),
                    StoreRecordCodec.suspensionItemFromJson(requireValue(p, "item")),
                    requireLong(p, "batchRevision"));
            case "RunSuspended" -> new AgentEvent.RunSuspended(
                    runKey, requireString(p, "batchId"), requireInt(p, "turnIndex"));
            case "RunPaused" -> new AgentEvent.RunPaused(
                    runKey, requireString(p, "actor"), requireString(p, "reason"),
                    Instant.parse(requireString(p, "pausedAt")));
            case "RunResumed" -> new AgentEvent.RunResumed(
                    runKey, requireString(p, "reason"), requireInt(p, "turnIndex"));
            case "RunOutcomeUnknown" -> new AgentEvent.RunOutcomeUnknown(
                    runKey, requireString(p, "batchId"),
                    decodeStringList(requireArray(p, "toolCallIds")));
            case "BudgetUpdated" -> new AgentEvent.BudgetUpdated(
                    runKey,
                    StoreRecordCodec.runAccountingFromJson(requireValue(p, "accounting")),
                    StoreRecordCodec.runBudgetFromJson(requireValue(p, "budget")));
            case "LoopGuardTriggered" -> new AgentEvent.LoopGuardTriggered(
                    runKey, requireInt(p, "turnIndex"),
                    requireString(p, "action"), requireString(p, "reason"));
            case "GuardrailTriggered" -> new AgentEvent.GuardrailTriggered(
                    runKey, requireString(p, "stage"), requireString(p, "guardrailName"),
                    requireString(p, "action"), requireString(p, "reason"),
                    Instant.parse(requireString(p, "occurredAt")));
            case "OutputCorrectionRequested" -> new AgentEvent.OutputCorrectionRequested(
                    runKey, requireInt(p, "turnIndex"), requireInt(p, "attempt"),
                    requireInt(p, "maxAttempts"), nullableString(p, "contractId"),
                    requireString(p, "reason"));
            case "SubRunEnded" -> new AgentEvent.SubRunEnded(
                    runKey, StoreRecordCodec.runKeyFromJson(requireValue(p, "childRunKey")),
                    parseEnum(RunState.class, requireString(p, "terminalState"), "terminalState"),
                    nullableString(p, "errorCode"));
            case "SubRunEventForwarded" -> new AgentEvent.SubRunEventForwarded(
                    runKey, StoreRecordCodec.runKeyFromJson(requireValue(p, "childRunKey")),
                    requireString(p, "childEventType"), requireObject(p, "summaryPayload"),
                    Instant.parse(requireString(p, "occurredAt")));
            case "TurnEnd" -> decodeTurnEnd(runKey, p);
            case "RunCompleted" -> new AgentEvent.RunCompleted(
                    runKey, decodeAgentResult(requireObject(p, "result")));
            case "RunFailed" -> new AgentEvent.RunFailed(
                    runKey, decodeException(requireObject(p, "error")),
                    parseEnum(RunState.class, requireString(p, "terminalState"), "terminalState"));
            default -> throw JaException.protocolError("Unknown LiveRunEvent eventType: " + eventType);
        };
    }

    private static AgentEvent.TurnEnd decodeTurnEnd(RunKey runKey, JsonObject p) {
        AssistantMessage assistant = decodeAssistant(p, "assistantMessage");
        JsonArray array = requireArray(p, "toolResults");
        List<ToolResultMessage> results = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            Message decoded = MessageCodec.fromJson(item);
            if (!(decoded instanceof ToolResultMessage toolResult)) {
                throw JaException.protocolError("TurnEnd.toolResults entries must be ToolResultMessage");
            }
            results.add(toolResult);
        }
        return new AgentEvent.TurnEnd(runKey, requireInt(p, "turnIndex"), assistant, results);
    }

    /** Decodes a streaming {@link AssistantMessageEvent} variant. */
    private static AssistantMessageEvent decodeAssistantDelta(JsonObject d) {
        String kind = requireString(d, "kind");
        return switch (kind) {
            case "start" -> new AssistantMessageEvent.Start(decodeAssistant(d, "partial"));
            case "text_start" -> new AssistantMessageEvent.TextStart(
                    requireInt(d, "contentIndex"), decodeAssistant(d, "partial"));
            case "text_delta" -> new AssistantMessageEvent.TextDelta(
                    requireInt(d, "contentIndex"), requireString(d, "delta"),
                    decodeAssistant(d, "partial"));
            case "text_end" -> new AssistantMessageEvent.TextEnd(
                    requireInt(d, "contentIndex"), requireString(d, "content"),
                    decodeAssistant(d, "partial"));
            case "thinking_start" -> new AssistantMessageEvent.ThinkingStart(
                    requireInt(d, "contentIndex"), decodeAssistant(d, "partial"));
            case "thinking_delta" -> new AssistantMessageEvent.ThinkingDelta(
                    requireInt(d, "contentIndex"), requireString(d, "delta"),
                    decodeAssistant(d, "partial"));
            case "thinking_end" -> new AssistantMessageEvent.ThinkingEnd(
                    requireInt(d, "contentIndex"), requireString(d, "content"),
                    decodeAssistant(d, "partial"));
            case "tool_call_start" -> new AssistantMessageEvent.ToolCallStart(
                    requireInt(d, "contentIndex"), requireString(d, "toolCallId"),
                    requireString(d, "toolName"), decodeAssistant(d, "partial"));
            case "tool_call_delta" -> new AssistantMessageEvent.ToolCallDelta(
                    requireInt(d, "contentIndex"), requireString(d, "delta"),
                    decodeAssistant(d, "partial"));
            case "tool_call_end" -> new AssistantMessageEvent.ToolCallEnd(
                    requireInt(d, "contentIndex"),
                    decodeToolCall(requireObject(d, "toolCall")),
                    decodeAssistant(d, "partial"));
            case "done" -> new AssistantMessageEvent.Done(
                    parseEnum(StopReason.class, requireString(d, "reason"), "reason"),
                    decodeAssistant(d, "message"));
            case "error" -> new AssistantMessageEvent.Error(
                    parseEnum(StopReason.class, requireString(d, "reason"), "reason"),
                    decodeAssistant(d, "message"),
                    decodeException(requireObject(d, "cause")));
            default -> throw JaException.protocolError("Unknown assistant delta kind: " + kind);
        };
    }

    private static ToolCall decodeToolCall(JsonObject object) {
        return new ToolCall(
                requireString(object, "id"), requireString(object, "name"),
                requireObject(object, "arguments"),
                nullableString(object, "argumentsError"),
                nullableString(object, "thoughtSignature"));
    }

    private static ContextUsage decodeContextUsage(JsonObject object) {
        return new ContextUsage(
                requireLong(object, "systemTokens"),
                requireLong(object, "toolSchemaTokens"),
                requireLong(object, "responseSchemaTokens"),
                requireLong(object, "conversationTokens"),
                requireLong(object, "toolObservationTokens"),
                requireLong(object, "attachmentTokens"),
                requireLong(object, "estimatedInputTokens"),
                requireLong(object, "effectiveInputTokens"),
                requireLong(object, "inputLimitTokens"),
                requireLong(object, "triggerTokens"),
                requireLong(object, "targetTokens"),
                requireLong(object, "contextWindowTokens"),
                requireLong(object, "outputReserveTokens"),
                parseEnum(EstimateSource.class, requireString(object, "source"), "source"),
                nullableString(object, "latestCompactionEntryId"),
                requireLong(object, "compactionCount"));
    }

    private static CompactionOutcome decodeCompactionOutcome(JsonObject object) {
        CompactionStatus status = parseEnum(
                CompactionStatus.class, requireString(object, "status"), "status");
        JsonValue payloadValue = object.get("payload");
        CompactionPayload payload = isAbsent(payloadValue)
                ? null : CompactionPayload.fromJson(payloadValue);
        Usage usage = MessageCodec.usageFromJson(requireObject(object, "summaryUsage"));
        return new CompactionOutcome(
                status, payload, usage,
                Duration.ofMillis(requireLong(object, "durationMs")),
                nullableString(object, "reason"));
    }

    private static AgentResult<Object> decodeAgentResult(JsonObject object) {
        AssistantMessage finalMessage = isAbsent(object.get("finalMessage"))
                ? null : decodeAssistant(object, "finalMessage");
        JaException failure = isAbsent(object.get("failure"))
                ? null : decodeException(requireObject(object, "failure"));
        return new AgentResult<>(
                StoreRecordCodec.runKeyFromJson(requireValue(object, "runKey")),
                parseEnum(RunState.class, requireString(object, "state"), "state"),
                finalMessage,
                decodeDynamicValue(object.get("value")),
                MessageCodec.usageFromJson(requireObject(object, "usage")),
                StoreRecordCodec.runAccountingFromJson(requireValue(object, "accounting")),
                requireInt(object, "turnCount"),
                Duration.ofMillis(requireLong(object, "activeDurationMs")),
                failure,
                nullableString(object, "terminationReason"));
    }

    private static Object decodeDynamicValue(JsonValue raw) {
        if (isAbsent(raw)) {
            return null;
        }
        JsonObject envelope = requireObjectValue(raw, "value");
        String kind = requireString(envelope, "kind");
        return switch (kind) {
            case "null" -> null;
            case "string" -> requireString(envelope, "data");
            case "boolean" -> {
                Boolean value = envelope.getBoolean("data");
                if (value == null) {
                    throw JaException.protocolError("Expected boolean value.data");
                }
                yield value;
            }
            case "decimal" -> new BigDecimal(requireString(envelope, "data"));
            case "long" -> requireLong(envelope, "data");
            case "double" -> {
                JsonValue data = envelope.get("data");
                if (!(data instanceof JsonNumber number)) {
                    throw JaException.protocolError("Expected numeric value.data");
                }
                yield number.value().doubleValue();
            }
            case "json" -> envelope.get("data");
            default -> throw JaException.protocolError("Unknown dynamic value kind: " + kind);
        };
    }

    private static JaException decodeException(JsonObject object) {
        JaErrorCode errorCode = parseEnum(
                JaErrorCode.class, requireString(object, "errorCode"), "errorCode");
        Boolean retryable = object.getBoolean("retryable");
        Long retryAfterMs = nullableLong(object, "retryAfterMs");
        return JaException.of(
                errorCode,
                retryable != null && retryable,
                nullableInt(object, "httpStatus"),
                retryAfterMs == null ? null : Duration.ofMillis(retryAfterMs),
                requireString(object, "message"),
                null);
    }

    private static AssistantMessage decodeAssistant(JsonObject object, String field) {
        Message message = MessageCodec.fromJson(requireValue(object, field));
        if (!(message instanceof AssistantMessage assistant)) {
            throw JaException.protocolError(field + " must be an AssistantMessage");
        }
        return assistant;
    }

    private static List<String> decodeStringList(JsonArray array) {
        List<String> items = new ArrayList<>(array.values().size());
        for (JsonValue value : array.values()) {
            if (!(value instanceof JsonString string)) {
                throw JaException.protocolError("Expected string element in array");
            }
            items.add(string.value());
        }
        return List.copyOf(items);
    }

    private static boolean isAbsent(JsonValue value) {
        return value == null || value instanceof JsonNull;
    }

    private static JsonValue requireValue(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (value == null) {
            throw JaException.protocolError("Missing required field: " + name);
        }
        return value;
    }

    private static JsonObject requireObject(JsonObject object, String name) {
        return requireObjectValue(requireValue(object, name), name);
    }

    private static JsonObject requireObjectValue(JsonValue value, String name) {
        if (!(value instanceof JsonObject obj)) {
            throw JaException.protocolError("Expected object field: " + name);
        }
        return obj;
    }

    private static JsonArray requireArray(JsonObject object, String name) {
        if (!(requireValue(object, name) instanceof JsonArray array)) {
            throw JaException.protocolError("Expected array field: " + name);
        }
        return array;
    }

    private static String requireString(JsonObject object, String name) {
        if (!(requireValue(object, name) instanceof JsonString string)) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return string.value();
    }

    private static String nullableString(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (isAbsent(value)) {
            return null;
        }
        if (!(value instanceof JsonString string)) {
            throw JaException.protocolError("Expected nullable string field: " + name);
        }
        return string.value();
    }

    private static long requireLong(JsonObject object, String name) {
        if (!(requireValue(object, name) instanceof JsonNumber number)) {
            throw JaException.protocolError("Expected integer field: " + name);
        }
        try {
            return number.value().longValueExact();
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Expected exact long field: " + name, error);
        }
    }

    private static Long nullableLong(JsonObject object, String name) {
        return isAbsent(object.get(name)) ? null : requireLong(object, name);
    }

    private static int requireInt(JsonObject object, String name) {
        try {
            return Math.toIntExact(requireLong(object, name));
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Expected int range field: " + name, error);
        }
    }

    private static Integer nullableInt(JsonObject object, String name) {
        return isAbsent(object.get(name)) ? null : requireInt(object, name);
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, String value, String field) {
        try {
            return Enum.valueOf(type, value);
        } catch (IllegalArgumentException error) {
            throw JaException.protocolError("Unknown " + field + " value: " + value, error);
        }
    }
}
