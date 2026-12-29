/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.context.CompactionTrigger;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.context.EstimateSource;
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
 * <p>Reuses {@link JsonCodec}, {@link StoreRecordCodec}, and {@link MessageCodec} so wire payloads
 * stay aligned with durable store records while remaining completely independent of any specific
 * broker or web framework. Unlike SSE wire formatting, this codec preserves full event fidelity
 * required for subscriber reconstruction.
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
                .put("event", encodeEvent(liveEvent.event()));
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
        AgentEvent event = decodeEvent(eventType, runKey, payload);
        return new LiveRunEvent(runKey, streamEpoch, liveSequence, journalCursor, event);
    }

    /** Encodes any permitted {@link AgentEvent} variant without omitting replay fields. */
    private JsonObject encodeEvent(AgentEvent event) {
        return switch (event) {
            case AgentEvent.RunStarted e -> JsonObject.builder()
                    .put("profileId", nullable(e.profileId()))
                    .build();
            case AgentEvent.TurnStarted e -> JsonObject.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("model", StoreRecordCodec.modelRefToJson(e.model()))
                    .build();
            case AgentEvent.ModelCallStarted e -> JsonObject.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("attemptId", e.attemptId())
                    .put("model", StoreRecordCodec.modelRefToJson(e.model()))
                    .put("purpose", e.purpose())
                    .build();
            case AgentEvent.ModelCallEnded e -> {
                JsonObject.Builder b = JsonObject.builder()
                        .put("turnIndex", e.turnIndex())
                        .put("attemptId", e.attemptId())
                        .put("model", StoreRecordCodec.modelRefToJson(e.model()))
                        .put("purpose", e.purpose())
                        .put("usage", e.usage() == null
                                ? JsonNull.INSTANCE : MessageCodec.usageToJson(e.usage()))
                        .put("durationMs", e.duration().toMillis())
                        .put("stopReason", nullable(e.stopReason()))
                        .put("error", e.error() == null
                                ? JsonNull.INSTANCE : encodeException(e.error()));
                yield b.build();
            }
            case AgentEvent.MessageStart e -> JsonObject.builder()
                    .put("attemptId", e.attemptId())
                    .put("message", MessageCodec.toJson(e.message()))
                    .build();
            case AgentEvent.MessageDelta e -> JsonObject.builder()
                    .put("attemptId", e.attemptId())
                    .put("delta", encodeAssistantDelta(e.delta()))
                    .build();
            case AgentEvent.MessageEnd e -> JsonObject.builder()
                    .put("attemptId", e.attemptId())
                    .put("message", MessageCodec.toJson(e.message()))
                    .build();
            case AgentEvent.DraftReset e -> JsonObject.builder()
                    .put("oldAttemptId", e.oldAttemptId())
                    .put("newAttemptId", e.newAttemptId())
                    .put("reason", e.reason())
                    .build();
            case AgentEvent.ToolExecutionStart e -> JsonObject.builder()
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("executionKey", e.executionKey())
                    .put("attempt", e.attempt())
                    .put("arguments", e.arguments())
                    .build();
            case AgentEvent.ToolExecutionUpdate e -> JsonObject.builder()
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("partial", StoreRecordCodec.toolResultToJson(e.partial()))
                    .build();
            case AgentEvent.ToolExecutionEnd e -> JsonObject.builder()
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("executionKey", e.executionKey())
                    .put("result", StoreRecordCodec.toolResultToJson(e.result()))
                    .build();
            case AgentEvent.ToolOutcomeUnknown e -> JsonObject.builder()
                    .put("batchId", e.batchId())
                    .put("callIndex", e.callIndex())
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("executionKey", e.executionKey())
                    .put("reason", e.reason())
                    .build();
            case AgentEvent.ToolOutcomeResolved e -> JsonObject.builder()
                    .put("batchId", e.batchId())
                    .put("callIndex", e.callIndex())
                    .put("toolCallId", e.toolCallId())
                    .put("disposition", e.disposition().name())
                    .put("actor", e.actor())
                    .put("reason", e.reason())
                    .build();
            case AgentEvent.ContextUsageUpdated e -> JsonObject.builder()
                    .put("usage", encodeContextUsage(e.usage()))
                    .build();
            case AgentEvent.ContextCompactionStarted e -> JsonObject.builder()
                    .put("trigger", e.trigger().name())
                    .put("tokensBefore", e.tokensBefore())
                    .build();
            case AgentEvent.ContextCompactionEnded e -> JsonObject.builder()
                    .put("trigger", e.trigger().name())
                    .put("outcome", encodeCompactionOutcome(e.outcome()))
                    .build();
            case AgentEvent.SuspensionOpened e -> JsonObject.builder()
                    .put("batch", StoreRecordCodec.suspensionBatchToJson(e.batch()))
                    .build();
            case AgentEvent.SuspensionItemResolved e -> JsonObject.builder()
                    .put("batchId", e.batchId())
                    .put("item", StoreRecordCodec.suspensionItemToJson(e.item()))
                    .put("batchRevision", e.batchRevision())
                    .build();
            case AgentEvent.RunSuspended e -> JsonObject.builder()
                    .put("batchId", e.batchId())
                    .put("turnIndex", e.turnIndex())
                    .build();
            case AgentEvent.RunPaused e -> JsonObject.builder()
                    .put("actor", e.actor())
                    .put("reason", e.reason())
                    .put("pausedAt", e.pausedAt().toString())
                    .build();
            case AgentEvent.RunResumed e -> JsonObject.builder()
                    .put("reason", e.reason())
                    .put("turnIndex", e.turnIndex())
                    .build();
            case AgentEvent.RunOutcomeUnknown e -> JsonObject.builder()
                    .put("batchId", e.batchId())
                    .put("toolCallIds", encodeStringList(e.toolCallIds()))
                    .build();
            case AgentEvent.BudgetUpdated e -> JsonObject.builder()
                    .put("accounting", StoreRecordCodec.runAccountingToJson(e.accounting()))
                    .put("budget", StoreRecordCodec.runBudgetToJson(e.budget()))
                    .build();
            case AgentEvent.LoopGuardTriggered e -> JsonObject.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("action", e.action())
                    .put("reason", e.reason())
                    .build();
            case AgentEvent.GuardrailTriggered e -> JsonObject.builder()
                    .put("stage", e.stage())
                    .put("guardrailName", e.guardrailName())
                    .put("action", e.action())
                    .put("reason", e.reason())
                    .put("occurredAt", e.occurredAt().toString())
                    .build();
            case AgentEvent.OutputCorrectionRequested e -> JsonObject.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("attempt", e.attempt())
                    .put("maxAttempts", e.maxAttempts())
                    .put("contractId", nullable(e.contractId()))
                    .put("reason", e.reason())
                    .build();
            case AgentEvent.SubRunEnded e -> JsonObject.builder()
                    .put("childRunKey", StoreRecordCodec.runKeyToJson(e.childRunKey()))
                    .put("terminalState", e.terminalState().name())
                    .put("errorCode", nullable(e.errorCode()))
                    .build();
            case AgentEvent.SubRunEventForwarded e -> JsonObject.builder()
                    .put("childRunKey", StoreRecordCodec.runKeyToJson(e.childRunKey()))
                    .put("childEventType", e.childEventType())
                    .put("summaryPayload", e.summaryPayload())
                    .put("occurredAt", e.occurredAt().toString())
                    .build();
            case AgentEvent.TurnEnd e -> {
                List<JsonValue> results = new ArrayList<>(e.toolResults().size());
                for (ToolResultMessage item : e.toolResults()) {
                    results.add(MessageCodec.toJson(item));
                }
                yield JsonObject.builder()
                        .put("turnIndex", e.turnIndex())
                        .put("assistantMessage", MessageCodec.toJson(e.assistantMessage()))
                        .put("toolResults", JsonArray.of(results))
                        .build();
            }
            case AgentEvent.RunCompleted e -> JsonObject.builder()
                    .put("result", encodeAgentResult(e.result()))
                    .build();
            case AgentEvent.RunFailed e -> JsonObject.builder()
                    .put("terminalState", e.terminalState().name())
                    .put("error", encodeException(e.error()))
                    .build();
            default -> throw JaException.protocolError(
                    "Unsupported AgentEvent type: " + event.getClass().getName());
        };
    }

    /** Decodes one typed {@link AgentEvent} variant from its simple type name and payload. */
    private AgentEvent decodeEvent(String eventType, RunKey runKey, JsonObject p) {
        return switch (eventType) {
            case "RunStarted" -> new AgentEvent.RunStarted(runKey, nullableString(p, "profileId"));
            case "TurnStarted" -> new AgentEvent.TurnStarted(
                    runKey,
                    requireInt(p, "turnIndex"),
                    StoreRecordCodec.modelRefFromJson(requireValue(p, "model")));
            case "ModelCallStarted" -> new AgentEvent.ModelCallStarted(
                    runKey,
                    requireInt(p, "turnIndex"),
                    requireString(p, "attemptId"),
                    StoreRecordCodec.modelRefFromJson(requireValue(p, "model")),
                    requireString(p, "purpose"));
            case "ModelCallEnded" -> new AgentEvent.ModelCallEnded(
                    runKey,
                    requireInt(p, "turnIndex"),
                    requireString(p, "attemptId"),
                    StoreRecordCodec.modelRefFromJson(requireValue(p, "model")),
                    requireString(p, "purpose"),
                    isAbsent(p.get("usage"))
                            ? null : MessageCodec.usageFromJson(requireObject(p, "usage")),
                    Duration.ofMillis(requireLong(p, "durationMs")),
                    nullableString(p, "stopReason"),
                    isAbsent(p.get("error"))
                            ? null : decodeException(requireObject(p, "error")));
            case "MessageStart" -> new AgentEvent.MessageStart(
                    runKey,
                    requireString(p, "attemptId"),
                    MessageCodec.fromJson(requireValue(p, "message")));
            case "MessageDelta" -> new AgentEvent.MessageDelta(
                    runKey,
                    requireString(p, "attemptId"),
                    decodeAssistantDelta(requireObject(p, "delta")));
            case "MessageEnd" -> new AgentEvent.MessageEnd(
                    runKey,
                    requireString(p, "attemptId"),
                    MessageCodec.fromJson(requireValue(p, "message")));
            case "DraftReset" -> new AgentEvent.DraftReset(
                    runKey,
                    requireString(p, "oldAttemptId"),
                    requireString(p, "newAttemptId"),
                    requireString(p, "reason"));
            case "ToolExecutionStart" -> new AgentEvent.ToolExecutionStart(
                    runKey,
                    requireString(p, "toolCallId"),
                    requireString(p, "toolName"),
                    requireString(p, "executionKey"),
                    requireInt(p, "attempt"),
                    requireObject(p, "arguments"));
            case "ToolExecutionUpdate" -> new AgentEvent.ToolExecutionUpdate(
                    runKey,
                    requireString(p, "toolCallId"),
                    requireString(p, "toolName"),
                    StoreRecordCodec.toolResultFromJson(requireValue(p, "partial")));
            case "ToolExecutionEnd" -> new AgentEvent.ToolExecutionEnd(
                    runKey,
                    requireString(p, "toolCallId"),
                    requireString(p, "toolName"),
                    requireString(p, "executionKey"),
                    StoreRecordCodec.toolResultFromJson(requireValue(p, "result")));
            case "ToolOutcomeUnknown" -> new AgentEvent.ToolOutcomeUnknown(
                    runKey,
                    requireString(p, "batchId"),
                    requireInt(p, "callIndex"),
                    requireString(p, "toolCallId"),
                    requireString(p, "toolName"),
                    requireString(p, "executionKey"),
                    requireString(p, "reason"));
            case "ToolOutcomeResolved" -> new AgentEvent.ToolOutcomeResolved(
                    runKey,
                    requireString(p, "batchId"),
                    requireInt(p, "callIndex"),
                    requireString(p, "toolCallId"),
                    parseEnum(OutcomeDisposition.class, requireString(p, "disposition"), "disposition"),
                    requireString(p, "actor"),
                    requireString(p, "reason"));
            case "ContextUsageUpdated" -> new AgentEvent.ContextUsageUpdated(
                    runKey, decodeContextUsage(requireObject(p, "usage")));
            case "ContextCompactionStarted" -> new AgentEvent.ContextCompactionStarted(
                    runKey,
                    parseEnum(CompactionTrigger.class, requireString(p, "trigger"), "trigger"),
                    requireLong(p, "tokensBefore"));
            case "ContextCompactionEnded" -> new AgentEvent.ContextCompactionEnded(
                    runKey,
                    parseEnum(CompactionTrigger.class, requireString(p, "trigger"), "trigger"),
                    decodeCompactionOutcome(requireObject(p, "outcome")));
            case "SuspensionOpened" -> new AgentEvent.SuspensionOpened(
                    runKey, StoreRecordCodec.suspensionBatchFromJson(requireValue(p, "batch")));
            case "SuspensionItemResolved" -> new AgentEvent.SuspensionItemResolved(
                    runKey,
                    requireString(p, "batchId"),
                    StoreRecordCodec.suspensionItemFromJson(requireValue(p, "item")),
                    requireLong(p, "batchRevision"));
            case "RunSuspended" -> new AgentEvent.RunSuspended(
                    runKey, requireString(p, "batchId"), requireInt(p, "turnIndex"));
            case "RunPaused" -> new AgentEvent.RunPaused(
                    runKey,
                    requireString(p, "actor"),
                    requireString(p, "reason"),
                    Instant.parse(requireString(p, "pausedAt")));
            case "RunResumed" -> new AgentEvent.RunResumed(
                    runKey, requireString(p, "reason"), requireInt(p, "turnIndex"));
            case "RunOutcomeUnknown" -> new AgentEvent.RunOutcomeUnknown(
                    runKey, requireString(p, "batchId"), decodeStringList(requireArray(p, "toolCallIds")));
            case "BudgetUpdated" -> new AgentEvent.BudgetUpdated(
                    runKey,
                    StoreRecordCodec.runAccountingFromJson(requireValue(p, "accounting")),
                    StoreRecordCodec.runBudgetFromJson(requireValue(p, "budget")));
            case "LoopGuardTriggered" -> new AgentEvent.LoopGuardTriggered(
                    runKey,
                    requireInt(p, "turnIndex"),
                    requireString(p, "action"),
                    requireString(p, "reason"));
            case "GuardrailTriggered" -> new AgentEvent.GuardrailTriggered(
                    runKey,
                    requireString(p, "stage"),
                    requireString(p, "guardrailName"),
                    requireString(p, "action"),
                    requireString(p, "reason"),
                    Instant.parse(requireString(p, "occurredAt")));
            case "OutputCorrectionRequested" -> new AgentEvent.OutputCorrectionRequested(
                    runKey,
                    requireInt(p, "turnIndex"),
                    requireInt(p, "attempt"),
                    requireInt(p, "maxAttempts"),
                    nullableString(p, "contractId"),
                    requireString(p, "reason"));
            case "SubRunEnded" -> new AgentEvent.SubRunEnded(
                    runKey,
                    StoreRecordCodec.runKeyFromJson(requireValue(p, "childRunKey")),
                    parseEnum(RunState.class, requireString(p, "terminalState"), "terminalState"),
                    nullableString(p, "errorCode"));
            case "SubRunEventForwarded" -> new AgentEvent.SubRunEventForwarded(
                    runKey,
                    StoreRecordCodec.runKeyFromJson(requireValue(p, "childRunKey")),
                    requireString(p, "childEventType"),
                    requireObject(p, "summaryPayload"),
                    Instant.parse(requireString(p, "occurredAt")));
            case "TurnEnd" -> {
                Message assistantRaw = MessageCodec.fromJson(requireValue(p, "assistantMessage"));
                if (!(assistantRaw instanceof AssistantMessage assistant)) {
                    throw JaException.protocolError("TurnEnd.assistantMessage must be an AssistantMessage");
                }
                JsonArray array = requireArray(p, "toolResults");
                List<ToolResultMessage> results = new ArrayList<>(array.values().size());
                for (JsonValue item : array.values()) {
                    Message decoded = MessageCodec.fromJson(item);
                    if (!(decoded instanceof ToolResultMessage toolResult)) {
                        throw JaException.protocolError(
                                "TurnEnd.toolResults entries must be ToolResultMessage");
                    }
                    results.add(toolResult);
                }
                yield new AgentEvent.TurnEnd(runKey, requireInt(p, "turnIndex"), assistant, results);
            }
            case "RunCompleted" -> new AgentEvent.RunCompleted(
                    runKey, decodeAgentResult(requireObject(p, "result")));
            case "RunFailed" -> new AgentEvent.RunFailed(
                    runKey,
                    decodeException(requireObject(p, "error")),
                    parseEnum(RunState.class, requireString(p, "terminalState"), "terminalState"));
            default -> throw JaException.protocolError("Unknown LiveRunEvent eventType: " + eventType);
        };
    }

    /** Encodes a streaming {@link AssistantMessageEvent} preserving partial snapshots. */
    private static JsonObject encodeAssistantDelta(AssistantMessageEvent delta) {
        return switch (delta) {
            case AssistantMessageEvent.Start e -> JsonObject.builder()
                    .put("kind", "start")
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.TextStart e -> JsonObject.builder()
                    .put("kind", "text_start")
                    .put("contentIndex", e.contentIndex())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.TextDelta e -> JsonObject.builder()
                    .put("kind", "text_delta")
                    .put("contentIndex", e.contentIndex())
                    .put("delta", e.delta())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.TextEnd e -> JsonObject.builder()
                    .put("kind", "text_end")
                    .put("contentIndex", e.contentIndex())
                    .put("content", e.content())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.ThinkingStart e -> JsonObject.builder()
                    .put("kind", "thinking_start")
                    .put("contentIndex", e.contentIndex())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.ThinkingDelta e -> JsonObject.builder()
                    .put("kind", "thinking_delta")
                    .put("contentIndex", e.contentIndex())
                    .put("delta", e.delta())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.ThinkingEnd e -> JsonObject.builder()
                    .put("kind", "thinking_end")
                    .put("contentIndex", e.contentIndex())
                    .put("content", e.content())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.ToolCallStart e -> JsonObject.builder()
                    .put("kind", "tool_call_start")
                    .put("contentIndex", e.contentIndex())
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.ToolCallDelta e -> JsonObject.builder()
                    .put("kind", "tool_call_delta")
                    .put("contentIndex", e.contentIndex())
                    .put("delta", e.delta())
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.ToolCallEnd e -> JsonObject.builder()
                    .put("kind", "tool_call_end")
                    .put("contentIndex", e.contentIndex())
                    .put("toolCall", encodeToolCall(e.toolCall()))
                    .put("partial", MessageCodec.toJson(e.partial()))
                    .build();
            case AssistantMessageEvent.Done e -> JsonObject.builder()
                    .put("kind", "done")
                    .put("reason", e.reason().name())
                    .put("message", MessageCodec.toJson(e.message()))
                    .build();
            case AssistantMessageEvent.Error e -> JsonObject.builder()
                    .put("kind", "error")
                    .put("reason", e.reason().name())
                    .put("message", MessageCodec.toJson(e.errorMessage()))
                    .put("cause", encodeException(e.cause()))
                    .build();
            default -> throw JaException.protocolError(
                    "Unsupported AssistantMessageEvent type: " + delta.getClass().getName());
        };
    }

    /** Decodes a streaming {@link AssistantMessageEvent} variant. */
    private static AssistantMessageEvent decodeAssistantDelta(JsonObject d) {
        String kind = requireString(d, "kind");
        return switch (kind) {
            case "start" -> new AssistantMessageEvent.Start(decodeAssistant(d, "partial"));
            case "text_start" -> new AssistantMessageEvent.TextStart(
                    requireInt(d, "contentIndex"), decodeAssistant(d, "partial"));
            case "text_delta" -> new AssistantMessageEvent.TextDelta(
                    requireInt(d, "contentIndex"),
                    requireString(d, "delta"),
                    decodeAssistant(d, "partial"));
            case "text_end" -> new AssistantMessageEvent.TextEnd(
                    requireInt(d, "contentIndex"),
                    requireString(d, "content"),
                    decodeAssistant(d, "partial"));
            case "thinking_start" -> new AssistantMessageEvent.ThinkingStart(
                    requireInt(d, "contentIndex"), decodeAssistant(d, "partial"));
            case "thinking_delta" -> new AssistantMessageEvent.ThinkingDelta(
                    requireInt(d, "contentIndex"),
                    requireString(d, "delta"),
                    decodeAssistant(d, "partial"));
            case "thinking_end" -> new AssistantMessageEvent.ThinkingEnd(
                    requireInt(d, "contentIndex"),
                    requireString(d, "content"),
                    decodeAssistant(d, "partial"));
            case "tool_call_start" -> new AssistantMessageEvent.ToolCallStart(
                    requireInt(d, "contentIndex"),
                    requireString(d, "toolCallId"),
                    requireString(d, "toolName"),
                    decodeAssistant(d, "partial"));
            case "tool_call_delta" -> new AssistantMessageEvent.ToolCallDelta(
                    requireInt(d, "contentIndex"),
                    requireString(d, "delta"),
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

    /** Encodes a {@link ToolCall} with all replay metadata intact. */
    private static JsonObject encodeToolCall(ToolCall call) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("id", call.id())
                .put("name", call.name())
                .put("arguments", call.arguments())
                .put("argumentsError", nullable(call.argumentsError()))
                .put("thoughtSignature", nullable(call.thoughtSignature()));
        return builder.build();
    }

    /** Decodes a {@link ToolCall} from its encoded JSON object. */
    private static ToolCall decodeToolCall(JsonObject object) {
        return new ToolCall(
                requireString(object, "id"),
                requireString(object, "name"),
                requireObject(object, "arguments"),
                nullableString(object, "argumentsError"),
                nullableString(object, "thoughtSignature"));
    }

    /** Encodes a {@link ContextUsage} snapshot. */
    private static JsonObject encodeContextUsage(ContextUsage usage) {
        return JsonObject.builder()
                .put("systemTokens", usage.systemTokens())
                .put("toolSchemaTokens", usage.toolSchemaTokens())
                .put("responseSchemaTokens", usage.responseSchemaTokens())
                .put("conversationTokens", usage.conversationTokens())
                .put("toolObservationTokens", usage.toolObservationTokens())
                .put("attachmentTokens", usage.attachmentTokens())
                .put("estimatedInputTokens", usage.estimatedInputTokens())
                .put("effectiveInputTokens", usage.effectiveInputTokens())
                .put("inputLimitTokens", usage.inputLimitTokens())
                .put("triggerTokens", usage.triggerTokens())
                .put("targetTokens", usage.targetTokens())
                .put("contextWindowTokens", usage.contextWindowTokens())
                .put("outputReserveTokens", usage.outputReserveTokens())
                .put("source", usage.source().name())
                .put("latestCompactionEntryId", nullable(usage.latestCompactionEntryId()))
                .put("compactionCount", usage.compactionCount())
                .build();
    }

    /** Decodes a {@link ContextUsage} snapshot. */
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

    /** Encodes a {@link CompactionOutcome}. */
    private static JsonObject encodeCompactionOutcome(CompactionOutcome outcome) {
        return JsonObject.builder()
                .put("status", outcome.status().name())
                .put("payload", outcome.payload() == null
                        ? JsonNull.INSTANCE : outcome.payload().toJson())
                .put("summaryUsage", MessageCodec.usageToJson(outcome.summaryUsage()))
                .put("durationMs", outcome.duration().toMillis())
                .put("reason", nullable(outcome.reason()))
                .build();
    }

    /** Decodes a {@link CompactionOutcome}. */
    private static CompactionOutcome decodeCompactionOutcome(JsonObject object) {
        CompactionStatus status = parseEnum(
                CompactionStatus.class, requireString(object, "status"), "status");
        JsonValue payloadValue = object.get("payload");
        CompactionPayload payload = isAbsent(payloadValue)
                ? null : CompactionPayload.fromJson(payloadValue);
        Usage usage = MessageCodec.usageFromJson(requireObject(object, "summaryUsage"));
        Duration duration = Duration.ofMillis(requireLong(object, "durationMs"));
        String reason = nullableString(object, "reason");
        return new CompactionOutcome(status, payload, usage, duration, reason);
    }

    /** Encodes an {@link AgentResult} preserving typed scalar and JSON values. */
    private JsonObject encodeAgentResult(AgentResult<?> result) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("runKey", StoreRecordCodec.runKeyToJson(result.runKey()))
                .put("state", result.state().name())
                .put("finalMessage", result.finalMessage() == null
                        ? JsonNull.INSTANCE : MessageCodec.toJson(result.finalMessage()))
                .put("value", encodeDynamicValue(result.value()))
                .put("usage", MessageCodec.usageToJson(result.usage()))
                .put("accounting", StoreRecordCodec.runAccountingToJson(result.accounting()))
                .put("turnCount", result.turnCount())
                .put("activeDurationMs", result.activeDuration().toMillis())
                .put("failure", result.failure() == null
                        ? JsonNull.INSTANCE : encodeException(result.failure()))
                .put("terminationReason", nullable(result.terminationReason()));
        return builder.build();
    }

    /** Decodes an {@link AgentResult}. */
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

    /** Encodes an arbitrary terminal value into a tagged JSON representation for round-tripping. */
    private JsonObject encodeDynamicValue(Object value) {
        if (value == null) {
            return JsonObject.builder().put("kind", "null").build();
        }
        if (value instanceof JsonValue jsonValue) {
            return JsonObject.builder().put("kind", "json").put("data", jsonValue).build();
        }
        if (value instanceof String text) {
            return JsonObject.builder().put("kind", "string").put("data", text).build();
        }
        if (value instanceof Boolean bool) {
            return JsonObject.builder().put("kind", "boolean").put("data", bool).build();
        }
        if (value instanceof BigDecimal decimal) {
            return JsonObject.builder()
                    .put("kind", "decimal")
                    .put("data", decimal.toPlainString())
                    .build();
        }
        if (value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte) {
            return JsonObject.builder()
                    .put("kind", "long")
                    .put("data", ((Number) value).longValue())
                    .build();
        }
        if (value instanceof Double || value instanceof Float) {
            double numeric = ((Number) value).doubleValue();
            if (!Double.isFinite(numeric)) {
                return JsonObject.builder().put("kind", "null").build();
            }
            return JsonObject.builder().put("kind", "double").put("data", numeric).build();
        }
        try {
            JsonValue parsed = jsonCodec.parse(jsonCodec.serialize(value));
            return JsonObject.builder().put("kind", "json").put("data", parsed).build();
        } catch (RuntimeException ignored) {
            return JsonObject.builder().put("kind", "string").put("data", String.valueOf(value)).build();
        }
    }

    /** Decodes a tagged dynamic value previously written by {@link #encodeDynamicValue(Object)}. */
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

    /** Encodes a {@link JaException} with error code, retryability, status, and retry hint. */
    private static JsonObject encodeException(JaException error) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("errorCode", error.errorCode().name())
                .put("retryable", error.retryable())
                .put("message", error.getMessage() == null ? "" : error.getMessage());
        if (error.httpStatus() == null) {
            builder.putNull("httpStatus");
        } else {
            builder.put("httpStatus", error.httpStatus().longValue());
        }
        if (error.retryAfter() == null) {
            builder.putNull("retryAfterMs");
        } else {
            builder.put("retryAfterMs", error.retryAfter().toMillis());
        }
        return builder.build();
    }

    /** Decodes a {@link JaException} without attempting arbitrary stack-trace deserialization. */
    private static JaException decodeException(JsonObject object) {
        JaErrorCode errorCode = parseEnum(
                JaErrorCode.class, requireString(object, "errorCode"), "errorCode");
        Boolean retryable = object.getBoolean("retryable");
        Integer httpStatus = nullableInt(object, "httpStatus");
        Long retryAfterMs = nullableLong(object, "retryAfterMs");
        Duration retryAfter = retryAfterMs == null ? null : Duration.ofMillis(retryAfterMs);
        String message = requireString(object, "message");
        return JaException.of(
                errorCode,
                retryable != null && retryable,
                httpStatus,
                retryAfter,
                message,
                null);
    }

    /** Decodes an {@link AssistantMessage} field, failing loudly on wrong message roles. */
    private static AssistantMessage decodeAssistant(JsonObject object, String field) {
        Message message = MessageCodec.fromJson(requireValue(object, field));
        if (!(message instanceof AssistantMessage assistant)) {
            throw JaException.protocolError(field + " must be an AssistantMessage");
        }
        return assistant;
    }

    /** Encodes a list of strings as a {@link JsonArray}. */
    private static JsonArray encodeStringList(List<String> values) {
        List<JsonValue> items = new ArrayList<>(values.size());
        for (String value : values) {
            items.add(new JsonString(value));
        }
        return JsonArray.of(items);
    }

    /** Decodes a {@link JsonArray} of required strings. */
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

    private static JsonValue nullable(String value) {
        return value == null ? JsonNull.INSTANCE : new JsonString(value);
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
        JsonValue value = requireValue(object, name);
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError("Expected array field: " + name);
        }
        return array;
    }

    private static String requireString(JsonObject object, String name) {
        JsonValue value = requireValue(object, name);
        if (!(value instanceof JsonString string)) {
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
        JsonValue value = requireValue(object, name);
        if (!(value instanceof JsonNumber number)) {
            throw JaException.protocolError("Expected integer field: " + name);
        }
        try {
            return number.value().longValueExact();
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Expected exact long field: " + name, error);
        }
    }

    private static Long nullableLong(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (isAbsent(value)) {
            return null;
        }
        if (!(value instanceof JsonNumber number)) {
            throw JaException.protocolError("Expected nullable integer field: " + name);
        }
        try {
            return number.value().longValueExact();
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Expected exact long field: " + name, error);
        }
    }

    private static int requireInt(JsonObject object, String name) {
        long value = requireLong(object, name);
        try {
            return Math.toIntExact(value);
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Expected int range field: " + name, error);
        }
    }

    private static Integer nullableInt(JsonObject object, String name) {
        Long value = nullableLong(object, name);
        if (value == null) {
            return null;
        }
        try {
            return Math.toIntExact(value);
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Expected int range field: " + name, error);
        }
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, String value, String field) {
        try {
            return Enum.valueOf(type, value);
        } catch (IllegalArgumentException error) {
            throw JaException.protocolError("Unknown " + field + " value: " + value, error);
        }
    }
}
