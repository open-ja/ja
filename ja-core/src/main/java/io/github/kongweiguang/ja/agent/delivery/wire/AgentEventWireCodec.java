/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery.wire;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.delivery.DeliveryMode;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.profile.RuntimeDescription;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
import io.github.kongweiguang.ja.agent.suspension.InputSubmission;
import io.github.kongweiguang.ja.agent.suspension.SuspensionAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Shared JSON and {@link WireFrame} encoder used by streaming starters and cross-node event relay.
 *
 * <p>Composes {@link StoreRecordCodec} and {@link MessageCodec} as the single source of truth for
 * domain record serialization, applying recursive {@link SensitiveDataSanitizer} redaction and
 * binary/replay-signature omission only on the public SSE wire projection. Hot-path streaming
 * deltas ({@code TextDelta}, {@code ThinkingDelta}, {@code ToolCallDelta}) emit directly through
 * a {@link StringBuilder} when backed by a default-formatted {@link JacksonJsonCodec}, reusing a
 * bounded thread-local buffer only on platform threads to avoid virtual-thread heap retention.
 *
 * @author kongweiguang
 */
public final class AgentEventWireCodec {
    private static final String REDACTED = "[redacted]";
    private static final String HEARTBEAT_EVENT = "heartbeat";
    private static final String GAP_EVENT = "stream.gap";
    private static final String EMPTY_JSON_OBJECT = "{}";
    private static final int MAX_ERROR_MESSAGE_CHARS = 1_024;
    private static final int DEFAULT_DELTA_BUFFER_CHARS = 512;
    private static final int MAX_RETAINED_DELTA_BUFFER_CHARS = 8_192;
    private static final ThreadLocal<StringBuilder> DELTA_BUFFER =
            ThreadLocal.withInitial(() -> new StringBuilder(DEFAULT_DELTA_BUFFER_CHARS));

    private final JsonCodec jsonCodec;

    /**
     * Creates a wire codec delegating final JSON serialization to {@code jsonCodec}.
     *
     * @param jsonCodec non-null infrastructure JSON codec port
     */
    public AgentEventWireCodec(JsonCodec jsonCodec) {
        this.jsonCodec = Objects.requireNonNull(jsonCodec, "jsonCodec");
    }

    /** Encodes one live {@link AgentEvent} defaulting {@code deliveryMode} to {@link DeliveryMode#LIVE}. */
    public String encodeEvent(
            AgentEvent event, long journalCursor, long streamEpoch, long liveSequence) {
        return encodeEvent(event, journalCursor, streamEpoch, liveSequence, DeliveryMode.LIVE);
    }

    /**
     * Encodes one live or replayed {@link AgentEvent} with dual-channel cursor fields and explicit
     * {@link DeliveryMode}, taking the direct thread-local JSON emitter fast path for deltas.
     */
    public String encodeEvent(
            AgentEvent event,
            long journalCursor,
            long streamEpoch,
            long liveSequence,
            DeliveryMode deliveryMode) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(deliveryMode, "deliveryMode");
        if (event instanceof AgentEvent.MessageDelta messageDelta
                && isFastDelta(messageDelta.delta())
                && jsonCodec instanceof JacksonJsonCodec jacksonCodec
                && jacksonCodec.usesDefaultFormatting()) {
            return encodeFastMessageDelta(
                    messageDelta, journalCursor, streamEpoch, liveSequence, deliveryMode);
        }
        Map<String, Object> root = JsonMaps.builder()
                .put("event", AgentEvent.eventType(event))
                .put("id", formatFrameId(journalCursor, streamEpoch, liveSequence))
                .put("deliveryMode", deliveryMode.name())
                .put("journalCursor", journalCursor)
                .put("streamEpoch", streamEpoch)
                .put("liveSequence", liveSequence)
                .put("runKey", flatRunKeyToJson(event.runKey()))
                .put("milestone", event.isMilestone())
                .put("payload", encodeEventPayload(event, true, jsonCodec))
                .build();
        return jsonCodec.toJson(root);
    }

    /**
     * Encodes one {@link AgentEvent} payload losslessly for cross-node relay codecs while sharing
     * the single canonical event switch with SSE wire encoding.
     *
     * @param event non-null domain event
     * @param jsonCodec JSON codec used to convert arbitrary terminal result values
     * @return immutable lossless event payload JSON map
     */
    public static Map<String, Object> encodeLosslessEventPayload(AgentEvent event, JsonCodec jsonCodec) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(jsonCodec, "jsonCodec");
        return encodeEventPayload(event, false, jsonCodec);
    }

    /** Encodes one persisted {@link JournalEvent} milestone with its redacted payload. */
    public String encodeJournalEvent(JournalEvent event) {
        return encodeJournalEvent(event, 0L, DeliveryMode.REPLAY);
    }

    /** Encodes one persisted {@link JournalEvent} milestone tagged with {@code streamEpoch}. */
    public String encodeJournalEvent(JournalEvent event, long streamEpoch) {
        return encodeJournalEvent(event, streamEpoch, DeliveryMode.REPLAY);
    }

    /** Encodes one persisted {@link JournalEvent} milestone tagged with epoch and delivery mode. */
    public String encodeJournalEvent(
            JournalEvent event, long streamEpoch, DeliveryMode deliveryMode) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(deliveryMode, "deliveryMode");
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("event", event.eventType())
                .put("id", formatFrameId(event.cursor(), streamEpoch, 0L))
                .put("deliveryMode", deliveryMode.name())
                .put("journalCursor", event.cursor())
                .put("streamEpoch", streamEpoch)
                .put("liveSequence", 0L)
                .put("runKey", flatRunKeyToJson(event.run()))
                .put("milestone", true)
                .put("createdAt", event.createdAt().toString())
                .put("payload", sanitizeObject(event.payload()));
        putOptionalString(builder, "entryId", event.entryId());
        return jsonCodec.toJson(builder.build());
    }

    /** Encodes an authoritative {@link StoredRun} snapshot with credentials and errors redacted. */
    public String encodeStoredRun(StoredRun run) {
        Objects.requireNonNull(run, "run");
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("runKey", flatRunKeyToJson(run.key()))
                .put("state", run.state().name())
                .put("phase", run.phase().name())
                .put("revision", run.revision())
                .put("fence", run.fence() == null
                        ? null : StoreRecordCodec.executionFenceToJson(run.fence()))
                .put("profile", profileSnapshotToJson(run.profile()))
                .put("accounting", accountingToJson(run.accounting()))
                .put("subrunDepth", run.subrunDepth())
                .put("createdAt", run.createdAt().toString())
                .put("updatedAt", run.updatedAt().toString());
        putOptionalString(builder, "firstEntryId", run.firstEntryId());
        putOptionalString(builder, "finalEntryId", run.finalEntryId());
        putOptionalString(builder, "outputContractId", run.outputContractId());
        putOptionalString(builder, "outputContractFingerprint", run.outputContractFingerprint());
        putOptionalString(builder, "parentSessionId", run.parentSessionId());
        putOptionalString(builder, "parentRunId", run.parentRunId());
        putOptionalString(builder, "errorCode", run.errorCode());
        putOptionalSanitizedString(builder, "errorMessage", run.errorMessage());
        builder.put("terminalResultJson", run.terminalResultJson() == null
                ? null : sanitizeObject(run.terminalResultJson()));
        putOptionalInstant(builder, "completedAt", run.completedAt());
        return jsonCodec.toJson(builder.build());
    }

    /** Encodes a unified {@link SuspensionBatch} with recursive argument/answer redaction. */
    public String encodeSuspensionBatch(SuspensionBatch batch) {
        Objects.requireNonNull(batch, "batch");
        return jsonCodec.toJson(wireSuspensionBatchToJson(batch));
    }

    /** Encodes a redacted read-only {@link RuntimeDescription} diagnostic snapshot. */
    public String encodeRuntimeDescription(RuntimeDescription description) {
        Objects.requireNonNull(description, "description");
        List<Object> profiles = new ArrayList<>(description.profiles().size());
        for (RuntimeDescription.ProfileSummary s : description.profiles()) {
            profiles.add(JsonMaps.builder()
                    .put("id", s.id())
                    .put("displayName", s.displayName())
                    .put("defaultProvider", s.defaultProvider())
                    .put("defaultModel", s.defaultModel())
                    .put("candidateModels", stringListToJson(s.candidateModels()))
                    .put("allowedTools", stringListToJson(s.allowedTools()))
                    .put("mcpServerIds", stringListToJson(s.mcpServerIds()))
                    .put("hasOutputContract", s.hasOutputContract())
                    .build());
        }
        List<Object> tools = new ArrayList<>(description.tools().size());
        for (RuntimeDescription.ToolSummary t : description.tools()) {
            tools.add(JsonMaps.builder()
                    .put("name", t.name())
                    .put("description", sanitizeText(t.description()))
                    .put("source", t.source())
                    .put("approvalRequired", t.approvalRequired())
                    .put("readOnly", t.readOnly())
                    .build());
        }
        List<Object> extensions = new ArrayList<>(description.extensions().size());
        for (RuntimeDescription.ExtensionSummary ex : description.extensions()) {
            extensions.add(JsonMaps.builder()
                    .put("id", ex.id())
                    .put("kind", ex.kind())
                    .put("version", ex.version())
                    .put("ownership", ex.ownership())
                    .put("active", ex.active())
                    .build());
        }
        JsonMaps.Builder modelCaps = JsonMaps.builder();
        description.modelCapabilities().forEach((k, v) -> modelCaps.put(k, sanitizeText(v)));
        return jsonCodec.toJson(JsonMaps.builder()
                .put("instanceId", description.instanceId())
                .put("version", description.version())
                .put("profiles", profiles)
                .put("tools", tools)
                .put("extensions", extensions)
                .put("storeCapabilities", stringListToJson(description.storeCapabilities()))
                .put("modelCapabilities", modelCaps.build())
                .put("activeSessions", description.activeSessions())
                .put("activeRuns", description.activeRuns())
                .build());
    }

    /** Encodes a {@code stream.gap} payload instructing clients to reconcile with journal state. */
    public String encodeGap(
            RunKey runKey, long expectedJournalCursor, long highWatermark, String reason) {
        Objects.requireNonNull(runKey, "runKey");
        return jsonCodec.toJson(JsonMaps.builder()
                .put("runKey", flatRunKeyToJson(runKey))
                .put("expectedJournalCursor", expectedJournalCursor)
                .put("highWatermark", highWatermark)
                .put("reason", sanitizeDiagnostic(reason == null ? "gap_detected" : reason))
                .build());
    }

    /** Encodes a redacted structured API or stream error response. */
    public String encodeError(String code, String message, Integer httpStatus) {
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("code", code == null ? "ERROR" : code)
                .put("message", sanitizeDiagnostic(message == null ? "" : message));
        putOptionalInt(builder, "httpStatus", httpStatus);
        return jsonCodec.toJson(builder.build());
    }

    /**
     * Recursively redacts credential-bearing keys and embedded secret patterns in a JSON object.
     *
     * <p>Reuses {@link SensitiveDataSanitizer#isSensitiveKeyName(String)} and omits opaque provider
     * replay signatures ({@code thoughtSignature}, {@code thinkingSignature}).
     */
    public Map<String, Object> sanitizeObject(Map<String, Object> raw) {
        return sanitizeJsonObject(raw);
    }

    /**
     * Encodes a durable {@code tool.execution_end} milestone payload with redacted content and
     * details so journal commits and live SSE frames share the exact same schema.
     */
    public static Map<String, Object> encodeToolExecutionEndPayload(
            String toolCallId, String toolName, String executionKey, ToolResult result) {
        Objects.requireNonNull(toolCallId, "toolCallId");
        Objects.requireNonNull(toolName, "toolName");
        Objects.requireNonNull(executionKey, "executionKey");
        Objects.requireNonNull(result, "result");
        return JsonMaps.builder()
                .put("toolCallId", toolCallId)
                .put("toolName", toolName)
                .put("executionKey", executionKey)
                .put("result", wireToolResultToJson(result))
                .build();
    }

    /** Builds a live {@link WireFrame} carrying a dual-cursor identifier for one {@link AgentEvent}. */
    public WireFrame eventFrame(
            AgentEvent event, long journalCursor, long streamEpoch, long liveSequence) {
        return eventFrame(event, journalCursor, streamEpoch, liveSequence, DeliveryMode.LIVE);
    }

    /** Builds a {@link WireFrame} tagged with an explicit {@link DeliveryMode}. */
    public WireFrame eventFrame(
            AgentEvent event,
            long journalCursor,
            long streamEpoch,
            long liveSequence,
            DeliveryMode deliveryMode) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(deliveryMode, "deliveryMode");
        return WireFrame.of(
                formatFrameId(journalCursor, streamEpoch, liveSequence),
                AgentEvent.eventType(event),
                encodeEvent(event, journalCursor, streamEpoch, liveSequence, deliveryMode));
    }

    /** Builds a {@link WireFrame} for one replayed {@link JournalEvent}. */
    public WireFrame journalFrame(JournalEvent event) {
        return journalFrame(event, 0L, DeliveryMode.REPLAY);
    }

    /** Builds a {@link WireFrame} for one replayed {@link JournalEvent} carrying {@code streamEpoch}. */
    public WireFrame journalFrame(JournalEvent event, long streamEpoch) {
        return journalFrame(event, streamEpoch, DeliveryMode.REPLAY);
    }

    /** Builds a {@link WireFrame} for one {@link JournalEvent} tagged with epoch and delivery mode. */
    public WireFrame journalFrame(
            JournalEvent event, long streamEpoch, DeliveryMode deliveryMode) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(deliveryMode, "deliveryMode");
        return WireFrame.of(
                formatFrameId(event.cursor(), streamEpoch, 0L),
                event.eventType(),
                encodeJournalEvent(event, streamEpoch, deliveryMode));
    }

    /** Builds an empty keep-alive heartbeat frame. */
    public WireFrame heartbeatFrame() {
        return WireFrame.of(HEARTBEAT_EVENT, EMPTY_JSON_OBJECT);
    }

    /** Builds a {@code stream.gap} frame signaling missed events or cursor discontinuity. */
    public WireFrame gapFrame(
            RunKey runKey, long expectedJournalCursor, long highWatermark, String reason) {
        return WireFrame.of(
                GAP_EVENT, encodeGap(runKey, expectedJournalCursor, highWatermark, reason));
    }

    /** Formats the stable three-part dual-cursor event identifier. */
    static String formatFrameId(long journalCursor, long streamEpoch, long liveSequence) {
        return journalCursor + ":" + streamEpoch + ":" + liveSequence;
    }

    /** Returns whether a delta event is eligible for the direct thread-local JSON emitter fast path. */
    private static boolean isFastDelta(AssistantMessageEvent delta) {
        return delta instanceof AssistantMessageEvent.TextDelta
                || delta instanceof AssistantMessageEvent.ThinkingDelta
                || delta instanceof AssistantMessageEvent.ToolCallDelta;
    }

    /**
     * Emits a {@code MessageDelta} wire frame directly into a reusable thread-local
     * {@link StringBuilder}, matching Jackson's RFC 8259 field order and escaping byte-for-byte
     * while bypassing {@link Map}, {@link LinkedHashMap}, and {@code JsonGenerator}.
     */
    private static String encodeFastMessageDelta(
            AgentEvent.MessageDelta event,
            long journalCursor,
            long streamEpoch,
            long liveSequence,
            DeliveryMode deliveryMode) {
        String kind;
        int contentIndex;
        String rawDelta;
        switch (event.delta()) {
            case AssistantMessageEvent.TextDelta td -> {
                kind = "text_delta";
                contentIndex = td.contentIndex();
                rawDelta = td.delta();
            }
            case AssistantMessageEvent.ThinkingDelta th -> {
                kind = "thinking_delta";
                contentIndex = th.contentIndex();
                rawDelta = th.delta();
            }
            case AssistantMessageEvent.ToolCallDelta tc -> {
                kind = "tool_call_delta";
                contentIndex = tc.contentIndex();
                rawDelta = tc.delta();
            }
            default -> throw new IllegalStateException(
                    "Unsupported fast-path delta type: " + event.delta().getClass().getName());
        }
        String safeDelta = sanitizeText(rawDelta);
        RunKey runKey = event.runKey();
        boolean virtual = Thread.currentThread().isVirtual();
        StringBuilder sb = virtual
                ? new StringBuilder(DEFAULT_DELTA_BUFFER_CHARS) : DELTA_BUFFER.get();
        if (!virtual) {
            sb.setLength(0);
        }
        try {
            sb.append("{\"event\":\"message.delta\",\"id\":\"")
                    .append(journalCursor)
                    .append(':')
                    .append(streamEpoch)
                    .append(':')
                    .append(liveSequence)
                    .append("\",\"deliveryMode\":\"")
                    .append(deliveryMode.name())
                    .append("\",\"journalCursor\":")
                    .append(journalCursor)
                    .append(",\"streamEpoch\":")
                    .append(streamEpoch)
                    .append(",\"liveSequence\":")
                    .append(liveSequence)
                    .append(",\"runKey\":{\"tenantId\":");
            appendJsonStringOrNull(sb, runKey.tenantId());
            sb.append(",\"userId\":");
            appendJsonStringOrNull(sb, runKey.userId());
            sb.append(",\"sessionId\":");
            appendJsonStringOrNull(sb, runKey.sessionId());
            sb.append(",\"runId\":");
            appendJsonStringOrNull(sb, runKey.runId());
            sb.append("},\"milestone\":false,\"payload\":{\"attemptId\":");
            appendJsonStringOrNull(sb, event.attemptId());
            sb.append(",\"delta\":{\"kind\":\"")
                    .append(kind)
                    .append("\",\"contentIndex\":")
                    .append(contentIndex)
                    .append(",\"delta\":");
            appendJsonStringOrNull(sb, safeDelta);
            sb.append("}}}");
            return sb.toString();
        } finally {
            if (!virtual) {
                if (sb.capacity() > MAX_RETAINED_DELTA_BUFFER_CHARS) {
                    DELTA_BUFFER.remove();
                } else {
                    sb.setLength(0);
                }
            }
        }
    }

    /** Appends a JSON string literal escaped per RFC 8259 via {@link JacksonJsonCodec}, or {@code null}. */
    private static void appendJsonStringOrNull(StringBuilder sb, String value) {
        if (value == null) {
            sb.append("null");
            return;
        }
        sb.append('"');
        JacksonJsonCodec.appendEscapedString(sb, value);
        sb.append('"');
    }

    /** Encodes all 31 {@link AgentEvent} variants using either redacted SSE or lossless relay mode. */
    private static Map<String, Object> encodeEventPayload(AgentEvent event, boolean wire, JsonCodec codec) {
        return switch (event) {
            case AgentEvent.RunStarted e -> {
                JsonMaps.Builder b = JsonMaps.builder();
                putOptionalString(b, "profileId", e.profileId());
                yield b.build();
            }
            case AgentEvent.TurnStarted e -> JsonMaps.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("model", modelRefForMode(e.model(), wire))
                    .build();
            case AgentEvent.ModelCallStarted e -> JsonMaps.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("attemptId", e.attemptId())
                    .put("model", modelRefForMode(e.model(), wire))
                    .put("purpose", e.purpose())
                    .build();
            case AgentEvent.ModelCallEnded e -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("turnIndex", e.turnIndex())
                        .put("attemptId", e.attemptId())
                        .put("model", modelRefForMode(e.model(), wire))
                        .put("purpose", e.purpose())
                        .put("usage", e.usage() == null
                                ? null : MessageCodec.usageToJson(e.usage()))
                        .put("durationMs", e.duration().toMillis());
                putOptionalString(b, "stopReason", e.stopReason());
                b.put("error", e.error() == null
                        ? null : exceptionToJson(e.error(), wire));
                yield b.build();
            }
            case AgentEvent.MessageStart e -> JsonMaps.builder()
                    .put("attemptId", e.attemptId())
                    .put("message", messageForMode(e.message(), wire))
                    .build();
            case AgentEvent.MessageDelta e -> JsonMaps.builder()
                    .put("attemptId", e.attemptId())
                    .put("delta", assistantDeltaToJson(e.delta(), wire))
                    .build();
            case AgentEvent.MessageEnd e -> JsonMaps.builder()
                    .put("attemptId", e.attemptId())
                    .put("message", messageForMode(e.message(), wire))
                    .build();
            case AgentEvent.DraftReset e -> JsonMaps.builder()
                    .put("oldAttemptId", e.oldAttemptId())
                    .put("newAttemptId", e.newAttemptId())
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .build();
            case AgentEvent.ToolExecutionStart e -> JsonMaps.builder()
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("executionKey", e.executionKey())
                    .put("attempt", e.attempt())
                    .put("arguments", wire ? sanitizeJsonObject(e.arguments()) : e.arguments())
                    .build();
            case AgentEvent.ToolExecutionUpdate e -> JsonMaps.builder()
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("partial", toolResultForMode(e.partial(), wire))
                    .build();
            case AgentEvent.ToolExecutionEnd e -> wire
                    ? encodeToolExecutionEndPayload(
                            e.toolCallId(), e.toolName(), e.executionKey(), e.result())
                    : JsonMaps.builder()
                            .put("toolCallId", e.toolCallId())
                            .put("toolName", e.toolName())
                            .put("executionKey", e.executionKey())
                            .put("result", StoreRecordCodec.toolResultToJson(e.result()))
                            .build();
            case AgentEvent.ToolOutcomeUnknown e -> JsonMaps.builder()
                    .put("batchId", e.batchId())
                    .put("callIndex", e.callIndex())
                    .put("toolCallId", e.toolCallId())
                    .put("toolName", e.toolName())
                    .put("executionKey", e.executionKey())
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .build();
            case AgentEvent.ToolOutcomeResolved e -> JsonMaps.builder()
                    .put("batchId", e.batchId())
                    .put("callIndex", e.callIndex())
                    .put("toolCallId", e.toolCallId())
                    .put("disposition", e.disposition().name())
                    .put("actor", e.actor())
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .build();
            case AgentEvent.ContextUsageUpdated e -> JsonMaps.builder()
                    .put("usage", contextUsageToJson(e.usage()))
                    .build();
            case AgentEvent.ContextCompactionStarted e -> JsonMaps.builder()
                    .put("trigger", e.trigger().name())
                    .put("tokensBefore", e.tokensBefore())
                    .build();
            case AgentEvent.ContextCompactionEnded e -> JsonMaps.builder()
                    .put("trigger", e.trigger().name())
                    .put("outcome", compactionOutcomeToJson(e.outcome(), wire))
                    .build();
            case AgentEvent.SuspensionOpened e -> JsonMaps.builder()
                    .put("batch", wire
                            ? wireSuspensionBatchToJson(e.batch())
                            : StoreRecordCodec.suspensionBatchToJson(e.batch()))
                    .build();
            case AgentEvent.SuspensionItemResolved e -> JsonMaps.builder()
                    .put("batchId", e.batchId())
                    .put("item", wire
                            ? wireSuspensionItemToJson(e.item())
                            : StoreRecordCodec.suspensionItemToJson(e.item()))
                    .put("batchRevision", e.batchRevision())
                    .build();
            case AgentEvent.RunSuspended e -> JsonMaps.builder()
                    .put("batchId", e.batchId())
                    .put("turnIndex", e.turnIndex())
                    .build();
            case AgentEvent.RunPaused e -> JsonMaps.builder()
                    .put("actor", e.actor())
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .put("pausedAt", e.pausedAt().toString())
                    .build();
            case AgentEvent.RunResumed e -> JsonMaps.builder()
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .put("turnIndex", e.turnIndex())
                    .build();
            case AgentEvent.RunOutcomeUnknown e -> {
                JsonMaps.Builder b = JsonMaps.builder().put("batchId", e.batchId());
                if (wire) {
                    b.put("state", "OUTCOME_UNKNOWN");
                }
                yield b.put("toolCallIds", stringListToJson(e.toolCallIds())).build();
            }
            case AgentEvent.BudgetUpdated e -> JsonMaps.builder()
                    .put("accounting", wire
                            ? accountingToJson(e.accounting())
                            : StoreRecordCodec.runAccountingToJson(e.accounting()))
                    .put("budget", wire
                            ? budgetToJson(e.budget())
                            : StoreRecordCodec.runBudgetToJson(e.budget()))
                    .build();
            case AgentEvent.LoopGuardTriggered e -> JsonMaps.builder()
                    .put("turnIndex", e.turnIndex())
                    .put("action", e.action())
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .build();
            case AgentEvent.GuardrailTriggered e -> JsonMaps.builder()
                    .put("stage", e.stage())
                    .put("guardrailName", e.guardrailName())
                    .put("action", e.action())
                    .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason())
                    .put("occurredAt", e.occurredAt().toString())
                    .build();
            case AgentEvent.OutputCorrectionRequested e -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("turnIndex", e.turnIndex())
                        .put("attempt", e.attempt())
                        .put("maxAttempts", e.maxAttempts())
                        .put("reason", wire ? sanitizeDiagnostic(e.reason()) : e.reason());
                putOptionalString(b, "contractId", e.contractId());
                yield b.build();
            }
            case AgentEvent.SubRunEnded e -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("childRunKey", runKeyForMode(e.childRunKey(), wire))
                        .put("terminalState", e.terminalState().name());
                putOptionalString(b, "errorCode", e.errorCode());
                yield b.build();
            }
            case AgentEvent.SubRunEventForwarded e -> JsonMaps.builder()
                    .put("childRunKey", runKeyForMode(e.childRunKey(), wire))
                    .put("childEventType", e.childEventType())
                    .put("summaryPayload", wire
                            ? sanitizeJsonObject(e.summaryPayload()) : e.summaryPayload())
                    .put("occurredAt", e.occurredAt().toString())
                    .build();
            case AgentEvent.TurnEnd e -> {
                List<Object> results = new ArrayList<>(e.toolResults().size());
                for (ToolResultMessage toolResult : e.toolResults()) {
                    results.add(messageForMode(toolResult, wire));
                }
                yield JsonMaps.builder()
                        .put("turnIndex", e.turnIndex())
                        .put("assistantMessage", messageForMode(e.assistantMessage(), wire))
                        .put("toolResults", results)
                        .build();
            }
            case AgentEvent.RunCompleted e -> JsonMaps.builder()
                    .put("result", agentResultToJson(e.result(), wire, codec))
                    .build();
            case AgentEvent.RunFailed e -> JsonMaps.builder()
                    .put("terminalState", e.terminalState().name())
                    .put("error", exceptionToJson(e.error(), wire))
                    .build();
            default -> throw JaException.protocolError(
                    "Unsupported AgentEvent type: " + event.getClass().getName());
        };
    }

    /** Encodes all 12 {@link AssistantMessageEvent} variants for wire or lossless relay transport. */
    private static Map<String, Object> assistantDeltaToJson(AssistantMessageEvent delta, boolean wire) {
        return switch (delta) {
            case AssistantMessageEvent.Start e -> withPartial(
                    JsonMaps.builder().put("kind", "start"), e.partial(), wire);
            case AssistantMessageEvent.TextStart e -> withPartial(
                    JsonMaps.builder().put("kind", "text_start").put("contentIndex", e.contentIndex()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.TextDelta e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "text_delta")
                            .put("contentIndex", e.contentIndex())
                            .put("delta", wire ? sanitizeText(e.delta()) : e.delta()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.TextEnd e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "text_end")
                            .put("contentIndex", e.contentIndex())
                            .put("content", wire ? sanitizeText(e.content()) : e.content()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.ThinkingStart e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "thinking_start")
                            .put("contentIndex", e.contentIndex()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.ThinkingDelta e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "thinking_delta")
                            .put("contentIndex", e.contentIndex())
                            .put("delta", wire ? sanitizeText(e.delta()) : e.delta()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.ThinkingEnd e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "thinking_end")
                            .put("contentIndex", e.contentIndex())
                            .put("content", wire ? sanitizeText(e.content()) : e.content()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.ToolCallStart e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "tool_call_start")
                            .put("contentIndex", e.contentIndex())
                            .put("toolCallId", e.toolCallId())
                            .put("toolName", e.toolName()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.ToolCallDelta e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "tool_call_delta")
                            .put("contentIndex", e.contentIndex())
                            .put("delta", wire ? sanitizeText(e.delta()) : e.delta()),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.ToolCallEnd e -> withPartial(
                    JsonMaps.builder()
                            .put("kind", "tool_call_end")
                            .put("contentIndex", e.contentIndex())
                            .put("toolCall", wire
                                    ? adaptContentBlockToWire(MessageCodec.contentBlockToJson(e.toolCall()))
                                    : losslessToolCallToJson(e.toolCall())),
                    e.partial(),
                    wire);
            case AssistantMessageEvent.Done e -> JsonMaps.builder()
                    .put("kind", "done")
                    .put("reason", e.reason().name())
                    .put("message", messageForMode(e.message(), wire))
                    .build();
            case AssistantMessageEvent.Error e -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("kind", "error")
                        .put("reason", e.reason().name())
                        .put("message", messageForMode(e.errorMessage(), wire));
                b.put(wire ? "error" : "cause", exceptionToJson(e.cause(), wire));
                yield b.build();
            }
            default -> throw JaException.protocolError(
                    "Unsupported AssistantMessageEvent type: " + delta.getClass().getName());
        };
    }

    /** Appends the partial message snapshot only on lossless relay events. */
    private static Map<String, Object> withPartial(
            JsonMaps.Builder builder, AssistantMessage partial, boolean wire) {
        if (!wire) {
            builder.put("partial", MessageCodec.toJson(partial));
        }
        return builder.build();
    }

    /** Encodes a {@link ToolCall} with all replay metadata intact for cross-node reconstruction. */
    private static Map<String, Object> losslessToolCallToJson(ToolCall call) {
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("id", call.id())
                .put("name", call.name())
                .put("arguments", call.arguments());
        putOptionalString(builder, "argumentsError", call.argumentsError());
        putOptionalString(builder, "thoughtSignature", call.thoughtSignature());
        return builder.build();
    }

    /** Adapts canonical {@link MessageCodec#toJson(Message)} output to the redacted wire schema. */
    private static Map<String, Object> wireMessageToJson(Message message) {
        Map<String, Object> stored = MessageCodec.toJson(message);
        return switch (message) {
            case SystemMessage m -> {
                JsonMaps.Builder sections = JsonMaps.builder();
                for (Map.Entry<String, String> entry : m.sections().entrySet()) {
                    putOptionalSanitizedString(sections, entry.getKey(), entry.getValue());
                }
                yield JsonMaps.builder()
                        .put("role", "system")
                        .put("content", sanitizeText(m.content()))
                        .put("sections", sections.build())
                        .put("timestamp", stored.get("timestamp"))
                        .build();
            }
            case UserMessage ignored -> JsonMaps.builder()
                    .put("role", "user")
                    .put("content", adaptContentBlocksToWire(JsonMaps.getList(stored, "content")))
                    .put("timestamp", stored.get("timestamp"))
                    .build();
            case AssistantMessage m -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("role", "assistant")
                        .put("content", adaptContentBlocksToWire(JsonMaps.getList(stored, "content")))
                        .put("api", stored.get("api"))
                        .put("provider", stored.get("provider"))
                        .put("model", stored.get("model"))
                        .put("usage", stored.get("usage"))
                        .put("stopReason", stored.get("stopReason"))
                        .put("timestamp", stored.get("timestamp"))
                        .put("durationMs", m.duration().toMillis());
                putOptionalString(b, "responseId", m.responseId());
                putOptionalSanitizedString(b, "errorMessage", m.errorMessage());
                yield b.build();
            }
            case ToolResultMessage m -> JsonMaps.builder()
                    .put("role", "tool_result")
                    .put("toolCallId", stored.get("toolCallId"))
                    .put("toolName", stored.get("toolName"))
                    .put("content", adaptContentBlocksToWire(JsonMaps.getList(stored, "content")))
                    .put("isError", stored.get("isError"))
                    .put("timestamp", stored.get("timestamp"))
                    .put("durationMs", m.duration().toMillis())
                    .build();
            default -> throw new IllegalStateException(
                    "Unsupported Message type: " + message.getClass().getName());
        };
    }

    /** Projects canonical store content blocks onto redacted wire blocks without base64 or signatures. */
    @SuppressWarnings("unchecked")
    private static List<Object> adaptContentBlocksToWire(List<Object> blocks) {
        List<Object> values = new ArrayList<>(blocks.size());
        for (Object element : blocks) {
            values.add(adaptContentBlockToWire((Map<String, Object>) element));
        }
        return JsonMaps.copyList(values);
    }

    /** Projects one canonical store content block onto its redacted wire representation. */
    private static Map<String, Object> adaptContentBlockToWire(Map<String, Object> block) {
        String type = JsonMaps.getString(block, "type");
        return switch (type) {
            case "text" -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("type", "text")
                        .put("text", sanitizeText(JsonMaps.getString(block, "text")));
                putOptionalString(b, "textSignature", JsonMaps.getString(block, "textSignature"));
                yield b.build();
            }
            case "thinking" -> JsonMaps.builder()
                    .put("type", "thinking")
                    .put("thinking", sanitizeText(JsonMaps.getString(block, "thinking")))
                    .put("redacted", block.get("redacted"))
                    .build();
            case "tool-call" -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("type", "tool_call")
                        .put("id", block.get("id"))
                        .put("name", block.get("name"))
                        .put("arguments", sanitizeJsonObject(JsonMaps.getObject(block, "arguments")));
                putOptionalSanitizedString(b, "argumentsError", JsonMaps.getString(block, "argumentsError"));
                yield b.build();
            }
            case "image" -> {
                JsonMaps.Builder b = JsonMaps.builder()
                        .put("type", "image")
                        .put("modality", "IMAGE");
                putOptionalString(b, "mimeType", JsonMaps.getString(block, "mimeType"));
                // Never echo raw remote URLs on the wire because presigned query strings carry secrets.
                if (block.get("url") != null) {
                    b.put("source", "url");
                }
                yield b.put("dataRedacted", true).build();
            }
            case "document" -> {
                String mimeType = JsonMaps.getString(block, "mimeType");
                yield JsonMaps.builder()
                        .put("type", "document")
                        .put("modality", "application/pdf".equals(mimeType) ? "PDF" : "TEXT_DOCUMENT")
                        .put("mimeType", mimeType)
                        .put("fileName", block.get("fileName"))
                        .put("dataRedacted", true)
                        .build();
            }
            default -> throw new IllegalStateException("Unsupported ContentBlock JSON type: " + type);
        };
    }

    /** Adapts canonical {@link StoreRecordCodec#toolResultToJson(ToolResult)} output to redacted wire form. */
    private static Map<String, Object> wireToolResultToJson(ToolResult result) {
        Map<String, Object> stored = StoreRecordCodec.toolResultToJson(result);
        Object details = stored.get("details");
        return JsonMaps.builder()
                .put("content", adaptContentBlocksToWire(JsonMaps.getList(stored, "content")))
                .put("details", details == null ? null : sanitizeValue(details))
                .put("isError", stored.get("isError"))
                .put("terminate", stored.get("terminate"))
                .put("durationMs", result.duration().toMillis())
                .build();
    }

    /** Adapts canonical {@link StoreRecordCodec#suspensionBatchToJson(SuspensionBatch)} to redacted wire form. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> wireSuspensionBatchToJson(SuspensionBatch batch) {
        Map<String, Object> stored = StoreRecordCodec.suspensionBatchToJson(batch);
        List<Object> items = new ArrayList<>(batch.items().size());
        List<Object> storedItems = JsonMaps.getList(stored, "items");
        for (int i = 0; i < batch.items().size(); i++) {
            items.add(adaptSuspensionItemToWire(
                    (Map<String, Object>) storedItems.get(i), batch.items().get(i)));
        }
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("batchId", stored.get("batchId"))
                .put("runKey", flatRunKeyToJson(batch.run()))
                .put("revision", stored.get("revision"))
                .put("state", stored.get("state"))
                .put("items", items)
                .put("createdAt", stored.get("createdAt"));
        putOptionalInstant(builder, "readyAt", batch.readyAt());
        return builder.build();
    }

    /** Adapts canonical {@link StoreRecordCodec#suspensionItemToJson(SuspensionItem)} to redacted wire form. */
    private static Map<String, Object> wireSuspensionItemToJson(SuspensionItem item) {
        return adaptSuspensionItemToWire(StoreRecordCodec.suspensionItemToJson(item), item);
    }

    /** Projects one stored suspension item onto the redacted wire schema. */
    private static Map<String, Object> adaptSuspensionItemToWire(
            Map<String, Object> stored, SuspensionItem item) {
        SuspensionAnswer answer = item.answer();
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("itemId", stored.get("itemId"))
                .put("ordinal", stored.get("ordinal"))
                .put("kind", item.kind().name())
                .put("state", stored.get("state"))
                .put("request", adaptSuspensionRequestToWire(JsonMaps.getObject(stored, "request")))
                .put("answer", answer == null
                        ? null
                        : adaptSuspensionAnswerToWire(JsonMaps.getObject(stored, "answer"), answer));
        putOptionalString(builder, "intentId", item.intentId());
        putOptionalInstant(builder, "expiresAt", item.expiresAt());
        putOptionalString(builder, "actor", item.actor());
        putOptionalString(builder, "operationKey", item.operationKey());
        putOptionalInstant(builder, "decidedAt", item.decidedAt());
        return builder.build();
    }

    /** Projects one stored suspension request onto the redacted wire schema. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> adaptSuspensionRequestToWire(Map<String, Object> stored) {
        String kind = JsonMaps.getString(stored, "kind");
        return switch (kind) {
            case "APPROVAL" -> JsonMaps.builder()
                    .put("kind", kind)
                    .put("toolCallId", stored.get("toolCallId"))
                    .put("toolName", stored.get("toolName"))
                    .put("argumentSummary", sanitizeJsonObject(JsonMaps.getObject(stored, "argumentSummary")))
                    .put("reason", sanitizeDiagnostic(JsonMaps.getString(stored, "reason")))
                    .build();
            case "USER_INPUT" -> JsonMaps.builder()
                    .put("kind", kind)
                    .put("title", stored.get("title"))
                    .put("description", sanitizeText(JsonMaps.getString(stored, "description")))
                    .put("schema", stored.get("schema"))
                    .build();
            case "CHILD_WAIT" -> {
                List<Object> storedChildren = JsonMaps.getList(stored, "childRuns");
                List<Object> children = new ArrayList<>(storedChildren.size());
                for (Object child : storedChildren) {
                    children.add(flattenRunKey((Map<String, Object>) child));
                }
                yield JsonMaps.builder()
                        .put("kind", kind)
                        .put("childRuns", children)
                        .put("requireAll", stored.get("requireAll"))
                        .put("waitUntil", stored.get("waitUntil"))
                        .build();
            }
            case "EXTERNAL_CALL" -> JsonMaps.builder()
                    .put("kind", kind)
                    .put("toolCallId", stored.get("toolCallId"))
                    .put("toolName", stored.get("toolName"))
                    .put("arguments", sanitizeJsonObject(JsonMaps.getObject(stored, "arguments")))
                    .put("targetHint", stored.get("targetHint"))
                    .put("executionKey", stored.get("executionKey"))
                    .put("expiresAt", stored.get("expiresAt"))
                    .build();
            default -> throw new IllegalStateException("Unsupported SuspensionRequest kind: " + kind);
        };
    }

    /** Projects one stored suspension answer onto the redacted wire schema. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> adaptSuspensionAnswerToWire(
            Map<String, Object> stored, SuspensionAnswer answer) {
        String kind = JsonMaps.getString(stored, "kind");
        return switch (answer) {
            case ApprovalAnswer ignored -> JsonMaps.builder()
                    .put("kind", kind)
                    .put("approved", stored.get("approved"))
                    .put("reason", sanitizeDiagnostic(JsonMaps.getString(stored, "reason")))
                    .build();
            case InputSubmission ignored -> JsonMaps.builder()
                    .put("kind", kind)
                    .put("values", sanitizeJsonObject(JsonMaps.getObject(stored, "values")))
                    .build();
            case ChildWaitResult ignored -> {
                List<Object> storedOutcomes = JsonMaps.getList(stored, "outcomes");
                List<Object> outcomes = new ArrayList<>(storedOutcomes.size());
                for (Object element : storedOutcomes) {
                    Map<String, Object> o = (Map<String, Object>) element;
                    JsonMaps.Builder ob = JsonMaps.builder()
                            .put("childKey", flattenRunKey(JsonMaps.getObject(o, "childKey")))
                            .put("state", o.get("state"));
                    putOptionalSanitizedString(ob, "summaryText", JsonMaps.getString(o, "summaryText"));
                    Map<String, Object> sv = JsonMaps.getObject(o, "structuredValue");
                    ob.put("structuredValue", sv == null ? null : sanitizeJsonObject(sv));
                    putOptionalSanitizedString(ob, "errorMessage", JsonMaps.getString(o, "errorMessage"));
                    outcomes.add(ob.build());
                }
                yield JsonMaps.builder()
                        .put("kind", kind)
                        .put("outcomes", outcomes)
                        .put("timedOut", stored.get("timedOut"))
                        .build();
            }
            case ExternalCallAnswer a -> JsonMaps.builder()
                    .put("kind", kind)
                    .put("result", wireToolResultToJson(a.result()))
                    .build();
            default -> throw new IllegalStateException(
                    "Unsupported SuspensionAnswer type: " + answer.getClass().getName());
        };
    }

    /** Flattens a nested store {@code RunKey} object into the flat wire schema. */
    private static Map<String, Object> flattenRunKey(Map<String, Object> nested) {
        Map<String, Object> sk = JsonMaps.getObject(nested, "sessionKey");
        return JsonMaps.builder()
                .put("tenantId", sk.get("tenantId"))
                .put("userId", sk.get("userId"))
                .put("sessionId", sk.get("sessionId"))
                .put("runId", nested.get("runId"))
                .build();
    }

    private static Map<String, Object> runKeyForMode(RunKey runKey, boolean wire) {
        return wire ? flatRunKeyToJson(runKey) : StoreRecordCodec.runKeyToJson(runKey);
    }

    private static Map<String, Object> flatRunKeyToJson(RunKey runKey) {
        return JsonMaps.builder()
                .put("tenantId", runKey.tenantId())
                .put("userId", runKey.userId())
                .put("sessionId", runKey.sessionId())
                .put("runId", runKey.runId())
                .build();
    }

    private static Map<String, Object> modelRefForMode(ModelRef model, boolean wire) {
        return wire ? modelRefSummaryToJson(model) : StoreRecordCodec.modelRefToJson(model);
    }

    private static Map<String, Object> modelRefSummaryToJson(ModelRef model) {
        return JsonMaps.builder()
                .put("provider", model.provider())
                .put("model", model.model())
                .put("api", model.api())
                .build();
    }

    private static Map<String, Object> messageForMode(Message message, boolean wire) {
        return wire ? wireMessageToJson(message) : MessageCodec.toJson(message);
    }

    private static Map<String, Object> toolResultForMode(ToolResult result, boolean wire) {
        return wire ? wireToolResultToJson(result) : StoreRecordCodec.toolResultToJson(result);
    }

    private static Map<String, Object> profileSnapshotToJson(RunProfileSnapshot profile) {
        List<Object> candidates = new ArrayList<>(profile.candidateModels().size());
        for (ModelRef candidate : profile.candidateModels()) {
            candidates.add(modelRefSummaryToJson(candidate));
        }
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("profileId", profile.profileId())
                .put("version", profile.version())
                .put("fingerprint", profile.fingerprint())
                .put("defaultModel", modelRefSummaryToJson(profile.defaultModel()))
                .put("candidateModels", candidates)
                .put("allowedTools", stringListToJson(profile.allowedTools()))
                .put("mcpServerIds", stringListToJson(profile.mcpServerIds()))
                .put("budget", budgetToJson(profile.budget()))
                .put("thinkingLevel", profile.thinkingLevel().name());
        putOptionalString(builder, "outputContractId", profile.outputContractId());
        return builder.build();
    }

    private static Map<String, Object> accountingToJson(RunAccounting accounting) {
        return JsonMaps.builder()
                .put("modelCalls", accounting.modelCalls())
                .put("toolCalls", accounting.toolCalls())
                .put("consumedUsage", MessageCodec.usageToJson(accounting.consumedUsage()))
                .put("reservedUsage", MessageCodec.usageToJson(accounting.reservedUsage()))
                .put("unknownUsagePresent", accounting.unknownUsagePresent())
                .put("turnCount", accounting.turnCount())
                .put("activeDurationMs", accounting.activeDuration().toMillis())
                .put("estimatedCost", accounting.estimatedCost() == null
                        ? null
                        : StoreRecordCodec.moneyAmountToJson(accounting.estimatedCost()))
                .build();
    }

    private static Map<String, Object> budgetToJson(RunBudget budget) {
        JsonMaps.Builder builder = JsonMaps.builder();
        putOptionalInt(builder, "maxModelCalls", budget.maxModelCalls());
        putOptionalInt(builder, "maxToolCalls", budget.maxToolCalls());
        putOptionalLong(builder, "maxInputTokens", budget.maxInputTokens());
        putOptionalLong(builder, "maxOutputTokens", budget.maxOutputTokens());
        putOptionalLong(builder, "maxTotalTokens", budget.maxTotalTokens());
        putOptionalDurationMs(builder, "maxActiveDurationMs", budget.maxActiveDuration());
        putOptionalInstant(builder, "deadline", budget.deadline());
        builder.put("maxCost", budget.maxCost() == null
                ? null : StoreRecordCodec.moneyAmountToJson(budget.maxCost()));
        return builder.build();
    }

    private static Map<String, Object> contextUsageToJson(ContextUsage usage) {
        JsonMaps.Builder builder = JsonMaps.builder()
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
                .put("compactionCount", usage.compactionCount());
        putOptionalString(builder, "latestCompactionEntryId", usage.latestCompactionEntryId());
        return builder.build();
    }

    private static Map<String, Object> compactionOutcomeToJson(CompactionOutcome outcome, boolean wire) {
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("status", outcome.status().name())
                .put("summaryUsage", MessageCodec.usageToJson(outcome.summaryUsage()))
                .put("durationMs", outcome.duration().toMillis());
        if (outcome.payload() != null) {
            Map<String, Object> payload = outcome.payload().toJson();
            builder.put("payload", wire ? sanitizeJsonObject(payload) : payload);
        } else {
            builder.put("payload", null);
        }
        if (wire) {
            putOptionalSanitizedString(builder, "reason", outcome.reason());
        } else {
            putOptionalString(builder, "reason", outcome.reason());
        }
        return builder.build();
    }

    private static Map<String, Object> agentResultToJson(
            AgentResult<?> result, boolean wire, JsonCodec codec) {
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("runKey", runKeyForMode(result.runKey(), wire))
                .put("state", result.state().name())
                .put("finalMessage", result.finalMessage() == null
                        ? null : messageForMode(result.finalMessage(), wire))
                .put("value", encodeDynamicValue(result.value(), wire, codec))
                .put("usage", MessageCodec.usageToJson(result.usage()))
                .put("accounting", wire
                        ? accountingToJson(result.accounting())
                        : StoreRecordCodec.runAccountingToJson(result.accounting()))
                .put("turnCount", result.turnCount())
                .put("activeDurationMs", result.activeDuration().toMillis())
                .put("failure", result.failure() == null
                        ? null : exceptionToJson(result.failure(), wire));
        if (wire) {
            putOptionalSanitizedString(builder, "terminationReason", result.terminationReason());
        } else {
            putOptionalString(builder, "terminationReason", result.terminationReason());
        }
        return builder.build();
    }

    /** Encodes a dynamic result value as a sanitized raw JSON value (wire) or tagged envelope (relay). */
    private static Object encodeDynamicValue(Object value, boolean wire, JsonCodec codec) {
        if (value == null) {
            return wire ? null : JsonMaps.builder().put("kind", "null").build();
        }
        if (value instanceof String text) {
            return wire
                    ? sanitizeText(text)
                    : JsonMaps.builder().put("kind", "string").put("data", text).build();
        }
        if (value instanceof Boolean bool) {
            return wire
                    ? bool
                    : JsonMaps.builder().put("kind", "boolean").put("data", bool).build();
        }
        if (value instanceof BigDecimal decimal) {
            return wire
                    ? decimal
                    : JsonMaps.builder().put("kind", "decimal").put("data", decimal.toPlainString()).build();
        }
        if (value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte) {
            long longValue = ((Number) value).longValue();
            return wire
                    ? longValue
                    : JsonMaps.builder().put("kind", "long").put("data", longValue).build();
        }
        if (value instanceof Double || value instanceof Float) {
            double numeric = ((Number) value).doubleValue();
            if (!Double.isFinite(numeric)) {
                return wire ? null : JsonMaps.builder().put("kind", "null").build();
            }
            return wire
                    ? numeric
                    : JsonMaps.builder().put("kind", "double").put("data", numeric).build();
        }
        try {
            Object parsed = codec.parse(codec.toJson(value));
            return wire
                    ? sanitizeValue(parsed)
                    : JsonMaps.builder().put("kind", "json").put("data", parsed).build();
        } catch (RuntimeException ignored) {
            String fallback = String.valueOf(value);
            return wire
                    ? sanitizeDiagnostic(fallback)
                    : JsonMaps.builder().put("kind", "string").put("data", fallback).build();
        }
    }

    private static Map<String, Object> exceptionToJson(JaException error, boolean wire) {
        JsonMaps.Builder builder = JsonMaps.builder();
        if (wire) {
            builder.put("code", error.code());
        }
        builder.put("errorCode", error.errorCode().name())
                .put("retryable", error.retryable())
                .put("message", wire
                        ? sanitizeDiagnostic(error.getMessage())
                        : (error.getMessage() == null ? "" : error.getMessage()));
        putOptionalInt(builder, "httpStatus", error.httpStatus());
        putOptionalDurationMs(builder, "retryAfterMs", error.retryAfter());
        return builder.build();
    }

    /** Recursively redacts credential-bearing keys and omits opaque provider replay signatures. */
    private static Map<String, Object> sanitizeJsonObject(Map<String, Object> raw) {
        return sanitizeMap(raw);
    }

    /** Recursively redacts credential-bearing keys from any map while preserving insertion order. */
    private static Map<String, Object> sanitizeMap(Map<?, ?> raw) {
        if (raw == null || raw.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, Object> result = LinkedHashMap.newLinkedHashMap(raw.size());
        for (Map.Entry<?, ?> entry : raw.entrySet()) {
            String key = String.valueOf(Objects.requireNonNull(entry.getKey(), "JSON object key"));
            if (isExcludedReplaySignatureKey(key)) {
                continue;
            }
            if (SensitiveDataSanitizer.isSensitiveKeyName(key)) {
                result.put(key, REDACTED);
            } else {
                result.put(key, sanitizeValue(entry.getValue()));
            }
        }
        return result.isEmpty() ? Map.of() : Collections.unmodifiableMap(result);
    }

    /** Identifies opaque provider replay-signature fields excluded from user-facing wire payloads. */
    private static boolean isExcludedReplaySignatureKey(String key) {
        if (key == null) {
            return false;
        }
        StringBuilder compact = new StringBuilder(key.length());
        for (int i = 0; i < key.length(); i++) {
            char c = Character.toLowerCase(key.charAt(i));
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
                compact.append(c);
            }
        }
        String normalized = compact.toString();
        return "thoughtsignature".equals(normalized) || "thinkingsignature".equals(normalized);
    }

    /** Recursively sanitizes any pure-JDK JSON value. */
    private static Object sanitizeValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> map) {
            return sanitizeMap(map);
        }
        if (value instanceof Collection<?> list) {
            if (list.isEmpty()) {
                return List.of();
            }
            List<Object> copy = new ArrayList<>(list.size());
            for (Object element : list) {
                copy.add(sanitizeValue(element));
            }
            return Collections.unmodifiableList(copy);
        }
        if (value instanceof String str) {
            return sanitizeText(str);
        }
        if (value instanceof Number number) {
            return number;
        }
        if (value instanceof Boolean bool) {
            return bool;
        }
        throw new IllegalStateException(
                "Unsupported JSON value type: " + value.getClass().getName());
    }

    private static String sanitizeText(String text) {
        return text == null ? "" : SensitiveDataSanitizer.sanitize(text);
    }

    private static String sanitizeDiagnostic(String text) {
        return text == null ? "" : SensitiveDataSanitizer.sanitizeDiagnostic(text, MAX_ERROR_MESSAGE_CHARS);
    }

    private static List<Object> stringListToJson(Iterable<String> items) {
        List<Object> values = new ArrayList<>();
        for (String item : items) {
            values.add(item);
        }
        return values.isEmpty() ? List.of() : Collections.unmodifiableList(values);
    }

    private static void putOptionalString(JsonMaps.Builder builder, String key, String value) {
        builder.put(key, value);
    }

    private static void putOptionalSanitizedString(
            JsonMaps.Builder builder, String key, String value) {
        builder.put(key, value == null ? null : sanitizeText(value));
    }

    private static void putOptionalInt(JsonMaps.Builder builder, String key, Integer value) {
        builder.put(key, value == null ? null : value.longValue());
    }

    private static void putOptionalLong(JsonMaps.Builder builder, String key, Long value) {
        builder.put(key, value);
    }

    private static void putOptionalDurationMs(
            JsonMaps.Builder builder, String key, Duration value) {
        builder.put(key, value == null ? null : value.toMillis());
    }

    private static void putOptionalInstant(JsonMaps.Builder builder, String key, Instant value) {
        builder.put(key, value == null ? null : value.toString());
    }
}
