/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * JSONL wire serializer for Ja 1.0 session log records.
 *
 * <p>Uses the framework-neutral {@link JsonCodec} port backed by Jackson so no Jackson types escape
 * into store logic, and delegates every domain payload encoding to {@link StoreRecordCodec}.
 *
 * <p>Low-level storage-kernel API shared across modules with {@code ja-store-local}; application
 * callers should interact with {@link io.github.kongweiguang.ja.agent.store.AgentStore} instead.
 *
 * @author kongweiguang
 */
public final class SessionStoreJson {
    private static final JsonCodec CODEC = new JacksonJsonCodec();

    private SessionStoreJson() {
    }

    /** Serializes a single JSON object into one JSONL line. */
    public static String toJson(JsonObject object) {
        return CODEC.toJson(Objects.requireNonNull(object, "object"));
    }

    /** Parses one JSONL line at the filesystem trust boundary. */
    public static JsonObject parseLine(String line) {
        return CODEC.parseObject(Objects.requireNonNull(line, "line"));
    }

    /** Builds a {@code session} header creation line. */
    public static String sessionLine(SessionSnapshot snapshot) {
        return headerLine("session", snapshot);
    }

    /** Builds a {@code snapshot} header mutation line (branch, metadata update, or archive). */
    public static String snapshotLine(SessionSnapshot snapshot) {
        return headerLine("snapshot", snapshot);
    }

    /** Builds an {@code entries} batch line persisting seeded entries and optional attachment refs. */
    public static String entriesLine(
            SessionSnapshot snapshot, List<SessionEntry> entries, List<AttachmentRef> attachments) {
        JsonObject.Builder b = JsonObject.builder()
                .put("kind", "entries")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot));
        putList(b, "entries", entries, StoreRecordCodec::sessionEntryToJson);
        putList(b, "attachments", attachments, StoreRecordCodec::attachmentRefToJson);
        return toJson(b.build());
    }

    /** Builds an atomic {@code run-start} transaction line. */
    public static String runStartLine(
            SessionSnapshot snapshot,
            List<SessionEntry> entries,
            List<AttachmentRef> attachments,
            String operationKey,
            String requestFingerprint,
            StoredRun run,
            RunCheckpoint checkpoint,
            List<JournalEvent> journalEvents) {
        JsonObject.Builder b = JsonObject.builder()
                .put("kind", "run-start")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .put("operationKey", operationKey)
                .put("requestFingerprint", requestFingerprint)
                .put("run", StoreRecordCodec.runToJson(run))
                .put("checkpoint", StoreRecordCodec.runCheckpointToJson(checkpoint));
        putList(b, "entries", entries, StoreRecordCodec::sessionEntryToJson);
        putList(b, "attachments", attachments, StoreRecordCodec::attachmentRefToJson);
        putList(b, "journalEvents", journalEvents, StoreRecordCodec::journalEventToJson);
        return toJson(b.build());
    }

    /** Builds a {@code run-lease} line persisting claim or legacy full-run renew updates. */
    public static String runLeaseLine(String kind, StoredRun run) {
        return toJson(JsonObject.builder()
                .put("kind", kind)
                .put("run", StoreRecordCodec.runToJson(run))
                .build());
    }

    /**
     * Builds a compact {@code run-renew} line carrying only the run identifier, updated lease
     * fence, and timestamp so heartbeats do not re-encode the immutable {@code RunProfileSnapshot}.
     */
    public static String runRenewLine(StoredRun run) {
        Objects.requireNonNull(run, "run");
        return toJson(JsonObject.builder()
                .put("kind", "run-renew")
                .put("runId", run.runId())
                .put("fence", run.fence() == null
                        ? JsonNull.INSTANCE
                        : StoreRecordCodec.executionFenceToJson(run.fence()))
                .put("updatedAt", run.updatedAt().toString())
                .build());
    }

    /**
     * Builds an atomic {@code run-commit} line capturing the exact delta of any {@code RunCommit},
     * optionally embedding consumed durable command identifiers in the same JSONL record so
     * truncated-tail recovery can never split a commit from its command consumption.
     */
    public static String runCommitLine(
            SessionSnapshot snapshot,
            List<SessionEntry> entries,
            List<AttachmentRef> attachments,
            StoredRun run,
            RunCheckpoint checkpoint,
            boolean clearCheckpoint,
            List<ToolIntent> intents,
            List<SuspensionBatch> suspensions,
            List<JournalEvent> journalEvents,
            String resolutionOperationKey,
            String resolutionFingerprint,
            List<String> consumedCommandIds,
            Instant consumedAt) {
        JsonObject.Builder b = JsonObject.builder()
                .put("kind", "run-commit")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .put("run", StoreRecordCodec.runToJson(run))
                .put("clearCheckpoint", clearCheckpoint);
        if (checkpoint != null) {
            b.put("checkpoint", StoreRecordCodec.runCheckpointToJson(checkpoint));
        }
        putIfPresent(b, "resolutionOperationKey", resolutionOperationKey);
        putIfPresent(b, "resolutionFingerprint", resolutionFingerprint);
        if (consumedCommandIds != null && !consumedCommandIds.isEmpty()) {
            putList(b, "consumedCommandIds", consumedCommandIds, JsonString::new);
            b.put("consumedAtMs", Objects.requireNonNull(consumedAt, "consumedAt").toEpochMilli());
        }
        putList(b, "entries", entries, StoreRecordCodec::sessionEntryToJson);
        putList(b, "attachments", attachments, StoreRecordCodec::attachmentRefToJson);
        putList(b, "intents", intents, StoreRecordCodec::toolIntentToJson);
        putList(b, "suspensions", suspensions, StoreRecordCodec::suspensionBatchToJson);
        putList(b, "journalEvents", journalEvents, StoreRecordCodec::journalEventToJson);
        return toJson(b.build());
    }

    /** Builds a {@code suspension-submit} line persisting the updated suspension batch. */
    public static String suspensionSubmitLine(SuspensionBatch batch) {
        return suspensionLine("suspension-submit", batch);
    }

    /** Builds a {@code suspension-cancel} line persisting a cancelled suspension batch. */
    public static String suspensionCancelLine(SuspensionBatch batch) {
        return suspensionLine("suspension-cancel", batch);
    }

    /** Builds an atomic {@code run-cancel} line persisting cancellation intent, state, and closed suspensions. */
    public static String runCancelLine(
            SessionSnapshot snapshot,
            StoredRun run,
            boolean clearCheckpoint,
            List<SuspensionBatch> suspensions,
            List<JournalEvent> journalEvents) {
        JsonObject.Builder b = JsonObject.builder()
                .put("kind", "run-cancel")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .put("run", StoreRecordCodec.runToJson(run))
                .put("clearCheckpoint", clearCheckpoint);
        putList(b, "suspensions", suspensions, StoreRecordCodec::suspensionBatchToJson);
        putList(b, "journalEvents", journalEvents, StoreRecordCodec::journalEventToJson);
        return toJson(b.build());
    }

    /** Builds a {@code run-command} line persisting a newly enqueued durable command. */
    public static String runCommandLine(RunCommand command) {
        JsonObject.Builder b = JsonObject.builder()
                .put("kind", "run-command")
                .put("commandId", command.commandId())
                .put("runKey", StoreRecordCodec.runKeyToJson(command.runKey()))
                .put("commandKind", command.kind().name())
                .put("operationKey", command.operationKey())
                .put("createdAtMs", command.createdAt().toEpochMilli());
        if (command.payload() != null) {
            b.put("payload", MessageCodec.toJson(command.payload()));
        }
        putIfPresent(b, "actor", command.actor());
        putIfPresent(b, "reason", command.reason());
        if (command.consumedAt() != null) {
            b.put("consumedAtMs", command.consumedAt().toEpochMilli());
        }
        return toJson(b.build());
    }

    /** Builds a {@code run-command-consumed} line marking commands consumed under a fence. */
    public static String runCommandsConsumedLine(String runId, List<String> commandIds, Instant consumedAt) {
        JsonObject.Builder b = JsonObject.builder()
                .put("kind", "run-command-consumed")
                .put("runId", runId)
                .put("consumedAtMs", consumedAt.toEpochMilli());
        if (commandIds.isEmpty()) {
            b.put("commandIds", JsonArray.of(List.of()));
        } else {
            putList(b, "commandIds", commandIds, JsonString::new);
        }
        return toJson(b.build());
    }

    /** Decodes a {@link RunCommand} from a {@code run-command} JSONL record. */
    public static RunCommand decodeRunCommand(JsonObject object) {
        RunKey runKey = StoreRecordCodec.runKeyFromJson(object.get("runKey"));
        RunCommandKind kind = RunCommandKind.valueOf(requiredString(object, "commandKind"));
        JsonValue payloadValue = object.get("payload");
        UserMessage payload = null;
        if (payloadValue != null && !(payloadValue instanceof JsonNull)) {
            Message decoded = MessageCodec.fromJson(payloadValue);
            if (!(decoded instanceof UserMessage user)) {
                throw JaException.protocolError("run-command payload must be a UserMessage");
            }
            payload = user;
        }
        Long consumedAtMs = optionalLong(object, "consumedAtMs");
        return new RunCommand(
                requiredString(object, "commandId"),
                runKey,
                kind,
                requiredString(object, "operationKey"),
                payload,
                optionalString(object, "actor"),
                optionalString(object, "reason"),
                Instant.ofEpochMilli(requiredLong(object, "createdAtMs")),
                consumedAtMs == null ? null : Instant.ofEpochMilli(consumedAtMs));
    }

    /** Decodes a required {@code commandIds} string array from a consumed-command log line. */
    public static List<String> requiredStringList(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonArray array)) {
            throw JaException.protocolError("Expected array field: " + name);
        }
        List<String> result = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            if (!(item instanceof JsonString string)) {
                throw JaException.protocolError("Expected string element in array: " + name);
            }
            result.add(string.value());
        }
        return List.copyOf(result);
    }

    /** Decodes an optional string array field, returning an empty list when absent or null. */
    public static List<String> optionalStringList(JsonObject object, String name) {
        JsonValue value = object.get(name);
        return (value == null || value instanceof JsonNull) ? List.of() : requiredStringList(object, name);
    }

    /** Reads a required exact long field from a parsed JSONL object. */
    public static long requiredLong(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonNumber number)) {
            throw JaException.protocolError("Expected integer field: " + name);
        }
        return number.value().longValueExact();
    }

    /** Reads an optional nullable long field from a parsed JSONL object. */
    public static Long optionalLong(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (!(value instanceof JsonNumber number)) {
            throw JaException.protocolError("Expected nullable integer field: " + name);
        }
        return number.value().longValueExact();
    }

    /** Reads a required string field from a parsed JSONL object. */
    public static String requiredString(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonString string)) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return string.value();
    }

    /** Reads an optional nullable string field from a parsed JSONL object. */
    public static String optionalString(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (!(value instanceof JsonString string)) {
            throw JaException.protocolError("Expected nullable string field: " + name);
        }
        return string.value();
    }

    /** Reads an optional boolean field defaulting to {@code false} when absent. */
    public static boolean optionalBoolean(JsonObject object, String name) {
        return Boolean.TRUE.equals(object.getBoolean(name));
    }

    /** Decodes an optional {@code entries} array from a log record. */
    public static List<SessionEntry> optionalEntries(JsonObject object) {
        return optionalList(object, "entries", StoreRecordCodec::sessionEntryFromJson);
    }

    /** Decodes an optional {@code attachments} metadata array from a log record. */
    public static List<AttachmentRef> optionalAttachments(JsonObject object) {
        return optionalList(object, "attachments", StoreRecordCodec::attachmentRefFromJson);
    }

    /** Decodes an optional {@code intents} array from a log record. */
    public static List<ToolIntent> optionalIntents(JsonObject object) {
        return optionalList(object, "intents", StoreRecordCodec::toolIntentFromJson);
    }

    /** Decodes an optional {@code suspensions} array from a log record. */
    public static List<SuspensionBatch> optionalSuspensions(JsonObject object) {
        return optionalList(object, "suspensions", StoreRecordCodec::suspensionBatchFromJson);
    }

    /** Decodes an optional {@code journalEvents} array from a log record. */
    public static List<JournalEvent> optionalJournalEvents(JsonObject object) {
        return optionalList(object, "journalEvents", StoreRecordCodec::journalEventFromJson);
    }

    /**
     * Replays a sequence of validated JSONL lines into a fresh {@link SessionState}.
     *
     * <p>Backends with clean transactional WAL storage (such as JDBC) call this directly; backends
     * supporting truncated-tail recovery (such as JSONL) parse each line first and pass parsed
     * objects to {@link #replayLine(SessionState, JsonObject, String, Clock)}.
     */
    public static SessionState replayLines(List<String> lines, String source, Clock clock) {
        Objects.requireNonNull(lines, "lines");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(clock, "clock");
        SessionState state = null;
        for (String line : lines) {
            if (line == null || line.isBlank()) {
                continue;
            }
            state = replayLine(state, parseLine(line), source, clock);
        }
        return state;
    }

    /**
     * Replays one already-parsed JSONL record into {@code state}, creating the aggregate on the
     * initial {@code session} header record.
     */
    public static SessionState replayLine(
            SessionState state, JsonObject object, String source, Clock clock) {
        Objects.requireNonNull(object, "object");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(clock, "clock");
        String kind = requiredString(object, "kind");
        if ("session".equals(kind)) {
            if (state != null) {
                throw JaException.protocolError("Duplicate session header in " + source);
            }
            return new SessionState(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")), clock);
        }
        if (state == null) {
            throw JaException.protocolError("Missing session header in " + source);
        }
        switch (kind) {
            case "snapshot" ->
                    state.replaySnapshot(StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")));
            case "entries" -> state.replayEntries(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                    optionalEntries(object),
                    optionalAttachments(object));
            case "run-start" -> state.replayRunStart(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                    optionalEntries(object),
                    optionalAttachments(object),
                    requiredString(object, "operationKey"),
                    requiredString(object, "requestFingerprint"),
                    StoreRecordCodec.runFromJson(object.get("run")),
                    StoreRecordCodec.runCheckpointFromJson(object.get("checkpoint")),
                    optionalJournalEvents(object));
            case "run-claim" -> state.replayRunLease(StoreRecordCodec.runFromJson(object.get("run")));
            case "run-renew" -> replayRunRenew(state, object, source);
            case "run-commit" -> replayRunCommit(state, object);
            case "suspension-submit", "suspension-cancel" ->
                    state.replaySuspensionSubmit(StoreRecordCodec.suspensionBatchFromJson(object.get("suspension")));
            case "run-cancel" -> state.replayRunCancel(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                    StoreRecordCodec.runFromJson(object.get("run")),
                    optionalBoolean(object, "clearCheckpoint"),
                    optionalSuspensions(object),
                    optionalJournalEvents(object));
            case "run-command" -> state.replayRunCommand(decodeRunCommand(object));
            case "run-command-consumed" -> state.replayCommandsConsumed(
                    requiredString(object, "runId"),
                    requiredStringList(object, "commandIds"),
                    Instant.ofEpochMilli(requiredLong(object, "consumedAtMs")));
            default -> throw JaException.protocolError("Unknown JSONL record kind: " + kind);
        }
        return state;
    }

    private static void replayRunRenew(SessionState current, JsonObject object, String source) {
        JsonValue fullRun = object.get("run");
        if (fullRun != null && !(fullRun instanceof JsonNull)) {
            current.replayRunLease(StoreRecordCodec.runFromJson(fullRun));
            return;
        }
        String runId = requiredString(object, "runId");
        StoredRun existing = current.findRun(runId)
                .orElseThrow(() -> JaException.protocolError(
                        "Unknown run '" + runId + "' in run-renew record of " + source));
        JsonValue fenceValue = object.get("fence");
        ExecutionFence fence = (fenceValue == null || fenceValue instanceof JsonNull)
                ? null
                : StoreRecordCodec.executionFenceFromJson(fenceValue);
        Instant updatedAt = Instant.parse(requiredString(object, "updatedAt"));
        current.replayRunLease(new StoredRun(
                existing.key(), existing.state(), existing.phase(), existing.revision(), fence,
                existing.firstEntryId(), existing.finalEntryId(), existing.profile(),
                existing.accounting(), existing.outputContractId(),
                existing.outputContractFingerprint(), existing.parentSessionId(),
                existing.parentRunId(), existing.subrunDepth(), existing.errorCode(),
                existing.errorMessage(), existing.terminalResultJson(), existing.createdAt(),
                updatedAt, existing.completedAt(), existing.cancellation()));
    }

    private static void replayRunCommit(SessionState current, JsonObject object) {
        JsonValue checkpointValue = object.get("checkpoint");
        RunCheckpoint checkpoint = (checkpointValue == null || checkpointValue instanceof JsonNull)
                ? null
                : StoreRecordCodec.runCheckpointFromJson(checkpointValue);
        StoredRun loggedRun = StoreRecordCodec.runFromJson(object.get("run"));
        current.replayRunCommit(
                StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                optionalEntries(object),
                optionalAttachments(object),
                loggedRun,
                checkpoint,
                optionalBoolean(object, "clearCheckpoint"),
                optionalIntents(object),
                optionalSuspensions(object),
                optionalJournalEvents(object),
                optionalString(object, "resolutionOperationKey"),
                optionalString(object, "resolutionFingerprint"));
        List<String> consumedCommandIds = optionalStringList(object, "consumedCommandIds");
        if (!consumedCommandIds.isEmpty()) {
            long consumedAtMs = requiredLong(object, "consumedAtMs");
            current.replayCommandsConsumed(
                    loggedRun.runId(), consumedCommandIds, Instant.ofEpochMilli(consumedAtMs));
        }
    }

    private static String headerLine(String kind, SessionSnapshot snapshot) {
        return toJson(JsonObject.builder()
                .put("kind", kind)
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .build());
    }

    private static String suspensionLine(String kind, SuspensionBatch batch) {
        return toJson(JsonObject.builder()
                .put("kind", kind)
                .put("suspension", StoreRecordCodec.suspensionBatchToJson(batch))
                .build());
    }

    private static void putIfPresent(JsonObject.Builder builder, String field, String value) {
        if (value != null) {
            builder.put(field, value);
        }
    }

    /** Appends an encoded JSON array only when {@code items} is non-empty to keep records compact. */
    private static <T> void putList(
            JsonObject.Builder builder, String field, List<T> items, Function<T, JsonValue> encoder) {
        if (items == null || items.isEmpty()) {
            return;
        }
        List<JsonValue> encoded = new ArrayList<>(items.size());
        for (T item : items) {
            encoded.add(encoder.apply(item));
        }
        builder.put(field, JsonArray.of(encoded));
    }

    private static <T> List<T> optionalList(
            JsonObject object, String field, Function<JsonValue, T> decoder) {
        JsonValue value = object.get(field);
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError(field + " must be an array");
        }
        List<T> result = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            result.add(decoder.apply(item));
        }
        return List.copyOf(result);
    }
}
