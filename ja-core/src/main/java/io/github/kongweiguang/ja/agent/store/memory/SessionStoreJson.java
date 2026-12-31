/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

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

    /** Prevents instantiation of this stateless wire utility. */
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
        return toJson(JsonObject.builder()
                .put("kind", "session")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .build());
    }

    /** Builds a {@code snapshot} header mutation line (branch, metadata update, or archive). */
    public static String snapshotLine(SessionSnapshot snapshot) {
        return toJson(JsonObject.builder()
                .put("kind", "snapshot")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .build());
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
        JsonObject.Builder builder = JsonObject.builder()
                .put("kind", "run-start")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .put("operationKey", operationKey)
                .put("requestFingerprint", requestFingerprint)
                .put("run", StoreRecordCodec.runToJson(run))
                .put("checkpoint", StoreRecordCodec.runCheckpointToJson(checkpoint));
        putEntries(builder, entries);
        putAttachments(builder, attachments);
        putJournalEvents(builder, journalEvents);
        return toJson(builder.build());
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
        JsonObject.Builder builder = JsonObject.builder()
                .put("kind", "run-commit")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .put("run", StoreRecordCodec.runToJson(run))
                .put("clearCheckpoint", clearCheckpoint);
        if (checkpoint != null) {
            builder.put("checkpoint", StoreRecordCodec.runCheckpointToJson(checkpoint));
        }
        if (resolutionOperationKey != null) {
            builder.put("resolutionOperationKey", resolutionOperationKey);
        }
        if (resolutionFingerprint != null) {
            builder.put("resolutionFingerprint", resolutionFingerprint);
        }
        if (consumedCommandIds != null && !consumedCommandIds.isEmpty()) {
            List<JsonValue> ids = new ArrayList<>(consumedCommandIds.size());
            for (String commandId : consumedCommandIds) {
                ids.add(new JsonString(commandId));
            }
            builder.put("consumedCommandIds", JsonArray.of(ids));
            builder.put("consumedAtMs", Objects.requireNonNull(consumedAt, "consumedAt").toEpochMilli());
        }
        putEntries(builder, entries);
        putAttachments(builder, attachments);
        putIntents(builder, intents);
        putSuspensions(builder, suspensions);
        putJournalEvents(builder, journalEvents);
        return toJson(builder.build());
    }

    /** Builds a {@code suspension-submit} line persisting the updated suspension batch. */
    public static String suspensionSubmitLine(SuspensionBatch batch) {
        return toJson(JsonObject.builder()
                .put("kind", "suspension-submit")
                .put("suspension", StoreRecordCodec.suspensionBatchToJson(batch))
                .build());
    }

    /** Builds a {@code suspension-cancel} line persisting a cancelled suspension batch. */
    public static String suspensionCancelLine(SuspensionBatch batch) {
        return toJson(JsonObject.builder()
                .put("kind", "suspension-cancel")
                .put("suspension", StoreRecordCodec.suspensionBatchToJson(batch))
                .build());
    }

    /** Builds an atomic {@code run-cancel} line persisting cancellation intent, state, and closed suspensions. */
    public static String runCancelLine(
            SessionSnapshot snapshot,
            StoredRun run,
            boolean clearCheckpoint,
            List<SuspensionBatch> suspensions,
            List<JournalEvent> journalEvents) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("kind", "run-cancel")
                .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(snapshot))
                .put("run", StoreRecordCodec.runToJson(run))
                .put("clearCheckpoint", clearCheckpoint);
        putSuspensions(builder, suspensions);
        putJournalEvents(builder, journalEvents);
        return toJson(builder.build());
    }

    /** Builds a {@code run-command} line persisting a newly enqueued durable command. */
    public static String runCommandLine(RunCommand command) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("kind", "run-command")
                .put("commandId", command.commandId())
                .put("runKey", StoreRecordCodec.runKeyToJson(command.runKey()))
                .put("commandKind", command.kind().name())
                .put("operationKey", command.operationKey())
                .put("createdAtMs", command.createdAt().toEpochMilli());
        if (command.payload() != null) {
            builder.put("payload", MessageCodec.toJson(command.payload()));
        }
        if (command.actor() != null) {
            builder.put("actor", command.actor());
        }
        if (command.reason() != null) {
            builder.put("reason", command.reason());
        }
        if (command.consumedAt() != null) {
            builder.put("consumedAtMs", command.consumedAt().toEpochMilli());
        }
        return toJson(builder.build());
    }

    /** Builds a {@code run-command-consumed} line marking commands consumed under a fence. */
    public static String runCommandsConsumedLine(String runId, List<String> commandIds, Instant consumedAt) {
        List<JsonValue> ids = new ArrayList<>(commandIds.size());
        for (String commandId : commandIds) {
            ids.add(new JsonString(commandId));
        }
        return toJson(JsonObject.builder()
                .put("kind", "run-command-consumed")
                .put("runId", runId)
                .put("commandIds", JsonArray.of(ids))
                .put("consumedAtMs", consumedAt.toEpochMilli())
                .build());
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
        Instant createdAt = Instant.ofEpochMilli(requiredLong(object, "createdAtMs"));
        Long consumedAtMs = optionalLong(object, "consumedAtMs");
        return new RunCommand(
                requiredString(object, "commandId"),
                runKey,
                kind,
                requiredString(object, "operationKey"),
                payload,
                optionalString(object, "actor"),
                optionalString(object, "reason"),
                createdAt,
                consumedAtMs == null ? null : Instant.ofEpochMilli(consumedAtMs));
    }

    /** Decodes a required {@code commandIds} string array from a consumed-command log line. */
    public static List<String> requiredStringList(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (!(value instanceof JsonArray array)) {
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
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        return requiredStringList(object, name);
    }

    /** Reads a required exact long field from a parsed JSONL object. */
    public static long requiredLong(JsonObject object, String name) {
        JsonValue value = object.get(name);
        if (!(value instanceof JsonNumber number)) {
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
        JsonValue value = object.get(name);
        if (!(value instanceof JsonString string)) {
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
        Boolean value = object.getBoolean(name);
        return value != null && value;
    }

    /** Decodes an optional {@code entries} array from a log record. */
    public static List<SessionEntry> optionalEntries(JsonObject object) {
        JsonValue value = object.get("entries");
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError("entries must be an array");
        }
        List<SessionEntry> entries = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            entries.add(StoreRecordCodec.sessionEntryFromJson(item));
        }
        return List.copyOf(entries);
    }

    /** Decodes an optional {@code attachments} metadata array from a log record. */
    public static List<AttachmentRef> optionalAttachments(JsonObject object) {
        JsonValue value = object.get("attachments");
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError("attachments must be an array");
        }
        List<AttachmentRef> refs = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            refs.add(StoreRecordCodec.attachmentRefFromJson(item));
        }
        return List.copyOf(refs);
    }

    /** Decodes an optional {@code intents} array from a log record. */
    public static List<ToolIntent> optionalIntents(JsonObject object) {
        JsonValue value = object.get("intents");
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError("intents must be an array");
        }
        List<ToolIntent> intents = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            intents.add(StoreRecordCodec.toolIntentFromJson(item));
        }
        return List.copyOf(intents);
    }

    /** Decodes an optional {@code suspensions} array from a log record. */
    public static List<SuspensionBatch> optionalSuspensions(JsonObject object) {
        JsonValue value = object.get("suspensions");
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError("suspensions must be an array");
        }
        List<SuspensionBatch> batches = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            batches.add(StoreRecordCodec.suspensionBatchFromJson(item));
        }
        return List.copyOf(batches);
    }

    /** Decodes an optional {@code journalEvents} array from a log record. */
    public static List<JournalEvent> optionalJournalEvents(JsonObject object) {
        JsonValue value = object.get("journalEvents");
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.protocolError("journalEvents must be an array");
        }
        List<JournalEvent> events = new ArrayList<>(array.values().size());
        for (JsonValue item : array.values()) {
            events.add(StoreRecordCodec.journalEventFromJson(item));
        }
        return List.copyOf(events);
    }

    /** Appends an {@code entries} array only when non-empty. */
    private static void putEntries(JsonObject.Builder builder, List<SessionEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        List<JsonValue> encoded = new ArrayList<>(entries.size());
        for (SessionEntry entry : entries) {
            encoded.add(StoreRecordCodec.sessionEntryToJson(entry));
        }
        builder.put("entries", JsonArray.of(encoded));
    }

    /** Appends an {@code attachments} array only when non-empty. */
    private static void putAttachments(JsonObject.Builder builder, List<AttachmentRef> attachments) {
        if (attachments == null || attachments.isEmpty()) {
            return;
        }
        List<JsonValue> encoded = new ArrayList<>(attachments.size());
        for (AttachmentRef ref : attachments) {
            encoded.add(StoreRecordCodec.attachmentRefToJson(ref));
        }
        builder.put("attachments", JsonArray.of(encoded));
    }

    /** Appends an {@code intents} array only when non-empty. */
    private static void putIntents(JsonObject.Builder builder, List<ToolIntent> intents) {
        if (intents == null || intents.isEmpty()) {
            return;
        }
        List<JsonValue> encoded = new ArrayList<>(intents.size());
        for (ToolIntent intent : intents) {
            encoded.add(StoreRecordCodec.toolIntentToJson(intent));
        }
        builder.put("intents", JsonArray.of(encoded));
    }

    /** Appends a {@code suspensions} array only when non-empty. */
    private static void putSuspensions(JsonObject.Builder builder, List<SuspensionBatch> suspensions) {
        if (suspensions == null || suspensions.isEmpty()) {
            return;
        }
        List<JsonValue> encoded = new ArrayList<>(suspensions.size());
        for (SuspensionBatch batch : suspensions) {
            encoded.add(StoreRecordCodec.suspensionBatchToJson(batch));
        }
        builder.put("suspensions", JsonArray.of(encoded));
    }

    /** Appends a {@code journalEvents} array only when non-empty. */
    private static void putJournalEvents(JsonObject.Builder builder, List<JournalEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        List<JsonValue> encoded = new ArrayList<>(events.size());
        for (JournalEvent event : events) {
            encoded.add(StoreRecordCodec.journalEventToJson(event));
        }
        builder.put("journalEvents", JsonArray.of(encoded));
    }
}
