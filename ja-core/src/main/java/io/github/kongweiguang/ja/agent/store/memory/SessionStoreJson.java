/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import io.github.kongweiguang.ja.agent.store.codec.JaDomainJackson;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * JSONL wire serializer for Ja 1.0 session WAL records, encoding directly through
 * {@link JaDomainJackson} without allocating intermediate map trees on the hot write path.
 *
 * @author kongweiguang
 */
public final class SessionStoreJson {
    private static final JsonCodec CODEC = JacksonJsonCodec.shared();

    private SessionStoreJson() {
    }

    /** Serializes a single JSON object into one JSONL line. */
    public static String toJson(Map<String, Object> object) {
        return CODEC.toJson(Objects.requireNonNull(object, "object"));
    }

    /** Parses one JSONL line at the filesystem trust boundary. */
    public static Map<String, Object> parseLine(String line) {
        return CODEC.parseObject(Objects.requireNonNull(line, "line"));
    }

    /** Builds a {@code session} header creation line. */
    public static String sessionLine(SessionSnapshot snapshot) {
        return headerLine("session", snapshot);
    }

    /** Builds a {@code snapshot} header mutation line. */
    public static String snapshotLine(SessionSnapshot snapshot) {
        return headerLine("snapshot", snapshot);
    }

    /** Builds an {@code entries} batch line persisting seeded entries and optional attachment refs. */
    public static String entriesLine(
            SessionSnapshot snapshot, List<SessionEntry> entries, List<AttachmentRef> attachments) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "entries");
        node.set("snapshot", JaDomainJackson.valueToTree(snapshot));
        putArrayIfNonEmpty(node, "entries", entries);
        putAttachmentRefsIfNonEmpty(node, attachments);
        return writeNode(node);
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
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "run-start");
        node.set("snapshot", JaDomainJackson.valueToTree(snapshot));
        node.put("operationKey", operationKey);
        node.put("requestFingerprint", requestFingerprint);
        node.set("run", JaDomainJackson.valueToTree(run));
        node.set("checkpoint", JaDomainJackson.valueToTree(checkpoint));
        putArrayIfNonEmpty(node, "entries", entries);
        putAttachmentRefsIfNonEmpty(node, attachments);
        putArrayIfNonEmpty(node, "journalEvents", journalEvents);
        return writeNode(node);
    }

    /** Builds a {@code run-lease} line persisting claim or legacy full-run renew updates. */
    public static String runLeaseLine(String kind, StoredRun run) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", kind);
        node.set("run", JaDomainJackson.valueToTree(run));
        return writeNode(node);
    }

    /** Builds a compact {@code run-renew} line omitting the immutable {@code RunProfileSnapshot}. */
    public static String runRenewLine(StoredRun run) {
        Objects.requireNonNull(run, "run");
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "run-renew");
        node.put("runId", run.runId());
        if (run.fence() == null) {
            node.putNull("fence");
        } else {
            node.set("fence", JaDomainJackson.valueToTree(run.fence()));
        }
        node.put("updatedAt", run.updatedAt().toString());
        return writeNode(node);
    }

    /** Builds an atomic {@code run-commit} line capturing any {@code RunCommit} delta. */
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
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "run-commit");
        node.set("snapshot", JaDomainJackson.valueToTree(snapshot));
        node.set("run", JaDomainJackson.valueToTree(run));
        node.put("clearCheckpoint", clearCheckpoint);
        if (checkpoint != null) {
            node.set("checkpoint", JaDomainJackson.valueToTree(checkpoint));
        }
        if (resolutionOperationKey != null) {
            node.put("resolutionOperationKey", resolutionOperationKey);
        }
        if (resolutionFingerprint != null) {
            node.put("resolutionFingerprint", resolutionFingerprint);
        }
        if (consumedCommandIds != null && !consumedCommandIds.isEmpty()) {
            ArrayNode ids = node.putArray("consumedCommandIds");
            consumedCommandIds.forEach(ids::add);
            node.put("consumedAtMs", Objects.requireNonNull(consumedAt, "consumedAt").toEpochMilli());
        }
        putArrayIfNonEmpty(node, "entries", entries);
        putAttachmentRefsIfNonEmpty(node, attachments);
        putArrayIfNonEmpty(node, "intents", intents);
        putArrayIfNonEmpty(node, "suspensions", suspensions);
        putArrayIfNonEmpty(node, "journalEvents", journalEvents);
        return writeNode(node);
    }

    /** Builds a {@code suspension-submit} line persisting the updated suspension batch. */
    public static String suspensionSubmitLine(SuspensionBatch batch) {
        return suspensionLine("suspension-submit", batch);
    }

    /** Builds a {@code suspension-cancel} line persisting a cancelled suspension batch. */
    public static String suspensionCancelLine(SuspensionBatch batch) {
        return suspensionLine("suspension-cancel", batch);
    }

    /** Builds an atomic {@code run-cancel} line persisting cancellation intent and closed suspensions. */
    public static String runCancelLine(
            SessionSnapshot snapshot,
            StoredRun run,
            boolean clearCheckpoint,
            List<SuspensionBatch> suspensions,
            List<JournalEvent> journalEvents) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "run-cancel");
        node.set("snapshot", JaDomainJackson.valueToTree(snapshot));
        node.set("run", JaDomainJackson.valueToTree(run));
        node.put("clearCheckpoint", clearCheckpoint);
        putArrayIfNonEmpty(node, "suspensions", suspensions);
        putArrayIfNonEmpty(node, "journalEvents", journalEvents);
        return writeNode(node);
    }

    /** Builds a {@code run-command} line persisting a newly enqueued durable command. */
    public static String runCommandLine(RunCommand command) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "run-command");
        node.put("commandId", command.commandId());
        node.set("runKey", JaDomainJackson.valueToTree(command.runKey()));
        node.put("commandKind", command.kind().name());
        node.put("operationKey", command.operationKey());
        node.put("createdAtMs", command.createdAt().toEpochMilli());
        if (command.payload() != null) {
            node.set("payload", JaDomainJackson.valueToTree(command.payload()));
        }
        if (command.actor() != null) {
            node.put("actor", command.actor());
        }
        if (command.reason() != null) {
            node.put("reason", command.reason());
        }
        if (command.consumedAt() != null) {
            node.put("consumedAtMs", command.consumedAt().toEpochMilli());
        }
        return writeNode(node);
    }

    /** Builds a {@code run-command-consumed} line marking commands consumed under a fence. */
    public static String runCommandsConsumedLine(String runId, List<String> commandIds, Instant consumedAt) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "run-command-consumed");
        node.put("runId", runId);
        node.put("consumedAtMs", consumedAt.toEpochMilli());
        ArrayNode ids = node.putArray("commandIds");
        commandIds.forEach(ids::add);
        return writeNode(node);
    }

    /** Decodes a {@link RunCommand} from a {@code run-command} JSONL record. */
    public static RunCommand decodeRunCommand(Map<String, Object> object) {
        RunKey runKey = StoreRecordCodec.runKeyFromJson(object.get("runKey"));
        RunCommandKind kind = RunCommandKind.valueOf(requiredString(object, "commandKind"));
        Object payloadValue = object.get("payload");
        UserMessage payload = null;
        if (payloadValue != null) {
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

    /** Decodes a required string array from a JSONL record. */
    public static List<String> requiredStringList(Map<String, Object> object, String name) {
        if (!(object.get(name) instanceof List<?> list)) {
            throw JaException.protocolError("Expected array field: " + name);
        }
        List<String> result = new ArrayList<>(list.size());
        for (Object item : list) {
            if (!(item instanceof String string)) {
                throw JaException.protocolError("Expected string element in array: " + name);
            }
            result.add(string);
        }
        return List.copyOf(result);
    }

    /** Decodes an optional string array field, returning an empty list when absent or null. */
    public static List<String> optionalStringList(Map<String, Object> object, String name) {
        Object value = object.get(name);
        return value == null ? List.of() : requiredStringList(object, name);
    }

    /** Reads a required exact long field from a parsed JSONL object. */
    public static long requiredLong(Map<String, Object> object, String name) {
        Object value = object.get(name);
        if (value instanceof Long l) {
            return l;
        }
        if (!(value instanceof Number number)) {
            throw JaException.protocolError("Expected integer field: " + name);
        }
        try {
            return JsonMaps.toBigDecimal(number).longValueExact();
        } catch (ArithmeticException | JaException error) {
            throw JaException.protocolError("Expected exact long field: " + name, error);
        }
    }

    /** Reads an optional nullable long field from a parsed JSONL object. */
    public static Long optionalLong(Map<String, Object> object, String name) {
        Object value = object.get(name);
        if (value == null) {
            return null;
        }
        if (value instanceof Long l) {
            return l;
        }
        if (!(value instanceof Number number)) {
            throw JaException.protocolError("Expected nullable integer field: " + name);
        }
        try {
            return JsonMaps.toBigDecimal(number).longValueExact();
        } catch (ArithmeticException | JaException error) {
            throw JaException.protocolError("Expected exact nullable long field: " + name, error);
        }
    }

    /** Reads a required string field from a parsed JSONL object. */
    public static String requiredString(Map<String, Object> object, String name) {
        if (!(object.get(name) instanceof String string)) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return string;
    }

    /** Reads an optional nullable string field from a parsed JSONL object. */
    public static String optionalString(Map<String, Object> object, String name) {
        Object value = object.get(name);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String string)) {
            throw JaException.protocolError("Expected nullable string field: " + name);
        }
        return string;
    }

    /** Reads an optional boolean field defaulting to {@code false} when absent. */
    public static boolean optionalBoolean(Map<String, Object> object, String name) {
        Object value = object.get(name);
        if (value == null) {
            return false;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        throw JaException.protocolError("Expected nullable boolean field: " + name);
    }

    /** Decodes an optional {@code entries} array from a log record. */
    public static List<SessionEntry> optionalEntries(Map<String, Object> object) {
        return optionalList(object, "entries", StoreRecordCodec::sessionEntryFromJson);
    }

    /** Decodes an optional {@code attachments} metadata array from a log record. */
    public static List<AttachmentRef> optionalAttachments(Map<String, Object> object) {
        return optionalList(object, "attachments", StoreRecordCodec::attachmentRefFromJson);
    }

    /** Decodes an optional {@code intents} array from a log record. */
    public static List<ToolIntent> optionalIntents(Map<String, Object> object) {
        return optionalList(object, "intents", StoreRecordCodec::toolIntentFromJson);
    }

    /** Decodes an optional {@code suspensions} array from a log record. */
    public static List<SuspensionBatch> optionalSuspensions(Map<String, Object> object) {
        return optionalList(object, "suspensions", StoreRecordCodec::suspensionBatchFromJson);
    }

    /** Decodes an optional {@code journalEvents} array from a log record. */
    public static List<JournalEvent> optionalJournalEvents(Map<String, Object> object) {
        return optionalList(object, "journalEvents", StoreRecordCodec::journalEventFromJson);
    }

    /** Replays a sequence of validated JSONL lines directly through Jackson into a fresh {@link SessionState}. */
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

    /** Replays one already-parsed JSONL record into {@code state}. */
    public static SessionState replayLine(
            SessionState state, Map<String, Object> object, String source, Clock clock) {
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

    private static void replayRunRenew(SessionState current, Map<String, Object> object, String source) {
        Object fullRun = object.get("run");
        if (fullRun != null) {
            current.replayRunLease(StoreRecordCodec.runFromJson(fullRun));
            return;
        }
        String runId = requiredString(object, "runId");
        StoredRun existing = current.findRun(runId)
                .orElseThrow(() -> JaException.protocolError(
                        "Unknown run '" + runId + "' in run-renew record of " + source));
        Object fenceValue = object.get("fence");
        ExecutionFence fence = fenceValue == null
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

    private static void replayRunCommit(SessionState current, Map<String, Object> object) {
        Object checkpointValue = object.get("checkpoint");
        RunCheckpoint checkpoint = checkpointValue == null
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
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", kind);
        node.set("snapshot", JaDomainJackson.valueToTree(snapshot));
        return writeNode(node);
    }

    private static String suspensionLine(String kind, SuspensionBatch batch) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", kind);
        node.set("suspension", JaDomainJackson.valueToTree(batch));
        return writeNode(node);
    }

    private static void putArrayIfNonEmpty(ObjectNode node, String field, List<?> items) {
        if (items == null || items.isEmpty()) {
            return;
        }
        ArrayNode array = node.putArray(field);
        for (Object item : items) {
            array.add(JaDomainJackson.valueToTree(item));
        }
    }

    private static void putAttachmentRefsIfNonEmpty(ObjectNode node, List<AttachmentRef> refs) {
        if (refs == null || refs.isEmpty()) {
            return;
        }
        ArrayNode array = node.putArray("attachments");
        for (AttachmentRef ref : refs) {
            ObjectNode refNode = array.addObject();
            refNode.put("type", "attachment");
            refNode.put("attachmentId", ref.attachmentId());
            refNode.put("modality", ref.modality().name());
            refNode.put("mimeType", ref.mimeType());
            if (ref.fileName() == null) {
                refNode.putNull("fileName");
            } else {
                refNode.put("fileName", ref.fileName());
            }
            refNode.put("sizeBytes", ref.sizeBytes());
            refNode.put("sha256", ref.sha256());
        }
    }

    private static String writeNode(ObjectNode node) {
        return JaDomainJackson.toJsonString(node);
    }

    private static <T> List<T> optionalList(
            Map<String, Object> object, String field, Function<Object, T> decoder) {
        Object value = object.get(field);
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> list)) {
            throw JaException.protocolError(field + " must be an array");
        }
        List<T> result = new ArrayList<>(list.size());
        for (Object item : list) {
            result.add(decoder.apply(item));
        }
        return List.copyOf(result);
    }
}
