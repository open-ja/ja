/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import com.fasterxml.jackson.databind.JsonNode;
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

    /**
     * Parses one JSONL line directly into a Jackson {@link ObjectNode} (rejecting trailing tokens)
     * so replay bypasses intermediate {@code Map} and {@code toExactNode} allocations.
     */
    public static ObjectNode parseLineNode(String line) {
        return JaDomainJackson.readObjectNode(Objects.requireNonNull(line, "line"));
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

    /** Builds a {@code run-claim} line persisting ownership claims. */
    public static String runLeaseLine(String kind, StoredRun run) {
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", kind);
        node.set("run", JaDomainJackson.valueToTree(run));
        return writeNode(node);
    }

    /**
     * Builds a canonical {@code state-checkpoint} line capturing the full live {@link SessionState}
     * so physical WAL compaction discards superseded heartbeats, cleared checkpoints, and
     * intermediate run revisions without losing tree history, idempotency, or journal cursors.
     */
    public static String stateCheckpointLine(SessionState state) {
        Objects.requireNonNull(state, "state");
        ObjectNode node = JaDomainJackson.createObjectNode();
        node.put("kind", "state-checkpoint");
        node.set("snapshot", JaDomainJackson.valueToTree(state.snapshot()));
        putArrayIfNonEmpty(node, "entries", state.entries());
        putAttachmentRefsIfNonEmpty(node, state.attachmentRefsList());
        Map<String, SessionState.OperationBinding> operations = state.operationsSnapshot();
        if (!operations.isEmpty()) {
            ArrayNode opArray = node.putArray("operations");
            operations.forEach((opKey, binding) -> {
                ObjectNode item = opArray.addObject();
                item.put("operationKey", opKey);
                item.put("requestFingerprint", binding.requestFingerprint());
                item.put("runId", binding.runId());
            });
        }
        List<SessionRunState.StoredResolution> resolutions = state.resolutionsSnapshot();
        if (!resolutions.isEmpty()) {
            ArrayNode resArray = node.putArray("resolutions");
            for (SessionRunState.StoredResolution res : resolutions) {
                ObjectNode item = resArray.addObject();
                item.put("operationKey", res.operationKey());
                item.put("fingerprint", res.fingerprint());
                item.put("runId", res.runId());
            }
        }
        putArrayIfNonEmpty(node, "runs", state.runs());
        Map<String, RunCheckpoint> checkpoints = state.checkpointsSnapshot();
        if (!checkpoints.isEmpty()) {
            ObjectNode cpObject = node.putObject("checkpoints");
            checkpoints.forEach((runId, cp) -> cpObject.set(runId, JaDomainJackson.valueToTree(cp)));
        }
        putArrayIfNonEmpty(node, "intents", state.allIntentsSnapshot());
        putArrayIfNonEmpty(node, "suspensions", state.allSuspensionsSnapshot());
        List<RunCommand> commands = state.allCommandsSnapshot();
        if (!commands.isEmpty()) {
            ArrayNode cmdArray = node.putArray("commands");
            for (RunCommand command : commands) {
                cmdArray.add(encodeRunCommandNode(command));
            }
        }
        Map<String, List<JournalEvent>> journal = state.journalSnapshot();
        if (!journal.isEmpty()) {
            ObjectNode journalObject = node.putObject("journal");
            journal.forEach((runId, events) -> {
                if (!events.isEmpty()) {
                    ArrayNode eventArray = journalObject.putArray(runId);
                    for (JournalEvent event : events) {
                        eventArray.add(JaDomainJackson.valueToTree(event));
                    }
                }
            });
        }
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
        ObjectNode node = encodeRunCommandNode(command);
        node.put("kind", "run-command");
        return writeNode(node);
    }

    private static ObjectNode encodeRunCommandNode(RunCommand command) {
        ObjectNode node = JaDomainJackson.createObjectNode();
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
        return node;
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

    /** Replays a sequence of validated JSONL lines directly via Jackson trees into a fresh {@link SessionState}. */
    public static SessionState replayLines(List<String> lines, String source, Clock clock) {
        Objects.requireNonNull(lines, "lines");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(clock, "clock");
        SessionState state = null;
        for (String line : lines) {
            if (line == null || line.isBlank()) {
                continue;
            }
            state = replayLine(state, parseLineNode(line), source, clock);
        }
        return state;
    }

    /** Replays one already-parsed JSONL {@link ObjectNode} directly into {@code state}. */
    public static SessionState replayLine(
            SessionState state, ObjectNode object, String source, Clock clock) {
        Objects.requireNonNull(object, "object");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(clock, "clock");
        String kind = nodeRequiredString(object, "kind");
        if ("state-checkpoint".equals(kind)) {
            SessionSnapshot snapshot =
                    JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class);
            SessionState target = state != null ? state : new SessionState(snapshot, clock);
            replayStateCheckpoint(target, snapshot, object);
            return target;
        }
        if ("session".equals(kind)) {
            if (state != null) {
                throw JaException.protocolError("Duplicate session header in " + source);
            }
            return new SessionState(
                    JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class), clock);
        }
        if (state == null) {
            throw JaException.protocolError("Missing session header in " + source);
        }
        switch (kind) {
            case "snapshot" -> state.replaySnapshot(
                    JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class));
            case "entries" -> state.replayEntries(
                    JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class),
                    nodeOptionalList(object, "entries", n -> JaDomainJackson.fromJsonNode(n, SessionEntry.class)),
                    nodeOptionalList(object, "attachments", JaDomainJackson::attachmentRefFromNode));
            case "run-start" -> state.replayRunStart(
                    JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class),
                    nodeOptionalList(object, "entries", n -> JaDomainJackson.fromJsonNode(n, SessionEntry.class)),
                    nodeOptionalList(object, "attachments", JaDomainJackson::attachmentRefFromNode),
                    nodeRequiredString(object, "operationKey"),
                    nodeRequiredString(object, "requestFingerprint"),
                    JaDomainJackson.fromJsonNode(object.get("run"), StoredRun.class),
                    JaDomainJackson.fromJsonNode(object.get("checkpoint"), RunCheckpoint.class),
                    nodeOptionalList(object, "journalEvents", n -> JaDomainJackson.fromJsonNode(n, JournalEvent.class)));
            case "run-claim" -> state.replayRunLease(
                    JaDomainJackson.fromJsonNode(object.get("run"), StoredRun.class));
            case "run-renew" -> replayRunRenew(state, object, source);
            case "run-commit" -> replayRunCommit(state, object);
            case "suspension-submit", "suspension-cancel" -> state.replaySuspensionSubmit(
                    JaDomainJackson.fromJsonNode(object.get("suspension"), SuspensionBatch.class));
            case "run-cancel" -> state.replayRunCancel(
                    JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class),
                    JaDomainJackson.fromJsonNode(object.get("run"), StoredRun.class),
                    nodeOptionalBoolean(object, "clearCheckpoint"),
                    nodeOptionalList(object, "suspensions", n -> JaDomainJackson.fromJsonNode(n, SuspensionBatch.class)),
                    nodeOptionalList(object, "journalEvents", n -> JaDomainJackson.fromJsonNode(n, JournalEvent.class)));
            case "run-command" -> state.replayRunCommand(decodeRunCommandNode(object));
            case "run-command-consumed" -> state.replayCommandsConsumed(
                    nodeRequiredString(object, "runId"),
                    nodeRequiredStringList(object, "commandIds"),
                    Instant.ofEpochMilli(nodeRequiredLong(object, "consumedAtMs")));
            default -> throw JaException.protocolError("Unknown JSONL record kind: " + kind);
        }
        return state;
    }

    private static RunCommand decodeRunCommandNode(ObjectNode object) {
        RunKey runKey = JaDomainJackson.fromJsonNode(object.get("runKey"), RunKey.class);
        RunCommandKind kind = RunCommandKind.valueOf(nodeRequiredString(object, "commandKind"));
        JsonNode payloadNode = object.get("payload");
        UserMessage payload = null;
        if (payloadNode != null && !payloadNode.isNull()) {
            Message decoded = JaDomainJackson.fromJsonNode(payloadNode, Message.class);
            if (!(decoded instanceof UserMessage user)) {
                throw JaException.protocolError("run-command payload must be a UserMessage");
            }
            payload = user;
        }
        Long consumedAtMs = nodeOptionalLong(object, "consumedAtMs");
        return new RunCommand(
                nodeRequiredString(object, "commandId"),
                runKey,
                kind,
                nodeRequiredString(object, "operationKey"),
                payload,
                nodeOptionalString(object, "actor"),
                nodeOptionalString(object, "reason"),
                Instant.ofEpochMilli(nodeRequiredLong(object, "createdAtMs")),
                consumedAtMs == null ? null : Instant.ofEpochMilli(consumedAtMs));
    }

    private static void replayStateCheckpoint(
            SessionState target, SessionSnapshot snapshot, ObjectNode object) {
        List<SessionEntry> entries = nodeOptionalList(
                object, "entries", n -> JaDomainJackson.fromJsonNode(n, SessionEntry.class));
        List<AttachmentRef> attachments = nodeOptionalList(
                object, "attachments", JaDomainJackson::attachmentRefFromNode);
        java.util.Map<String, SessionState.OperationBinding> operations =
                new java.util.LinkedHashMap<>();
        JsonNode opsNode = object.get("operations");
        if (opsNode != null && !opsNode.isNull()) {
            if (!opsNode.isArray()) {
                throw JaException.protocolError("operations must be an array");
            }
            for (JsonNode item : opsNode) {
                ObjectNode opObj = requireObjectNode(item, "operations[]");
                operations.put(
                        nodeRequiredString(opObj, "operationKey"),
                        new SessionState.OperationBinding(
                                nodeRequiredString(opObj, "requestFingerprint"),
                                nodeRequiredString(opObj, "runId")));
            }
        }
        List<SessionRunState.StoredResolution> resolutions = nodeOptionalList(
                object, "resolutions", item -> {
                    ObjectNode resObj = requireObjectNode(item, "resolutions[]");
                    return new SessionRunState.StoredResolution(
                            nodeRequiredString(resObj, "operationKey"),
                            nodeRequiredString(resObj, "fingerprint"),
                            nodeRequiredString(resObj, "runId"));
                });
        List<StoredRun> runs = nodeOptionalList(
                object, "runs", n -> JaDomainJackson.fromJsonNode(n, StoredRun.class));
        java.util.Map<String, RunCheckpoint> checkpoints = new java.util.LinkedHashMap<>();
        JsonNode cpNode = object.get("checkpoints");
        if (cpNode != null && !cpNode.isNull()) {
            ObjectNode cpObj = requireObjectNode(cpNode, "checkpoints");
            cpObj.fields().forEachRemaining(entry -> checkpoints.put(
                    entry.getKey(),
                    JaDomainJackson.fromJsonNode(entry.getValue(), RunCheckpoint.class)));
        }
        List<ToolIntent> intents = nodeOptionalList(
                object, "intents", n -> JaDomainJackson.fromJsonNode(n, ToolIntent.class));
        List<SuspensionBatch> suspensions = nodeOptionalList(
                object, "suspensions", n -> JaDomainJackson.fromJsonNode(n, SuspensionBatch.class));
        List<RunCommand> commands = nodeOptionalList(
                object, "commands", item -> decodeRunCommandNode(requireObjectNode(item, "commands[]")));
        java.util.Map<String, List<JournalEvent>> journal = new java.util.LinkedHashMap<>();
        JsonNode journalNode = object.get("journal");
        if (journalNode != null && !journalNode.isNull()) {
            ObjectNode journalObj = requireObjectNode(journalNode, "journal");
            journalObj.fields().forEachRemaining(entry -> {
                if (!entry.getValue().isArray()) {
                    throw JaException.protocolError("journal." + entry.getKey() + " must be an array");
                }
                List<JournalEvent> events = new ArrayList<>(entry.getValue().size());
                for (JsonNode ev : entry.getValue()) {
                    events.add(JaDomainJackson.fromJsonNode(ev, JournalEvent.class));
                }
                journal.put(entry.getKey(), List.copyOf(events));
            });
        }
        target.replayStateCheckpoint(
                snapshot,
                entries,
                attachments,
                operations,
                resolutions,
                runs,
                checkpoints,
                intents,
                suspensions,
                commands,
                journal);
    }

    private static ObjectNode requireObjectNode(JsonNode node, String field) {
        if (node == null || !node.isObject()) {
            throw JaException.protocolError("Expected object field: " + field);
        }
        return (ObjectNode) node;
    }

    private static void replayRunRenew(SessionState current, ObjectNode object, String source) {
        String runId = nodeRequiredString(object, "runId");
        StoredRun existing = current.findRun(runId)
                .orElseThrow(() -> JaException.protocolError(
                        "Unknown run '" + runId + "' in run-renew record of " + source));
        JsonNode fenceNode = object.get("fence");
        ExecutionFence fence = (fenceNode == null || fenceNode.isNull())
                ? null
                : JaDomainJackson.fromJsonNode(fenceNode, ExecutionFence.class);
        Instant updatedAt = Instant.parse(nodeRequiredString(object, "updatedAt"));
        current.replayRunLease(new StoredRun(
                existing.key(), existing.state(), existing.phase(), existing.revision(), fence,
                existing.firstEntryId(), existing.finalEntryId(), existing.profile(),
                existing.accounting(), existing.outputContractId(),
                existing.outputContractFingerprint(), existing.parentSessionId(),
                existing.parentRunId(), existing.subrunDepth(), existing.errorCode(),
                existing.errorMessage(), existing.terminalResultJson(), existing.createdAt(),
                updatedAt, existing.completedAt(), existing.cancellation()));
    }

    private static void replayRunCommit(SessionState current, ObjectNode object) {
        JsonNode checkpointNode = object.get("checkpoint");
        RunCheckpoint checkpoint = (checkpointNode == null || checkpointNode.isNull())
                ? null
                : JaDomainJackson.fromJsonNode(checkpointNode, RunCheckpoint.class);
        StoredRun loggedRun = JaDomainJackson.fromJsonNode(object.get("run"), StoredRun.class);
        current.replayRunCommit(
                JaDomainJackson.fromJsonNode(object.get("snapshot"), SessionSnapshot.class),
                nodeOptionalList(object, "entries", n -> JaDomainJackson.fromJsonNode(n, SessionEntry.class)),
                nodeOptionalList(object, "attachments", JaDomainJackson::attachmentRefFromNode),
                loggedRun,
                checkpoint,
                nodeOptionalBoolean(object, "clearCheckpoint"),
                nodeOptionalList(object, "intents", n -> JaDomainJackson.fromJsonNode(n, ToolIntent.class)),
                nodeOptionalList(object, "suspensions", n -> JaDomainJackson.fromJsonNode(n, SuspensionBatch.class)),
                nodeOptionalList(object, "journalEvents", n -> JaDomainJackson.fromJsonNode(n, JournalEvent.class)),
                nodeOptionalString(object, "resolutionOperationKey"),
                nodeOptionalString(object, "resolutionFingerprint"));
        List<String> consumedCommandIds = nodeOptionalStringList(object, "consumedCommandIds");
        if (!consumedCommandIds.isEmpty()) {
            long consumedAtMs = nodeRequiredLong(object, "consumedAtMs");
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

    private static String nodeRequiredString(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        if (value == null || !value.isTextual()) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return value.textValue();
    }

    private static String nodeOptionalString(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isTextual()) {
            throw JaException.protocolError("Expected nullable string field: " + name);
        }
        return value.textValue();
    }

    private static long nodeRequiredLong(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) {
            throw JaException.protocolError("Expected exact long field: " + name);
        }
        return value.longValue();
    }

    private static Long nodeOptionalLong(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw JaException.protocolError("Expected exact nullable long field: " + name);
        }
        return value.longValue();
    }

    private static boolean nodeOptionalBoolean(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        if (value == null || value.isNull()) {
            return false;
        }
        if (!value.isBoolean()) {
            throw JaException.protocolError("Expected nullable boolean field: " + name);
        }
        return value.booleanValue();
    }

    private static List<String> nodeRequiredStringList(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        if (value == null || !value.isArray()) {
            throw JaException.protocolError("Expected array field: " + name);
        }
        List<String> result = new ArrayList<>(value.size());
        for (JsonNode item : value) {
            if (!item.isTextual()) {
                throw JaException.protocolError("Expected string element in array: " + name);
            }
            result.add(item.textValue());
        }
        return List.copyOf(result);
    }

    private static List<String> nodeOptionalStringList(ObjectNode object, String name) {
        JsonNode value = object.get(name);
        return (value == null || value.isNull()) ? List.of() : nodeRequiredStringList(object, name);
    }

    private static <T> List<T> nodeOptionalList(
            ObjectNode object, String field, Function<JsonNode, T> decoder) {
        JsonNode value = object.get(field);
        if (value == null || value.isNull()) {
            return List.of();
        }
        if (!value.isArray()) {
            throw JaException.protocolError(field + " must be an array");
        }
        List<T> result = new ArrayList<>(value.size());
        for (JsonNode item : value) {
            result.add(decoder.apply(item));
        }
        return List.copyOf(result);
    }
}
