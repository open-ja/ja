/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.subrun;

import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.ContextProjection;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Freezes parent session context into an immutable {@link InitialContextSeed} and projects
 * attachments and task messages for child run admission.
 *
 * <p>Trailing unclosed tool-call batches (typically the in-flight delegation call itself) are
 * trimmed so every child starts with balanced, closed tool pairs.
 *
 * @author kongweiguang
 */
final class ChildContextSeeder {
    private static final int MAX_TITLE_LENGTH = 80;

    private final SessionStore sessionStore;

    ChildContextSeeder(SessionStore sessionStore) {
        this.sessionStore = sessionStore;
    }

    /** Freezes parent context at spawn time using the store's active-path read view. */
    InitialContextSeed buildContextSeed(
            RunKey parentRun,
            int childDepth,
            ChildRunRequest<?> request,
            boolean inheritAttachments,
            Instant now) {
        SessionKey parentKey = parentRun.sessionKey();
        if (!request.inheritContext()) {
            Optional<SessionSnapshot> header = sessionStore.find(parentKey);
            long version = header.map(SessionSnapshot::version).orElse(0L);
            String tipEntryId = header.map(SessionSnapshot::tipEntryId).orElse(null);
            return new InitialContextSeed(
                    parentKey,
                    parentRun.runId(),
                    version,
                    tipEntryId,
                    List.of(),
                    request.backgroundSummary(),
                    childDepth,
                    now);
        }
        SessionReadView readView = sessionStore.readActive(parentKey);
        AttachmentResolver resolver = inheritAttachments
                ? reference -> resolveParentAttachment(parentKey, reference)
                : null;
        List<Message> projected = projectReadView(readView, resolver, inheritAttachments);
        return new InitialContextSeed(
                parentKey,
                parentRun.runId(),
                readView.session().version(),
                readView.session().tipEntryId(),
                projected,
                request.backgroundSummary(),
                childDepth,
                now);
    }

    /** Prepends an explicit background summary block while preserving all task content blocks. */
    static UserMessage composeTaskMessage(ChildRunRequest<?> request) {
        String background = request.backgroundSummary();
        if (background == null || background.isBlank()) {
            return request.task();
        }
        List<ContentBlock> blocks = new ArrayList<>(request.task().content().size() + 1);
        blocks.add(TextContent.of("Background summary:\n" + background));
        blocks.addAll(request.task().content());
        return new UserMessage(blocks, request.task().timestamp());
    }

    /** Derives a bounded display title from the first text block of the delegated task. */
    static String childTitle(UserMessage task) {
        for (ContentBlock block : task.content()) {
            if (block instanceof TextContent text) {
                String normalized = text.text().strip().replaceAll("\\s+", " ");
                if (!normalized.isEmpty()) {
                    String prefix = "Subtask: ";
                    int available = MAX_TITLE_LENGTH - prefix.length();
                    if (normalized.length() <= available) {
                        return prefix + normalized;
                    }
                    return prefix + normalized.substring(0, available - 3) + "...";
                }
            }
        }
        return "Subtask";
    }

    /** Replaces attachment blocks with safe text markers so omitted payloads are never loaded. */
    static JsonValue omitAttachments(JsonValue payload) {
        if (!(payload instanceof JsonObject object)) {
            return payload;
        }
        JsonValue content = object.get("content");
        if (!(content instanceof JsonArray array)) {
            return object;
        }
        List<JsonValue> blocks = new ArrayList<>(array.size());
        for (JsonValue value : array.values()) {
            if (value instanceof JsonObject block) {
                String type = optionalString(block, "type");
                if ("attachment".equals(type) || "image".equals(type) || "document".equals(type)) {
                    String mime = optionalString(block, "mimeType");
                    String safeMime = mime == null || mime.isBlank() ? "unknown" : mime.strip();
                    blocks.add(JsonObject.builder()
                            .put("type", "text")
                            .put("text", "[omitted attachment: " + safeMime + "]")
                            .build());
                    continue;
                }
            }
            blocks.add(value);
        }
        JsonObject.Builder builder = JsonObject.builder();
        for (Map.Entry<String, JsonValue> field : object.fields().entrySet()) {
            if ("content".equals(field.getKey())) {
                builder.put("content", JsonArray.of(blocks));
            } else {
                builder.put(field.getKey(), field.getValue());
            }
        }
        return builder.build();
    }

    /**
     * Projects a single-transaction {@link SessionReadView} while excluding any trailing open tool
     * batch (typically the currently executing delegation call) and enforcing closed tool pairs.
     */
    private static List<Message> projectReadView(
            SessionReadView readView, AttachmentResolver resolver, boolean inheritAttachments) {
        List<SessionEntry> entries = readView.activeEntries();
        int endExclusive = trimTrailingOpenToolBatch(entries);
        List<Message> messages = new ArrayList<>();
        CompactionPayload boundary = readView.boundary();
        if (boundary != null) {
            messages.add(ContextProjection.formatSummaryMessage(
                    boundary.summary(), readView.session().updatedAt()));
        }
        for (int index = 0; index < endExclusive; index++) {
            SessionEntry entry = entries.get(index);
            if (entry.type() != EntryType.MESSAGE) {
                continue;
            }
            JsonValue payload = inheritAttachments ? entry.payload() : omitAttachments(entry.payload());
            messages.add(MessageCodec.fromJson(payload, inheritAttachments ? resolver : null));
        }
        return ContextProjection.closeToolPairs(messages);
    }

    /**
     * Finds the start of any trailing assistant tool-call batch lacking matching tool results so the
     * child never inherits an unclosed in-flight delegation call.
     */
    private static int trimTrailingOpenToolBatch(List<SessionEntry> path) {
        List<String> pending = new ArrayList<>();
        int pendingStart = -1;
        for (int index = 0; index < path.size(); index++) {
            SessionEntry entry = path.get(index);
            if (entry.type() != EntryType.MESSAGE || !(entry.payload() instanceof JsonObject payload)) {
                continue;
            }
            String type = optionalString(payload, "type");
            if ("tool-result".equals(type)) {
                String callId = optionalString(payload, "toolCallId");
                if (callId != null) {
                    int match = pending.indexOf(callId);
                    if (match >= 0) {
                        pending.remove(match);
                    }
                }
                continue;
            }
            if (!pending.isEmpty()) {
                pending.clear();
                pendingStart = -1;
            }
            if ("assistant".equals(type)) {
                List<String> callIds = extractToolCallIds(payload);
                if (!callIds.isEmpty()) {
                    pending.addAll(callIds);
                    pendingStart = index;
                }
            }
        }
        return !pending.isEmpty() && pendingStart >= 0 ? pendingStart : path.size();
    }

    /** Extracts tool call ids from persisted assistant JSON without decoding attachments. */
    private static List<String> extractToolCallIds(JsonObject payload) {
        JsonValue content = payload.get("content");
        if (!(content instanceof JsonArray array)) {
            return List.of();
        }
        List<String> ids = new ArrayList<>();
        for (JsonValue value : array.values()) {
            if (value instanceof JsonObject block && "tool-call".equals(optionalString(block, "type"))) {
                String id = optionalString(block, "id");
                if (id != null) {
                    ids.add(id);
                }
            }
        }
        return ids;
    }

    /** Rehydrates one parent attachment reference when attachment inheritance is explicitly enabled. */
    private AttachmentContent resolveParentAttachment(SessionKey parentKey, AttachmentRef reference) {
        StoredAttachment stored = sessionStore.findAttachment(parentKey, reference.attachmentId())
                .orElseThrow(() -> JaException.invalidAttachment(
                        "Attachment not found for parent session: " + reference.attachmentId()));
        String base64 = Base64.getEncoder().encodeToString(stored.content());
        if (reference.modality() == MediaModality.IMAGE) {
            return new ImageContent(base64, reference.mimeType());
        }
        String fileName = reference.fileName() == null || reference.fileName().isBlank()
                ? "attachment"
                : reference.fileName();
        return new DocumentContent(base64, reference.mimeType(), fileName);
    }

    /** Reads a string field from JSON when present. */
    private static String optionalString(JsonObject object, String name) {
        JsonValue value = object.get(name);
        return value instanceof JsonString string ? string.value() : null;
    }
}
