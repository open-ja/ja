/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.codec;

import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.Message;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Shared materializer for child-session {@link InitialContextSeed} entry chains and their
 * explicit or derived {@link StoredAttachment} payloads.
 *
 * <p>Centralizes base64 decoding, SHA-256 deduplication against caller-supplied attachments,
 * unreferenced-attachment rejection, and {@code initial_context_seed} provenance entry creation
 * so in-memory, JSONL, and JDBC stores emit identical seeded schemas.
 *
 * @author kongweiguang
 */
public final class SeededSessionSupport {
    private SeededSessionSupport() {
    }

    /**
     * Materializes seeded message entries, the trailing provenance custom entry, and the combined
     * explicit+derived attachment list for {@code childKey}.
     */
    public static SeededBundle buildSeeded(
            SessionKey childKey,
            InitialContextSeed seed,
            List<StoredAttachment> explicitAttachments) {
        Objects.requireNonNull(childKey, "childKey");
        Objects.requireNonNull(seed, "seed");
        List<StoredAttachment> explicit = List.copyOf(
                Objects.requireNonNull(explicitAttachments, "explicitAttachments"));
        Instant entryTime = seed.capturedAt();
        boolean[] usedExplicit = new boolean[explicit.size()];
        List<StoredAttachment> derived = new ArrayList<>();
        AttachmentWriter writer = attachment -> {
            byte[] bytes = decodeBase64(attachment);
            String sha256 = sha256Hex(bytes);
            String fileName = attachment instanceof DocumentContent document
                    ? document.fileName()
                    : null;
            for (int index = 0; index < explicit.size(); index++) {
                if (usedExplicit[index]) {
                    continue;
                }
                StoredAttachment candidate = explicit.get(index);
                AttachmentRef reference = candidate.reference();
                if (reference.modality() == attachment.modality()
                        && reference.mimeType().equalsIgnoreCase(attachment.mimeType())
                        && Objects.equals(reference.fileName(), fileName)
                        && reference.sizeBytes() == bytes.length
                        && reference.sha256().equalsIgnoreCase(sha256)
                        && Arrays.equals(candidate.content(), bytes)) {
                    usedExplicit[index] = true;
                    return reference;
                }
            }
            AttachmentRef created = new AttachmentRef(
                    "att-" + UUID.randomUUID(),
                    attachment.modality(),
                    attachment.mimeType(),
                    fileName,
                    bytes.length,
                    sha256);
            derived.add(new StoredAttachment(created, bytes));
            return created;
        };
        List<SessionEntry> entries = new ArrayList<>(seed.messages().size() + 1);
        String parentId = null;
        long revision = 0L;
        for (Message message : seed.messages()) {
            revision++;
            String entryId = "seed-" + UUID.randomUUID();
            entries.add(new SessionEntry(
                    entryId,
                    childKey.sessionId(),
                    parentId,
                    revision,
                    EntryType.MESSAGE,
                    MessageCodec.toJson(message, writer),
                    entryTime));
            parentId = entryId;
        }
        for (int index = 0; index < explicit.size(); index++) {
            if (!usedExplicit[index]) {
                throw JaException.invalidAttachment(
                        "Passed attachment is not referenced by seeded entries: "
                                + explicit.get(index).reference().attachmentId());
            }
        }
        revision++;
        JsonObject.Builder source = JsonObject.builder()
                .put("kind", "initial_context_seed")
                .put("parentSessionId", seed.sourceSessionKey().sessionId())
                .put("parentRunId", seed.parentRunId())
                .put("sourceSessionVersion", seed.sourceSessionVersion())
                .put("depth", (long) seed.depth())
                .put("capturedAt", entryTime.toString());
        if (seed.sourceTipEntryId() == null) {
            source.putNull("sourceTipEntryId");
        } else {
            source.put("sourceTipEntryId", seed.sourceTipEntryId());
        }
        entries.add(new SessionEntry(
                "seed-" + UUID.randomUUID(),
                childKey.sessionId(),
                parentId,
                revision,
                EntryType.CUSTOM,
                source.build(),
                entryTime));
        List<StoredAttachment> allAttachments = new ArrayList<>(explicit.size() + derived.size());
        allAttachments.addAll(explicit);
        allAttachments.addAll(derived);
        return new SeededBundle(entries, allAttachments);
    }

    /** Decodes one inline attachment payload, failing fast for non-inline URL references. */
    private static byte[] decodeBase64(AttachmentContent attachment) {
        Objects.requireNonNull(attachment, "attachment");
        if (!attachment.isInline()) {
            throw JaException.invalidAttachment(
                    "Non-inline attachment has no base64 payload to decode");
        }
        return decodeBase64(attachment.base64Data());
    }

    private static byte[] decodeBase64(String base64Data) {
        try {
            return Base64.getDecoder().decode(Objects.requireNonNull(base64Data, "base64Data"));
        } catch (IllegalArgumentException error) {
            throw JaException.invalidAttachment("Invalid base64 attachment payload", error);
        }
    }

    private static String sha256Hex(byte[] content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", error);
        }
    }

    /** Prepared entries and resolved attachments for a seeded child session. */
    public record SeededBundle(List<SessionEntry> entries, List<StoredAttachment> attachments) {
        /** Copies lists defensively so callers cannot mutate the prepared seed bundle. */
        public SeededBundle {
            entries = List.copyOf(entries);
            attachments = List.copyOf(attachments);
        }
    }
}
