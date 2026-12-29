/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.Message;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Manages the append-only session entry tree, active compaction-bounded path reads, optimistic
 * header mutations, and attachment storage for one {@link SessionState}.
 *
 * <p>Not thread-safe on its own; callers must hold the owning {@link SessionState} monitor.
 *
 * @author kongweiguang
 */
final class SessionTreeState {
    private final Clock clock;
    private SessionSnapshot snapshot;
    private final List<SessionEntry> entries = new ArrayList<>();
    private final Map<String, SessionEntry> entriesById = new LinkedHashMap<>();
    private final Map<String, AttachmentRef> attachmentRefs = new LinkedHashMap<>();
    private final Map<String, StoredAttachment> attachmentContents = new LinkedHashMap<>();

    SessionTreeState(SessionSnapshot snapshot, Clock clock) {
        this.snapshot = Objects.requireNonNull(snapshot, "snapshot");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    SessionSnapshot snapshot() {
        return snapshot;
    }

    void setSnapshot(SessionSnapshot snapshot) {
        this.snapshot = Objects.requireNonNull(snapshot, "snapshot");
    }

    List<SessionEntry> entries() {
        return List.copyOf(entries);
    }

    SessionTree readTree() {
        return new SessionTree(snapshot, entries);
    }

    /**
     * Reads the header and effective active path from the most recent valid compaction boundary
     * through the current tip at one consistent snapshot revision.
     */
    SessionReadView readActive() {
        String tipId = snapshot.tipEntryId();
        if (tipId == null) {
            return new SessionReadView(snapshot, null, List.of(), snapshot.version());
        }
        List<SessionEntry> reversed = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        String currentId = tipId;
        while (currentId != null) {
            SessionEntry entry = entriesById.get(currentId);
            if (entry == null) {
                throw JaException.protocolError("Missing session entry on active path: " + currentId);
            }
            if (!visited.add(currentId)) {
                throw JaException.protocolError("Cycle detected at session entry: " + currentId);
            }
            reversed.add(entry);
            currentId = entry.parentId();
        }
        Collections.reverse(reversed);

        int compactionIndex = -1;
        CompactionPayload boundary = null;
        int sliceStart = 0;
        for (int index = reversed.size() - 1; index >= 0; index--) {
            SessionEntry candidate = reversed.get(index);
            if (candidate.type() != EntryType.COMPACTION) {
                continue;
            }
            CompactionPayload payload = CompactionPayload.fromJson(candidate.payload());
            if (payload.firstKeptEntryId().equals(candidate.id())) {
                compactionIndex = index;
                boundary = payload;
                sliceStart = index + 1;
                break;
            }
            int firstKeptIndex = indexOfEntry(reversed, payload.firstKeptEntryId(), index);
            if (firstKeptIndex >= 0) {
                compactionIndex = index;
                boundary = payload;
                sliceStart = firstKeptIndex;
                break;
            }
            if (compactionIndex < 0) {
                compactionIndex = index;
                boundary = payload;
                sliceStart = index + 1;
            }
        }

        if (compactionIndex < 0) {
            return new SessionReadView(snapshot, null, List.copyOf(reversed), snapshot.version());
        }
        List<SessionEntry> active = new ArrayList<>(Math.max(0, reversed.size() - sliceStart));
        for (int index = sliceStart; index < reversed.size(); index++) {
            if (index != compactionIndex) {
                active.add(reversed.get(index));
            }
        }
        return new SessionReadView(snapshot, boundary, List.copyOf(active), snapshot.version());
    }

    /** Moves only the active tip pointer without copying history; caller verifies idleness first. */
    SessionSnapshot branch(long expectedVersion, String targetEntryId) {
        verifyVersion(expectedVersion);
        Objects.requireNonNull(targetEntryId, "targetEntryId");
        if (!entriesById.containsKey(targetEntryId)) {
            throw JaException.invalidArgument("Unknown target entry: " + targetEntryId);
        }
        if (targetEntryId.equals(snapshot.tipEntryId())) {
            return snapshot;
        }
        snapshot = new SessionSnapshot(
                snapshot.key(),
                Math.addExact(snapshot.version(), 1L),
                targetEntryId,
                snapshot.activeRunId(),
                snapshot.title(),
                snapshot.metadata(),
                snapshot.createdAt(),
                nowMillis(),
                snapshot.archivedAt());
        return snapshot;
    }

    /** Updates session title and metadata with optimistic-lock comparison; caller verifies idleness. */
    SessionSnapshot updateMetadata(
            long expectedVersion, String title, Map<String, String> metadata) {
        verifyVersion(expectedVersion);
        Objects.requireNonNull(metadata, "metadata");
        snapshot = new SessionSnapshot(
                snapshot.key(),
                Math.addExact(snapshot.version(), 1L),
                snapshot.tipEntryId(),
                snapshot.activeRunId(),
                title,
                metadata,
                snapshot.createdAt(),
                nowMillis(),
                snapshot.archivedAt());
        return snapshot;
    }

    /** Marks an idle session archived at {@code now}, returning current header when already archived. */
    SessionSnapshot archive(Instant now) {
        Objects.requireNonNull(now, "now");
        if (snapshot.archivedAt() != null) {
            return snapshot;
        }
        Instant timestamp = now.truncatedTo(ChronoUnit.MILLIS);
        snapshot = new SessionSnapshot(
                snapshot.key(),
                Math.addExact(snapshot.version(), 1L),
                snapshot.tipEntryId(),
                null,
                snapshot.title(),
                snapshot.metadata(),
                snapshot.createdAt(),
                timestamp,
                timestamp);
        return snapshot;
    }

    /** Clears {@code activeRunId} and bumps version if it currently matches {@code runId}. */
    SessionSnapshot releaseActiveRunIfMatches(String runId, Instant now) {
        if (!runId.equals(snapshot.activeRunId())) {
            return snapshot;
        }
        snapshot = new SessionSnapshot(
                snapshot.key(),
                Math.addExact(snapshot.version(), 1L),
                snapshot.tipEntryId(),
                null,
                snapshot.title(),
                snapshot.metadata(),
                snapshot.createdAt(),
                now,
                snapshot.archivedAt());
        return snapshot;
    }

    Optional<StoredAttachment> findAttachment(String attachmentId) {
        Objects.requireNonNull(attachmentId, "attachmentId");
        AttachmentRef ref = attachmentRefs.get(attachmentId);
        StoredAttachment stored = attachmentContents.get(attachmentId);
        if (ref == null || stored == null) {
            return Optional.empty();
        }
        return Optional.of(new StoredAttachment(ref, stored.content()));
    }

    Optional<AttachmentRef> findAttachmentRef(String attachmentId) {
        return Optional.ofNullable(attachmentRefs.get(attachmentId));
    }

    /** Replays one {@code snapshot} header mutation from JSONL. */
    void replaySnapshot(SessionSnapshot restored) {
        Objects.requireNonNull(restored, "restored");
        if (!snapshot.key().equals(restored.key())
                || restored.version() < snapshot.version()
                || !snapshot.createdAt().equals(restored.createdAt())) {
            throw JaException.protocolError("Invalid session snapshot transition during JSONL replay");
        }
        if (restored.tipEntryId() != null && !entriesById.containsKey(restored.tipEntryId())) {
            throw JaException.protocolError("Snapshot references a missing tip during JSONL replay");
        }
        snapshot = restored;
    }

    /** Replays one seeded {@code entries} batch from JSONL. */
    void replayEntries(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments) {
        registerReplayAttachments(loggedAttachments);
        appendValidatedEntries(loggedEntries);
        snapshot = loggedSnapshot;
    }

    void appendValidatedEntries(List<SessionEntry> loggedEntries) {
        List<SessionEntry> validated = validateEntries(
                snapshot.version(), snapshot.tipEntryId(), loggedEntries);
        for (SessionEntry entry : validated) {
            entries.add(entry);
            entriesById.put(entry.id(), entry);
        }
    }

    /** Validates an append batch without mutating state. */
    List<SessionEntry> validateEntries(
            long expectedVersion, String expectedTipEntryId, List<SessionEntry> newEntries) {
        Objects.requireNonNull(newEntries, "newEntries");
        verifyVersion(expectedVersion);
        verifyTip(expectedTipEntryId);
        if (newEntries.isEmpty()) {
            return List.of();
        }
        List<SessionEntry> validated = new ArrayList<>(newEntries.size());
        Set<String> seenIds = new HashSet<>();
        String expectedParent = expectedTipEntryId;
        long nextRevision = expectedVersion;
        for (SessionEntry entry : newEntries) {
            Objects.requireNonNull(entry, "entry");
            if (!snapshot.sessionId().equals(entry.sessionId())) {
                throw JaException.invalidArgument("Entry belongs to a different session: " + entry.id());
            }
            if (entriesById.containsKey(entry.id()) || !seenIds.add(entry.id())) {
                throw JaException.invalidArgument("Duplicate entry id: " + entry.id());
            }
            if (!Objects.equals(expectedParent, entry.parentId())) {
                throw JaException.invalidArgument(
                        "Entry '" + entry.id() + "' parentId must equal '" + expectedParent + "'");
            }
            nextRevision = Math.addExact(nextRevision, 1L);
            if (entry.revision() != nextRevision) {
                throw JaException.invalidArgument(
                        "Entry '" + entry.id() + "' revision must equal " + nextRevision
                                + " but was " + entry.revision());
            }
            validated.add(entry);
            expectedParent = entry.id();
        }
        return List.copyOf(validated);
    }

    /** Validates attachments against existing metadata and message entry references. */
    void validateAttachments(
            List<StoredAttachment> attachments, List<SessionEntry> batchEntries) {
        Map<String, AttachmentRef> batchRefs = new LinkedHashMap<>();
        for (StoredAttachment attachment : attachments) {
            Objects.requireNonNull(attachment, "attachment");
            AttachmentRef ref = attachment.reference();
            AttachmentRef existing = attachmentRefs.get(ref.attachmentId());
            if (existing != null && !existing.equals(ref)) {
                throw JaException.invalidAttachment(
                        "Conflicting attachment metadata for id: " + ref.attachmentId());
            }
            AttachmentRef duplicate = batchRefs.putIfAbsent(ref.attachmentId(), ref);
            if (duplicate != null && !duplicate.equals(ref)) {
                throw JaException.invalidAttachment(
                        "Duplicate conflicting attachment id in batch: " + ref.attachmentId());
            }
        }
        for (SessionEntry entry : batchEntries) {
            if (entry.type() != EntryType.MESSAGE) {
                continue;
            }
            for (AttachmentRef ref : MessageCodec.extractAttachmentRefs(entry.payload())) {
                AttachmentRef known = batchRefs.getOrDefault(
                        ref.attachmentId(), attachmentRefs.get(ref.attachmentId()));
                if (known == null) {
                    throw JaException.invalidAttachment(
                            "Entry '" + entry.id() + "' references unknown attachment: "
                                    + ref.attachmentId());
                }
                if (!known.equals(ref)) {
                    throw JaException.invalidAttachment(
                            "Entry '" + entry.id() + "' attachment reference mismatches stored metadata: "
                                    + ref.attachmentId());
                }
            }
        }
    }

    /** Stores validated attachment metadata and defensive binary copies in memory. */
    void applyAttachments(List<StoredAttachment> attachments) {
        for (StoredAttachment attachment : attachments) {
            AttachmentRef ref = attachment.reference();
            attachmentRefs.putIfAbsent(ref.attachmentId(), ref);
            attachmentContents.putIfAbsent(ref.attachmentId(), new StoredAttachment(ref, attachment.content()));
        }
    }

    /** Registers attachment metadata references during JSONL replay without loading binary files. */
    void registerReplayAttachments(List<AttachmentRef> refs) {
        for (AttachmentRef ref : refs) {
            AttachmentRef existing = attachmentRefs.putIfAbsent(ref.attachmentId(), ref);
            if (existing != null && !existing.equals(ref)) {
                throw JaException.protocolError(
                        "Conflicting attachment reference during replay: " + ref.attachmentId());
            }
        }
    }

    /**
     * Appends already-validated entries and updates {@code activeRunId}; increments version by one
     * when {@code entries} is empty but {@code activeRunId} changed so CAS callers observe slot flips.
     */
    SessionSnapshot applyEntriesAndSlot(
            List<SessionEntry> validatedEntries, String nextActiveRunId, Instant updatedAt) {
        boolean slotChanged = !Objects.equals(snapshot.activeRunId(), nextActiveRunId);
        if (validatedEntries.isEmpty() && !slotChanged) {
            return snapshot;
        }
        for (SessionEntry entry : validatedEntries) {
            entries.add(entry);
            entriesById.put(entry.id(), entry);
        }
        long nextVersion = validatedEntries.isEmpty()
                ? Math.addExact(snapshot.version(), 1L)
                : validatedEntries.getLast().revision();
        String nextTip = validatedEntries.isEmpty()
                ? snapshot.tipEntryId()
                : validatedEntries.getLast().id();
        snapshot = new SessionSnapshot(
                snapshot.key(),
                nextVersion,
                nextTip,
                nextActiveRunId,
                snapshot.title(),
                snapshot.metadata(),
                snapshot.createdAt(),
                updatedAt.truncatedTo(ChronoUnit.MILLIS),
                snapshot.archivedAt());
        return snapshot;
    }

    void verifyVersion(long expectedVersion) {
        RunTransitionRules.verifyVersion(snapshot, expectedVersion);
    }

    void verifyTip(String expectedTipEntryId) {
        RunTransitionRules.verifyTip(snapshot, expectedTipEntryId);
    }

    Instant nowMillis() {
        return nowMillis(clock);
    }

    static Instant nowMillis(Clock clock) {
        return clock.instant().truncatedTo(ChronoUnit.MILLIS);
    }

    static List<AttachmentRef> refsOf(List<StoredAttachment> attachments) {
        if (attachments.isEmpty()) {
            return List.of();
        }
        return attachments.stream().map(StoredAttachment::reference).toList();
    }

    /** Builds seeded entries and derived attachments from an {@link InitialContextSeed}. */
    static SeededPayload buildSeededPayload(
            SessionKey childKey,
            InitialContextSeed seed,
            List<StoredAttachment> explicitAttachments) {
        Instant entryTime = seed.capturedAt();
        boolean[] usedExplicit = new boolean[explicitAttachments.size()];
        List<StoredAttachment> derivedAttachments = new ArrayList<>();
        AttachmentWriter writer = attachment -> {
            byte[] bytes = decodeBase64(attachment.base64Data());
            String sha256 = sha256Hex(bytes);
            String fileName = attachment instanceof DocumentContent document
                    ? document.fileName()
                    : null;
            for (int index = 0; index < explicitAttachments.size(); index++) {
                if (usedExplicit[index]) {
                    continue;
                }
                StoredAttachment candidate = explicitAttachments.get(index);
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
            derivedAttachments.add(new StoredAttachment(created, bytes));
            return created;
        };
        List<SessionEntry> newEntries = new ArrayList<>();
        String parentId = null;
        long revision = 0L;
        for (Message message : seed.messages()) {
            revision++;
            String entryId = "seed-" + UUID.randomUUID();
            JsonObject payload = MessageCodec.toJson(message, writer);
            newEntries.add(new SessionEntry(
                    entryId,
                    childKey.sessionId(),
                    parentId,
                    revision,
                    EntryType.MESSAGE,
                    payload,
                    entryTime));
            parentId = entryId;
        }
        for (int index = 0; index < explicitAttachments.size(); index++) {
            if (!usedExplicit[index]) {
                throw JaException.invalidAttachment(
                        "Passed attachment is not referenced by seeded entries: "
                                + explicitAttachments.get(index).reference().attachmentId());
            }
        }
        revision++;
        JsonObject.Builder source = JsonObject.builder()
                .put("kind", "initial_context_seed")
                .put("parentSessionId", seed.sourceSessionKey().sessionId())
                .put("parentRunId", seed.parentRunId())
                .put("sourceSessionVersion", seed.sourceSessionVersion())
                .put("depth", (long) seed.depth())
                .put("capturedAt", seed.capturedAt().toString());
        if (seed.sourceTipEntryId() == null) {
            source.putNull("sourceTipEntryId");
        } else {
            source.put("sourceTipEntryId", seed.sourceTipEntryId());
        }
        newEntries.add(new SessionEntry(
                "seed-" + UUID.randomUUID(),
                childKey.sessionId(),
                parentId,
                revision,
                EntryType.CUSTOM,
                source.build(),
                entryTime));
        List<StoredAttachment> allAttachments = new ArrayList<>(explicitAttachments);
        allAttachments.addAll(derivedAttachments);
        return new SeededPayload(List.copyOf(newEntries), List.copyOf(allAttachments));
    }

    private static int indexOfEntry(List<SessionEntry> path, String entryId, int beforeIndex) {
        for (int index = 0; index < beforeIndex; index++) {
            if (path.get(index).id().equals(entryId)) {
                return index;
            }
        }
        return -1;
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

    /** Seeded entry chain and combined explicit+derived attachments prepared prior to validation. */
    record SeededPayload(List<SessionEntry> entries, List<StoredAttachment> attachments) {
    }
}
