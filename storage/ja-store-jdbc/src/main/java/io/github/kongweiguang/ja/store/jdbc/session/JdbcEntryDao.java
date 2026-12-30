/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.session;

import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.Message;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * JDBC DAO for append-only {@code ja_entry} tree nodes and compaction-bounded active-path reads.
 *
 * <p>Accepts a caller-owned {@link Connection} and never commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcEntryDao {
    /**
     * Maximum recursion hops per CTE query, safely below MySQL 8.4's default
     * {@code cte_max_recursion_depth=1000} so long uncompacted histories chunk cleanly while
     * ordinary paths finish in a single round-trip.
     */
    private static final int MAX_CTE_DEPTH = 500;

    private static final String SELECT_COLUMNS =
            "entry_id, session_id, parent_id, revision, entry_kind, payload_json, created_at_ms";

    private static final String INSERT_ENTRY =
            "INSERT INTO ja_entry ("
                    + "tenant_id, user_id, session_id, entry_id, parent_id, revision, "
                    + "entry_kind, payload_json, created_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String SELECT_BY_ID =
            "SELECT " + SELECT_COLUMNS
                    + " FROM ja_entry WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND entry_id = ?";

    private static final String SELECT_ALL_BY_SESSION =
            "SELECT " + SELECT_COLUMNS
                    + " FROM ja_entry WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "ORDER BY revision ASC";

    private static final String SELECT_ACTIVE_PATH_CTE =
            "WITH RECURSIVE active_path ("
                    + "tenant_id, user_id, session_id, entry_id, parent_id, depth"
                    + ") AS ("
                    + "SELECT tenant_id, user_id, session_id, entry_id, parent_id, 0 "
                    + "FROM ja_entry "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND entry_id = ? "
                    + "UNION ALL "
                    + "SELECT e.tenant_id, e.user_id, e.session_id, e.entry_id, e.parent_id, "
                    + "p.depth + 1 "
                    + "FROM ja_entry e "
                    + "INNER JOIN active_path p "
                    + "ON e.tenant_id = p.tenant_id AND e.user_id = p.user_id "
                    + "AND e.session_id = p.session_id AND e.entry_id = p.parent_id "
                    + "WHERE p.parent_id IS NOT NULL AND p.depth < " + MAX_CTE_DEPTH
                    + ") "
                    + "SELECT e.entry_id, e.session_id, e.parent_id, e.revision, "
                    + "e.entry_kind, e.payload_json, e.created_at_ms "
                    + "FROM active_path p "
                    + "INNER JOIN ja_entry e "
                    + "ON e.tenant_id = p.tenant_id AND e.user_id = p.user_id "
                    + "AND e.session_id = p.session_id AND e.entry_id = p.entry_id "
                    + "ORDER BY p.depth ASC";

    private final JdbcCodec codec;

    /** Creates an entry DAO backed by the shared JSON codec adapter. */
    public JdbcEntryDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Inserts validated append-only entries in order inside the caller's transaction. */
    public void insertEntries(
            Connection connection, SessionKey key, List<SessionEntry> entries) throws SQLException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(entries, "entries");
        if (entries.isEmpty()) {
            return;
        }
        try (PreparedStatement statement = connection.prepareStatement(INSERT_ENTRY)) {
            for (SessionEntry entry : entries) {
                JdbcValues.bindSessionKey(statement, 1, key);
                statement.setString(4, entry.id());
                JdbcValues.setNullableString(statement, 5, entry.parentId());
                statement.setLong(6, entry.revision());
                statement.setString(7, entry.type().name());
                statement.setString(8, codec.encodeJsonValue(entry.payload()));
                statement.setLong(9, entry.createdAt().toEpochMilli());
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    /** Fetches one entry by primary key without scanning sibling branches. */
    public Optional<SessionEntry> findById(
            Connection connection, SessionKey key, String entryId) throws SQLException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(entryId, "entryId");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_BY_ID)) {
            JdbcValues.bindSessionKey(statement, 1, key);
            statement.setString(4, entryId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapRow(rows)) : Optional.empty();
            }
        }
    }

    /** Returns {@code true} when an entry id already exists in the given session partition. */
    public boolean exists(Connection connection, SessionKey key, String entryId)
            throws SQLException {
        return findById(connection, key, entryId).isPresent();
    }

    /** Loads the complete session tree including dead branches in ascending revision order. */
    public List<SessionEntry> readTree(Connection connection, SessionKey key) throws SQLException {
        Objects.requireNonNull(key, "key");
        List<SessionEntry> entries = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_ALL_BY_SESSION)) {
            JdbcValues.bindSessionKey(statement, 1, key);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    entries.add(mapRow(rows));
                }
            }
        }
        return List.copyOf(entries);
    }

    /**
     * Walks parent pointers backwards from {@code session.tipEntryId()} using a portable
     * {@code WITH RECURSIVE} CTE and slices at the effective compaction boundary so dead branches
     * are never scanned and typical paths finish in a single query.
     */
    public SessionReadView readActive(Connection connection, SessionSnapshot session)
            throws SQLException {
        Objects.requireNonNull(session, "session");
        String tipId = session.tipEntryId();
        if (tipId == null) {
            return new SessionReadView(session, null, List.of(), session.version());
        }
        List<SessionEntry> reversed = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        List<PendingCompaction> pendingCompactions = new ArrayList<>();
        String startId = tipId;
        while (startId != null) {
            List<SessionEntry> chunk = selectActivePathChunk(connection, session.key(), startId);
            if (chunk.isEmpty()) {
                throw JaException.protocolError(
                        "Missing session entry on active path: " + tipId);
            }
            for (SessionEntry entry : chunk) {
                if (!visited.add(entry.id())) {
                    throw JaException.protocolError(
                            "Cycle detected at session entry: " + entry.id());
                }
                int currentIdx = reversed.size();
                reversed.add(entry);

                for (int pendingIdx = 0; pendingIdx < pendingCompactions.size(); pendingIdx++) {
                    PendingCompaction pending = pendingCompactions.get(pendingIdx);
                    if (!pending.resolved
                            && pending.payload.firstKeptEntryId().equals(entry.id())) {
                        pending.resolve(currentIdx);
                        if (pendingIdx == 0) {
                            return buildReadView(
                                    session,
                                    pending.payload,
                                    reversed,
                                    pending.reversedIndex,
                                    pending.inclusiveOldestReversedIndex);
                        }
                    }
                }

                if (entry.type() == EntryType.COMPACTION) {
                    CompactionPayload payload = CompactionPayload.fromJson(entry.payload());
                    if (payload.firstKeptEntryId().equals(entry.id())) {
                        if (pendingCompactions.isEmpty()) {
                            return buildReadView(
                                    session, payload, reversed, currentIdx, currentIdx - 1);
                        }
                        PendingCompaction selfResolved = new PendingCompaction(currentIdx, payload);
                        selfResolved.resolve(currentIdx - 1);
                        pendingCompactions.add(selfResolved);
                    } else {
                        pendingCompactions.add(new PendingCompaction(currentIdx, payload));
                    }
                }
            }
            SessionEntry last = chunk.getLast();
            if (last.parentId() == null) {
                break;
            }
            if (chunk.size() <= MAX_CTE_DEPTH) {
                throw JaException.protocolError(
                        "Missing session entry on active path: " + tipId);
            }
            startId = last.parentId();
        }

        if (!pendingCompactions.isEmpty()) {
            for (PendingCompaction pending : pendingCompactions) {
                if (pending.resolved) {
                    return buildReadView(
                            session,
                            pending.payload,
                            reversed,
                            pending.reversedIndex,
                            pending.inclusiveOldestReversedIndex);
                }
            }
            PendingCompaction fallback = pendingCompactions.getFirst();
            return buildReadView(
                    session,
                    fallback.payload,
                    reversed,
                    fallback.reversedIndex,
                    fallback.reversedIndex - 1);
        }

        Collections.reverse(reversed);
        return new SessionReadView(session, null, List.copyOf(reversed), session.version());
    }

    /** Executes one bounded {@code WITH RECURSIVE} CTE walk from {@code startEntryId} toward root. */
    private List<SessionEntry> selectActivePathChunk(
            Connection connection, SessionKey key, String startEntryId) throws SQLException {
        List<SessionEntry> chunk = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_ACTIVE_PATH_CTE)) {
            JdbcValues.bindSessionKey(statement, 1, key);
            statement.setString(4, startEntryId);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    chunk.add(mapRow(rows));
                }
            }
        }
        return chunk;
    }

    /** Builds a root-to-tip active slice from {@code inclusiveOldestIdx} down to tip, skipping the boundary node. */
    private static SessionReadView buildReadView(
            SessionSnapshot session,
            CompactionPayload boundary,
            List<SessionEntry> reversed,
            int compactionReversedIdx,
            int inclusiveOldestReversedIdx) {
        List<SessionEntry> active = new ArrayList<>(Math.max(0, inclusiveOldestReversedIdx + 1));
        for (int idx = inclusiveOldestReversedIdx; idx >= 0; idx--) {
            if (idx != compactionReversedIdx) {
                active.add(reversed.get(idx));
            }
        }
        return new SessionReadView(session, boundary, List.copyOf(active), session.version());
    }

    private SessionEntry mapRow(ResultSet row) throws SQLException {
        return new SessionEntry(
                row.getString("entry_id"),
                row.getString("session_id"),
                row.getString("parent_id"),
                row.getLong("revision"),
                EntryType.valueOf(row.getString("entry_kind")),
                codec.decodeJsonValue(JdbcValues.readLargeText(row, "payload_json")),
                JdbcValues.getInstantMs(row, "created_at_ms"));
    }

    /** Validates an append-only entry batch against session version, tip, duplicates, and parent chain. */
    public List<SessionEntry> validateEntries(
            Connection connection,
            SessionSnapshot session,
            long expectedVersion,
            String expectedTipEntryId,
            List<SessionEntry> newEntries) throws SQLException {
        Objects.requireNonNull(newEntries, "newEntries");
        RunTransitionRules.verifyVersion(session, expectedVersion);
        RunTransitionRules.verifyTip(session, expectedTipEntryId);
        if (newEntries.isEmpty()) {
            return List.of();
        }
        List<SessionEntry> validated = new ArrayList<>(newEntries.size());
        Set<String> seenIds = new HashSet<>();
        String expectedParent = expectedTipEntryId;
        long nextRevision = expectedVersion;
        for (SessionEntry entry : newEntries) {
            Objects.requireNonNull(entry, "entry");
            if (!session.sessionId().equals(entry.sessionId())) {
                throw JaException.invalidArgument(
                        "Entry belongs to a different session: " + entry.id());
            }
            if (!seenIds.add(entry.id()) || exists(connection, session.key(), entry.id())) {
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

    /** Materializes seeded message entries, provenance marker, and explicit+derived attachments. */
    public static SeededData buildSeededData(
            SessionKey childKey,
            InitialContextSeed seed,
            List<StoredAttachment> attachments) {
        List<StoredAttachment> explicit = List.copyOf(attachments);
        boolean[] usedExplicit = new boolean[explicit.size()];
        List<StoredAttachment> derived = new ArrayList<>();
        AttachmentWriter writer = attachment -> {
            byte[] bytes;
            try {
                bytes = Base64.getDecoder().decode(
                        Objects.requireNonNull(attachment.base64Data(), "base64Data"));
            } catch (IllegalArgumentException error) {
                throw JaException.invalidAttachment("Invalid base64 attachment payload", error);
            }
            String sha256 = JdbcValues.sha256Hex(bytes);
            String fileName = attachment instanceof DocumentContent document
                    ? document.fileName()
                    : null;
            for (int index = 0; index < explicit.size(); index++) {
                if (usedExplicit[index]) {
                    continue;
                }
                StoredAttachment candidate = explicit.get(index);
                AttachmentRef ref = candidate.reference();
                if (ref.modality() == attachment.modality()
                        && ref.mimeType().equalsIgnoreCase(attachment.mimeType())
                        && Objects.equals(ref.fileName(), fileName)
                        && ref.sizeBytes() == bytes.length
                        && ref.sha256().equalsIgnoreCase(sha256)
                        && Arrays.equals(candidate.content(), bytes)) {
                    usedExplicit[index] = true;
                    return ref;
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
        List<SessionEntry> entries = new ArrayList<>();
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
                    seed.capturedAt()));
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
                .put("capturedAt", seed.capturedAt().toString());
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
                seed.capturedAt()));
        List<StoredAttachment> allAttachments = new ArrayList<>(explicit);
        allAttachments.addAll(derived);
        return new SeededData(List.copyOf(entries), List.copyOf(allAttachments));
    }

    /** Prepared entries and resolved attachments for a seeded child session. */
    public record SeededData(
            List<SessionEntry> entries,
            List<StoredAttachment> attachments) {
        /** Copies lists defensively so callers cannot mutate the prepared seed bundle. */
        public SeededData {
            entries = List.copyOf(entries);
            attachments = List.copyOf(attachments);
        }
    }

    /** Tracks a compaction node while searching backward for its {@code firstKeptEntryId}. */
    private static final class PendingCompaction {
        private final int reversedIndex;
        private final CompactionPayload payload;
        private boolean resolved;
        private int inclusiveOldestReversedIndex;

        private PendingCompaction(int reversedIndex, CompactionPayload payload) {
            this.reversedIndex = reversedIndex;
            this.payload = payload;
        }

        private void resolve(int oldestReversedIndex) {
            this.resolved = true;
            this.inclusiveOldestReversedIndex = oldestReversedIndex;
        }
    }
}
