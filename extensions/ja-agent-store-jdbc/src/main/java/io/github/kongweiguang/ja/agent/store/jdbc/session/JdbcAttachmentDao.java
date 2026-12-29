/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.jdbc.session;

import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.InlineAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * JDBC DAO for binary {@code ja_attachment} rows tied to {@code ja_entry} content blocks.
 *
 * <p>Supports both legacy inline binary persistence ({@code content_data} populated,
 * {@code storage_key = NULL}) and external {@link AttachmentBlobStore} offloading
 * ({@code content_data = NULL}, {@code storage_key} populated). Legacy inline rows remain readable
 * even after switching to an external blob store.
 *
 * <p>Accepts a caller-owned {@link Connection} and never commits or rolls back. External writes
 * participate in thread-scoped compensation via {@link #runWithCompensation(Supplier)} so blobs
 * uploaded before a rolled-back database transaction are deleted on a best-effort basis without
 * ever masking the original failure or deleting previously committed duplicate keys.
 *
 * @author kongweiguang
 */
public final class JdbcAttachmentDao {
    private static final System.Logger LOGGER =
            System.getLogger(JdbcAttachmentDao.class.getName());
    private static final int IO_BUFFER_SIZE = 8192;
    private static final int MAX_STORAGE_KEY_LENGTH = 512;

    private static final String SELECT_META_BY_ID =
            "SELECT attachment_id, modality, mime_type, file_name, size_bytes, sha256 "
                    + "FROM ja_attachment "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND attachment_id = ?";

    private static final String SELECT_FULL_BY_ID =
            "SELECT attachment_id, modality, mime_type, file_name, size_bytes, sha256, "
                    + "content_data, storage_key "
                    + "FROM ja_attachment "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND attachment_id = ?";

    private static final String INSERT_ATTACHMENT =
            "INSERT INTO ja_attachment ("
                    + "tenant_id, user_id, session_id, attachment_id, entry_id, block_index, "
                    + "modality, mime_type, file_name, size_bytes, sha256, "
                    + "content_data, storage_key, created_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String SELECT_ARCHIVED_SESSIONS_WITH_EXTERNAL_BLOBS =
            "SELECT DISTINCT a.tenant_id, a.user_id, a.session_id "
                    + "FROM ja_attachment a "
                    + "JOIN ja_session s "
                    + "ON s.tenant_id = a.tenant_id "
                    + "AND s.user_id = a.user_id "
                    + "AND s.session_id = a.session_id "
                    + "WHERE a.storage_key IS NOT NULL "
                    + "AND s.archived_at_ms IS NOT NULL "
                    + "AND s.archived_at_ms < ?";

    private static final ThreadLocal<List<WrittenBlob>> ACTIVE_WRITES = new ThreadLocal<>();

    private final AttachmentBlobStore blobStore;

    /** Creates an attachment DAO keeping binary payloads inline in {@code ja_attachment}. */
    public JdbcAttachmentDao() {
        this(InlineAttachmentBlobStore.instance());
    }

    /**
     * Creates an attachment DAO using {@code blobStore}, defaulting to
     * {@link InlineAttachmentBlobStore#instance()} when {@code null}.
     */
    public JdbcAttachmentDao(AttachmentBlobStore blobStore) {
        this.blobStore = blobStore == null ? InlineAttachmentBlobStore.instance() : blobStore;
    }

    /**
     * Runs one synchronous database transaction while tracking newly uploaded external blobs so a
     * rollback or uncaught failure triggers best-effort orphan-blob compensation.
     */
    public <T> T runWithCompensation(Supplier<T> action) {
        Objects.requireNonNull(action, "action");
        if (blobStore.isInline()) {
            return action.get();
        }
        List<WrittenBlob> previous = ACTIVE_WRITES.get();
        List<WrittenBlob> written = new ArrayList<>();
        ACTIVE_WRITES.set(written);
        boolean committed = false;
        try {
            T result = action.get();
            committed = true;
            return result;
        } finally {
            if (previous == null) {
                ACTIVE_WRITES.remove();
            } else {
                ACTIVE_WRITES.set(previous);
            }
            if (!committed && !written.isEmpty()) {
                compensateDelete(written);
            }
        }
    }

    /** Validates attachment references and persists new binary rows after entries are inserted. */
    public void validateAndInsert(
            Connection connection,
            SessionKey key,
            List<SessionEntry> batchEntries,
            List<StoredAttachment> attachments,
            Instant now) throws SQLException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(batchEntries, "batchEntries");
        Objects.requireNonNull(attachments, "attachments");
        Objects.requireNonNull(now, "now");

        Map<String, StoredAttachment> batchById = new LinkedHashMap<>();
        Map<String, AttachmentRef> existingMetaCache = new HashMap<>();
        for (StoredAttachment attachment : attachments) {
            Objects.requireNonNull(attachment, "attachment");
            AttachmentRef ref = attachment.reference();
            StoredAttachment duplicate = batchById.putIfAbsent(ref.attachmentId(), attachment);
            if (duplicate != null && !duplicate.reference().equals(ref)) {
                throw JaException.invalidAttachment(
                        "Duplicate conflicting attachment id in batch: " + ref.attachmentId());
            }
            AttachmentRef existing = findMetadataCached(
                    connection, key, ref.attachmentId(), existingMetaCache);
            if (existing != null && !existing.equals(ref)) {
                throw JaException.invalidAttachment(
                        "Conflicting attachment metadata for id: " + ref.attachmentId());
            }
        }

        Map<String, EntryBlockLocation> firstLocationById = new LinkedHashMap<>();
        for (SessionEntry entry : batchEntries) {
            if (entry.type() != EntryType.MESSAGE) {
                continue;
            }
            List<AttachmentRef> refs = MessageCodec.extractAttachmentRefs(entry.payload());
            if (refs.isEmpty()) {
                continue;
            }
            Map<String, Integer> blockIndices = resolveContentBlockIndices(entry.payload());
            for (int ordinal = 0; ordinal < refs.size(); ordinal++) {
                AttachmentRef ref = refs.get(ordinal);
                StoredAttachment fromBatch = batchById.get(ref.attachmentId());
                AttachmentRef known = fromBatch != null
                        ? fromBatch.reference()
                        : findMetadataCached(connection, key, ref.attachmentId(), existingMetaCache);
                if (known == null) {
                    throw JaException.invalidAttachment(
                            "Entry '" + entry.id() + "' references unknown attachment: "
                                    + ref.attachmentId());
                }
                if (!known.equals(ref)) {
                    throw JaException.invalidAttachment(
                            "Entry '" + entry.id()
                                    + "' attachment reference mismatches stored metadata: "
                                    + ref.attachmentId());
                }
                int blockIndex = blockIndices.getOrDefault(ref.attachmentId(), ordinal);
                firstLocationById.putIfAbsent(
                        ref.attachmentId(), new EntryBlockLocation(entry.id(), blockIndex));
            }
        }

        List<PendingInsert> toInsert = new ArrayList<>();
        for (StoredAttachment attachment : batchById.values()) {
            AttachmentRef ref = attachment.reference();
            if (existingMetaCache.get(ref.attachmentId()) != null) {
                continue;
            }
            EntryBlockLocation location = firstLocationById.get(ref.attachmentId());
            if (location == null) {
                throw JaException.invalidAttachment(
                        "Attachment '" + ref.attachmentId()
                                + "' must be referenced by a MESSAGE entry in the same batch");
            }
            toInsert.add(new PendingInsert(attachment, location));
        }
        if (toInsert.isEmpty()) {
            return;
        }

        if (blobStore.isInline()) {
            insertRows(connection, key, toInsert, List.of(), now);
            return;
        }

        List<WrittenBlob> outerTracker = ACTIVE_WRITES.get();
        List<WrittenBlob> localTracker = new ArrayList<>();
        List<WrittenBlob> activeTracker = outerTracker != null ? outerTracker : localTracker;
        List<String> storageKeys = new ArrayList<>(toInsert.size());
        boolean succeeded = false;
        try {
            for (PendingInsert item : toInsert) {
                AttachmentRef ref = item.attachment().reference();
                String storageKey = putExternalBlob(key, ref, item.attachment().content());
                activeTracker.add(new WrittenBlob(key, storageKey));
                storageKeys.add(storageKey);
            }
            insertRows(connection, key, toInsert, storageKeys, now);
            succeeded = true;
        } finally {
            if (!succeeded && outerTracker == null && !localTracker.isEmpty()) {
                compensateDelete(localTracker);
            }
        }
    }

    /** Validates entry attachment references without inserting any binary payloads. */
    public void validateEntryReferences(
            Connection connection, SessionKey key, List<SessionEntry> batchEntries)
            throws SQLException {
        validateAndInsert(connection, key, batchEntries, List.of(), Instant.EPOCH);
    }

    /**
     * Loads a full stored attachment payload scoped by session and attachment identity, verifying
     * byte length and SHA-256 integrity through {@link StoredAttachment}.
     */
    public Optional<StoredAttachment> find(
            Connection connection, SessionKey key, String attachmentId) throws SQLException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_FULL_BY_ID)) {
            JdbcValues.bindSessionKey(statement, 1, key);
            statement.setString(4, attachmentId);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                AttachmentRef ref = mapMetadata(rows);
                String storageKey = rows.getString("storage_key");
                if (storageKey != null && !storageKey.isBlank()) {
                    if (blobStore.isInline()) {
                        throw JaException.internalError(
                                "External attachment blob store is required to read attachment: "
                                        + ref.attachmentId(),
                                null);
                    }
                    byte[] externalBytes = blobStore.get(key, storageKey).orElseThrow(() ->
                            JaException.internalError(
                                    "External attachment blob is missing for attachment: "
                                            + ref.attachmentId(),
                                    null));
                    return Optional.of(new StoredAttachment(ref, externalBytes));
                }
                byte[] inlineBytes = readNullableBinary(rows, "content_data");
                if (inlineBytes == null) {
                    throw JaException.internalError(
                            "Corrupt attachment row without inline content or storage key: "
                                    + ref.attachmentId(),
                            null);
                }
                return Optional.of(new StoredAttachment(ref, inlineBytes));
            }
        }
    }

    /** Loads attachment metadata only, avoiding binary materialization during validation. */
    public Optional<AttachmentRef> findMetadata(
            Connection connection, SessionKey key, String attachmentId) throws SQLException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_META_BY_ID)) {
            JdbcValues.bindSessionKey(statement, 1, key);
            statement.setString(4, attachmentId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapMetadata(rows)) : Optional.empty();
            }
        }
    }

    /**
     * Finds distinct archived sessions before {@code cutoff} that own at least one external blob
     * row so post-commit retention purge can clean up only deleted sessions' blobs.
     */
    public List<SessionKey> findArchivedSessionsWithExternalBlobs(
            Connection connection, Instant cutoff) throws SQLException {
        Objects.requireNonNull(cutoff, "cutoff");
        List<SessionKey> keys = new ArrayList<>();
        try (PreparedStatement statement =
                connection.prepareStatement(SELECT_ARCHIVED_SESSIONS_WITH_EXTERNAL_BLOBS)) {
            statement.setLong(1, cutoff.toEpochMilli());
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    keys.add(JdbcValues.readSessionKey(rows));
                }
            }
        }
        return List.copyOf(keys);
    }

    private void insertRows(
            Connection connection,
            SessionKey key,
            List<PendingInsert> toInsert,
            List<String> storageKeys,
            Instant now) throws SQLException {
        boolean external = !storageKeys.isEmpty();
        try (PreparedStatement statement = connection.prepareStatement(INSERT_ATTACHMENT)) {
            for (int index = 0; index < toInsert.size(); index++) {
                PendingInsert item = toInsert.get(index);
                AttachmentRef ref = item.attachment().reference();
                EntryBlockLocation location = item.location();
                JdbcValues.bindSessionKey(statement, 1, key);
                statement.setString(4, ref.attachmentId());
                statement.setString(5, location.entryId());
                statement.setInt(6, location.blockIndex());
                statement.setString(7, ref.modality().name());
                statement.setString(8, ref.mimeType());
                JdbcValues.setNullableString(statement, 9, ref.fileName());
                statement.setLong(10, ref.sizeBytes());
                statement.setString(11, ref.sha256());
                if (external) {
                    statement.setNull(12, Types.BINARY);
                    statement.setString(13, storageKeys.get(index));
                } else {
                    statement.setBytes(12, item.attachment().content());
                    statement.setNull(13, Types.VARCHAR);
                }
                statement.setLong(14, now.toEpochMilli());
                statement.executeUpdate();
            }
        }
    }

    private String putExternalBlob(SessionKey key, AttachmentRef ref, byte[] content) {
        String storageKey = blobStore.put(key, ref, content);
        if (storageKey == null || storageKey.isBlank()) {
            throw JaException.internalError(
                    "AttachmentBlobStore returned blank storage key for attachment: "
                            + ref.attachmentId(),
                    null);
        }
        if (storageKey.length() > MAX_STORAGE_KEY_LENGTH) {
            try {
                blobStore.delete(key, storageKey);
            } catch (RuntimeException cleanupError) {
                LOGGER.log(
                        System.Logger.Level.WARNING,
                        "Failed to delete oversized-key orphan blob for attachment "
                                + ref.attachmentId()
                                + " (" + cleanupError.getClass().getSimpleName() + ")");
            }
            throw JaException.internalError(
                    "AttachmentBlobStore returned storage key exceeding "
                            + MAX_STORAGE_KEY_LENGTH + " characters for attachment: "
                            + ref.attachmentId(),
                    null);
        }
        return storageKey;
    }

    /** Deletes newly written orphan blobs in reverse order without masking the primary failure. */
    private void compensateDelete(List<WrittenBlob> written) {
        for (int index = written.size() - 1; index >= 0; index--) {
            WrittenBlob item = written.get(index);
            try {
                blobStore.delete(item.sessionKey(), item.storageKey());
            } catch (RuntimeException cleanupError) {
                LOGGER.log(
                        System.Logger.Level.WARNING,
                        "Failed to compensate-delete orphan attachment blob ("
                                + cleanupError.getClass().getSimpleName() + ")");
            }
        }
    }

    private AttachmentRef findMetadataCached(
            Connection connection,
            SessionKey key,
            String attachmentId,
            Map<String, AttachmentRef> cache) throws SQLException {
        if (cache.containsKey(attachmentId)) {
            return cache.get(attachmentId);
        }
        AttachmentRef loaded = findMetadata(connection, key, attachmentId).orElse(null);
        cache.put(attachmentId, loaded);
        return loaded;
    }

    /** Reads a nullable BLOB/BYTEA/LONGBLOB column, returning {@code null} for SQL {@code NULL}. */
    private static byte[] readNullableBinary(ResultSet row, String column) throws SQLException {
        try (InputStream stream = row.getBinaryStream(column)) {
            if (stream != null) {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                byte[] buffer = new byte[IO_BUFFER_SIZE];
                int count;
                while ((count = stream.read(buffer)) >= 0) {
                    output.write(buffer, 0, count);
                }
                return output.toByteArray();
            }
        } catch (IOException error) {
            throw new SQLException("Failed to read binary column", error);
        }
        return row.getBytes(column);
    }

    private static Map<String, Integer> resolveContentBlockIndices(JsonValue payload) {
        Map<String, Integer> result = new HashMap<>();
        if (!(payload instanceof JsonObject object)) {
            return result;
        }
        JsonValue content = object.get("content");
        if (!(content instanceof JsonArray array)) {
            return result;
        }
        List<JsonValue> blocks = array.values();
        for (int index = 0; index < blocks.size(); index++) {
            JsonValue block = blocks.get(index);
            if (!(block instanceof JsonObject blockObject)) {
                continue;
            }
            if (blockObject.get("type") instanceof JsonString type
                    && "attachment".equals(type.value())) {
                AttachmentRef ref = StoreRecordCodec.attachmentRefFromJson(blockObject);
                result.putIfAbsent(ref.attachmentId(), index);
            }
        }
        return result;
    }

    private static AttachmentRef mapMetadata(ResultSet row) throws SQLException {
        return new AttachmentRef(
                row.getString("attachment_id"),
                MediaModality.valueOf(row.getString("modality")),
                row.getString("mime_type"),
                row.getString("file_name"),
                row.getLong("size_bytes"),
                row.getString("sha256"));
    }

    /** First entry and content-block coordinate owning an attachment row. */
    private record EntryBlockLocation(String entryId, int blockIndex) {
    }

    /** Validated attachment paired with its resolved entry block coordinate. */
    private record PendingInsert(StoredAttachment attachment, EntryBlockLocation location) {
    }

    /** Newly written external blob tracked for rollback compensation. */
    private record WrittenBlob(SessionKey sessionKey, String storageKey) {
    }
}
