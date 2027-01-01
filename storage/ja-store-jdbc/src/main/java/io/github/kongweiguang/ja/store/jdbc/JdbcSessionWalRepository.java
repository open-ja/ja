/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.memory.SessionState;
import io.github.kongweiguang.ja.agent.store.memory.SessionStoreJson;
import io.github.kongweiguang.ja.agent.store.wal.SessionIndexEntry;
import io.github.kongweiguang.ja.agent.store.wal.SessionWalRepository;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.math.BigDecimal;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.Function;
import javax.sql.DataSource;

/**
 * ACID 5-table JDBC {@link SessionWalRepository} backing {@link JdbcAgentStore}.
 *
 * <p>Serializes per-session mutations via {@code SELECT next_seq FROM ja_session_index ... FOR UPDATE},
 * replays ordered {@code ja_session_wal} rows via {@link SessionStoreJson#replayLines}, and reuses
 * an active thread-local transaction connection during cross-session admission and retention scans
 * so sibling reads never block or deadlock on outer row locks.
 *
 * <p>Supports both inline {@code payload_bytes} BLOB storage and optional external
 * {@link AttachmentBlobStore} offload with rollback orphan-blob compensation and post-commit
 * session blob cleanup.
 *
 * @author kongweiguang
 */
final class JdbcSessionWalRepository implements SessionWalRepository {
    private static final System.Logger LOGGER =
            System.getLogger(JdbcSessionWalRepository.class.getName());
    private static final int MAX_BLOB_REF_LENGTH = 512;

    private static final Comparator<SessionKey> SESSION_KEY_ORDER = Comparator
            .comparing(SessionKey::tenantId)
            .thenComparing(SessionKey::userId)
            .thenComparing(SessionKey::sessionId);

    private static final String SELECT_INDEX_NEXT_SEQ =
            "SELECT next_seq FROM ja_session_index "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String INDEX_COLUMNS =
            "tenant_id, user_id, session_id, version, tip_entry_id, active_run_id, title, "
                    + "metadata_json, created_at, updated_at, archived_at, "
                    + "active_runs, waiting_runs, unknown_outcome_runs, has_pending_work, "
                    + "has_open_suspension, parent_session_ids_json, cost_json";
    private static final String INSERT_INDEX =
            "INSERT INTO ja_session_index (" + INDEX_COLUMNS + ", next_seq) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    private static final String UPDATE_INDEX =
            "UPDATE ja_session_index SET "
                    + "version = ?, tip_entry_id = ?, active_run_id = ?, title = ?, "
                    + "metadata_json = ?, updated_at = ?, archived_at = ?, "
                    + "active_runs = ?, waiting_runs = ?, unknown_outcome_runs = ?, "
                    + "has_pending_work = ?, has_open_suspension = ?, "
                    + "parent_session_ids_json = ?, cost_json = ?, next_seq = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String DELETE_INDEX =
            "DELETE FROM ja_session_index WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String SELECT_ALL_INDEX =
            "SELECT " + INDEX_COLUMNS + " FROM ja_session_index";
    private static final String SELECT_SNAPSHOT_BY_KEY =
            "SELECT tenant_id, user_id, session_id, version, tip_entry_id, active_run_id, title, "
                    + "metadata_json, created_at, updated_at, archived_at "
                    + "FROM ja_session_index WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String SELECT_SNAPSHOTS_PARTITION =
            "SELECT tenant_id, user_id, session_id, version, tip_entry_id, active_run_id, title, "
                    + "metadata_json, created_at, updated_at, archived_at "
                    + "FROM ja_session_index WHERE tenant_id = ? AND user_id = ? "
                    + "ORDER BY updated_at DESC, session_id ASC LIMIT ? OFFSET ?";
    private static final String SELECT_SNAPSHOTS_ALL =
            "SELECT tenant_id, user_id, session_id, version, tip_entry_id, active_run_id, title, "
                    + "metadata_json, created_at, updated_at, archived_at "
                    + "FROM ja_session_index "
                    + "ORDER BY updated_at DESC, tenant_id ASC, user_id ASC, session_id ASC LIMIT ? OFFSET ?";
    private static final String SELECT_PENDING_INDEX =
            SELECT_ALL_INDEX + " WHERE has_pending_work <> 0";
    private static final String SELECT_OPEN_SUSPENSION_INDEX =
            SELECT_ALL_INDEX + " WHERE has_open_suspension <> 0";
    private static final String SELECT_ARCHIVED_BEFORE_INDEX =
            SELECT_ALL_INDEX + " WHERE archived_at IS NOT NULL AND archived_at < ? "
                    + "ORDER BY archived_at ASC, tenant_id ASC, user_id ASC, session_id ASC";
    private static final String SELECT_CHILD_CANDIDATE_INDEX =
            SELECT_ALL_INDEX + " WHERE tenant_id = ? AND user_id = ? "
                    + "AND parent_session_ids_json <> '[]'";
    private static final String SELECT_SUMMARY_COUNTS =
            "SELECT COALESCE(SUM(active_runs), 0), COALESCE(SUM(waiting_runs), 0), "
                    + "COALESCE(SUM(unknown_outcome_runs), 0) FROM ja_session_index";
    private static final String SELECT_SUMMARY_COSTS =
            "SELECT cost_json FROM ja_session_index WHERE cost_json <> '{}'";

    private static final String SELECT_WAL_LINES =
            "SELECT line_json FROM ja_session_wal "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? ORDER BY seq ASC";
    private static final String INSERT_WAL_LINE =
            "INSERT INTO ja_session_wal (tenant_id, user_id, session_id, seq, line_json) "
                    + "VALUES (?, ?, ?, ?, ?)";
    private static final String DELETE_WAL_LINES =
            "DELETE FROM ja_session_wal WHERE tenant_id = ? AND user_id = ? AND session_id = ?";

    private static final String SELECT_ATTACHMENT_META =
            "SELECT attachment_id, modality, mime_type, file_name, size_bytes, sha256 "
                    + "FROM ja_session_attachment "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND attachment_id = ?";
    private static final String SELECT_ATTACHMENT_FULL =
            "SELECT attachment_id, modality, mime_type, file_name, size_bytes, sha256, "
                    + "blob_ref, payload_bytes "
                    + "FROM ja_session_attachment "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND attachment_id = ?";
    private static final String INSERT_ATTACHMENT =
            "INSERT INTO ja_session_attachment ("
                    + "tenant_id, user_id, session_id, attachment_id, modality, mime_type, "
                    + "file_name, size_bytes, sha256, blob_ref, payload_bytes, created_at"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    private static final String DELETE_ATTACHMENTS =
            "DELETE FROM ja_session_attachment WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String DELETE_TOOL_OUTPUTS =
            "DELETE FROM ja_tool_output WHERE tenant_id = ? AND user_id = ? AND session_id = ?";

    private static final ThreadLocal<TxContext> ACTIVE_TX = new ThreadLocal<>();

    private final DataSource dataSource;
    private final JsonCodec jsonCodec;
    private final Clock clock;
    private final AttachmentBlobStore blobStore;
    private final long idleTransactionTimeoutMs;

    /** Creates a repository backed by {@code dataSource} and optional {@code blobStore}. */
    JdbcSessionWalRepository(
            DataSource dataSource,
            JsonCodec jsonCodec,
            Clock clock,
            AttachmentBlobStore blobStore) {
        this(
                dataSource,
                jsonCodec,
                clock,
                blobStore,
                JdbcTransactions.DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS);
    }

    /** Creates a repository with an explicit clock (or DB authoritative clock when {@code null}). */
    JdbcSessionWalRepository(
            DataSource dataSource,
            JsonCodec jsonCodec,
            Clock clock,
            AttachmentBlobStore blobStore,
            long idleTransactionTimeoutMs) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.jsonCodec = Objects.requireNonNull(jsonCodec, "jsonCodec");
        this.clock = clock != null ? clock : new DatabaseClock(ZoneOffset.UTC);
        this.blobStore = blobStore;
        this.idleTransactionTimeoutMs = idleTransactionTimeoutMs;
    }

    /** Builds the {@code ja_session_index} row-lock query for the requested lock flags. */
    static String lockIndexSql(boolean forUpdate, boolean skipLocked) {
        if (!forUpdate) {
            return SELECT_INDEX_NEXT_SEQ;
        }
        return skipLocked ? SELECT_INDEX_NEXT_SEQ + " FOR UPDATE SKIP LOCKED"
                : SELECT_INDEX_NEXT_SEQ + " FOR UPDATE";
    }

    @Override
    public Clock clock() {
        return clock;
    }

    @Override
    public <T> T withSessionLock(SessionKey key, Function<SessionHandle, T> action) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(action, "action");
        return inWritableTx("session lock", tx -> action.apply(new SqlSessionHandle(tx, key, true, false)));
    }

    @Override
    public <T> Optional<T> tryWithSessionLock(SessionKey key, Function<SessionHandle, T> action) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(action, "action");
        return inWritableTx("try session lock", tx -> {
            SqlSessionHandle handle = new SqlSessionHandle(
                    tx, key, true, tx.dialect.supportsSkipLocked());
            if (!handle.tryEnsureLocked()) {
                return Optional.empty();
            }
            return Optional.ofNullable(action.apply(handle));
        });
    }

    @Override
    public <T> T withSessionLockReadOnly(SessionKey key, Function<SessionHandle, T> action) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(action, "action");
        TxContext current = ACTIVE_TX.get();
        if (current != null) {
            // Reuse active transaction so sibling scans inside child admission / retention purge
            // never block against row locks held by the current thread.
            return action.apply(new SqlSessionHandle(current, key, false));
        }
        return JdbcTransactions.readSnapshot(dataSource, "read session", connection -> {
            TxContext readTx = new TxContext(connection, JdbcDialect.detect(connection), false);
            ACTIVE_TX.set(readTx);
            try {
                return action.apply(new SqlSessionHandle(readTx, key, false));
            } finally {
                ACTIVE_TX.remove();
            }
        });
    }

    @Override
    public <T> T withChildAdmissionLock(
            SessionKey parentKey,
            SessionKey childKey,
            BiFunction<SessionHandle, SessionHandle, T> action) {
        Objects.requireNonNull(parentKey, "parentKey");
        Objects.requireNonNull(childKey, "childKey");
        Objects.requireNonNull(action, "action");
        return inWritableTx("child admission lock", tx -> {
            SqlSessionHandle parentHandle = new SqlSessionHandle(tx, parentKey, true);
            SqlSessionHandle childHandle = new SqlSessionHandle(tx, childKey, true);
            if (parentKey.equals(childKey)) {
                parentHandle.ensureLocked();
                childHandle.copyLockFrom(parentHandle);
            } else if (SESSION_KEY_ORDER.compare(parentKey, childKey) < 0) {
                parentHandle.ensureLocked();
                childHandle.ensureLocked();
            } else {
                childHandle.ensureLocked();
                parentHandle.ensureLocked();
            }
            return action.apply(parentHandle, childHandle);
        });
    }

    @Override
    public <T> T withRetentionPurgeGuard(
            SessionKey candidateKey, Object scanSnapshot, Function<Boolean, T> action) {
        Objects.requireNonNull(candidateKey, "candidateKey");
        Objects.requireNonNull(action, "action");
        return inWritableTx("retention purge guard", tx -> action.apply(Boolean.TRUE));
    }

    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        return withReadableConnection("find attachment", connection ->
                JdbcValues.queryOne(connection, SELECT_ATTACHMENT_FULL, s -> {
                    JdbcValues.bindSessionKey(s, 1, key);
                    s.setString(4, attachmentId);
                }, rows -> {
                    AttachmentRef ref = readAttachmentMeta(rows);
                    String blobRef = rows.getString("blob_ref");
                    byte[] bytes;
                    if (blobRef != null && !blobRef.isBlank()) {
                        if (blobStore == null) {
                            throw JaException.internalError(
                                    "External attachment blob store is not configured for attachment: "
                                            + ref.attachmentId(),
                                    null);
                        }
                        bytes = blobStore.get(key, blobRef).orElseThrow(() ->
                                JaException.internalError(
                                        "External attachment blob is missing for attachment: "
                                                + ref.attachmentId(),
                                        null));
                    } else {
                        bytes = rows.getBytes("payload_bytes");
                        if (bytes == null) {
                            throw JaException.internalError(
                                    "Corrupt attachment row without blob_ref or payload_bytes: "
                                            + ref.attachmentId(),
                                    null);
                        }
                    }
                    verifyAttachmentIntegrity(ref, bytes);
                    return new StoredAttachment(ref, bytes);
                }));
    }

    /** Verifies byte length and SHA-256 digest on read so corrupted payloads fail fast. */
    private static void verifyAttachmentIntegrity(AttachmentRef ref, byte[] bytes) {
        if (bytes.length != ref.sizeBytes()) {
            throw JaException.internalError(
                    "Attachment size mismatch for " + ref.attachmentId()
                            + ": expected " + ref.sizeBytes() + " but got " + bytes.length,
                    null);
        }
        String actualSha256 = sha256Hex(bytes);
        if (!actualSha256.equalsIgnoreCase(ref.sha256())) {
            throw JaException.internalError(
                    "Attachment SHA-256 digest mismatch for " + ref.attachmentId(), null);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw JaException.internalError("SHA-256 is unavailable", error);
        }
    }

    @Override
    public List<SessionIndexEntry> listSessionIndex() {
        return withReadableConnection("list session index", connection ->
                JdbcValues.queryList(connection, SELECT_ALL_INDEX, this::readIndexEntry));
    }

    @Override
    public Optional<io.github.kongweiguang.ja.agent.session.SessionSnapshot> findSessionSnapshot(
            SessionKey key) {
        Objects.requireNonNull(key, "key");
        return withReadableConnection("find session snapshot", connection ->
                JdbcValues.queryOne(
                        connection,
                        SELECT_SNAPSHOT_BY_KEY,
                        s -> JdbcValues.bindSessionKey(s, 1, key),
                        this::readSnapshot));
    }

    @Override
    public List<io.github.kongweiguang.ja.agent.session.SessionSnapshot> listSessionSnapshots(
            String tenantId, String userId, int limit, int offset) {
        return withReadableConnection("list session snapshots", connection ->
                JdbcValues.queryList(
                        connection,
                        SELECT_SNAPSHOTS_PARTITION,
                        s -> {
                            s.setString(1, tenantId);
                            s.setString(2, userId);
                            s.setInt(3, limit);
                            s.setInt(4, offset);
                        },
                        this::readSnapshot));
    }

    @Override
    public List<io.github.kongweiguang.ja.agent.session.SessionSnapshot> listAllSessionSnapshots(
            int limit, int offset) {
        return withReadableConnection("list all session snapshots", connection ->
                JdbcValues.queryList(
                        connection,
                        SELECT_SNAPSHOTS_ALL,
                        s -> {
                            s.setInt(1, limit);
                            s.setInt(2, offset);
                        },
                        this::readSnapshot));
    }

    @Override
    public List<SessionIndexEntry> listPendingWorkSessionIndex() {
        return withReadableConnection("list pending work index", connection ->
                JdbcValues.queryList(connection, SELECT_PENDING_INDEX, this::readIndexEntry));
    }

    @Override
    public List<SessionIndexEntry> listOpenSuspensionSessionIndex() {
        return withReadableConnection("list open suspension index", connection ->
                JdbcValues.queryList(connection, SELECT_OPEN_SUSPENSION_INDEX, this::readIndexEntry));
    }

    @Override
    public List<SessionIndexEntry> listArchivedSessionIndexBefore(Instant cutoff) {
        Objects.requireNonNull(cutoff, "cutoff");
        return withReadableConnection("list archived index", connection ->
                JdbcValues.queryList(
                        connection,
                        SELECT_ARCHIVED_BEFORE_INDEX,
                        s -> s.setLong(1, cutoff.toEpochMilli()),
                        this::readIndexEntry));
    }

    @Override
    public List<SessionIndexEntry> listChildCandidateSessionIndex(String tenantId, String userId) {
        return withReadableConnection("list child candidate index", connection ->
                JdbcValues.queryList(
                        connection,
                        SELECT_CHILD_CANDIDATE_INDEX,
                        s -> {
                            s.setString(1, tenantId);
                            s.setString(2, userId);
                        },
                        this::readIndexEntry));
    }

    @Override
    public Optional<RunStateSummary> fastRunStateSummary() {
        TxContext current = ACTIVE_TX.get();
        if (current != null) {
            try {
                return Optional.of(queryRunStateSummary(current.connection));
            } catch (SQLException error) {
                throw JdbcTransactions.storage("summarize run states", error);
            }
        }
        return Optional.of(JdbcTransactions.readSnapshot(
                dataSource, "summarize run states", this::queryRunStateSummary));
    }

    private RunStateSummary queryRunStateSummary(Connection connection) throws SQLException {
        int[] counts = JdbcValues.queryOne(
                connection,
                SELECT_SUMMARY_COUNTS,
                rows -> new int[] {rows.getInt(1), rows.getInt(2), rows.getInt(3)})
                .orElseGet(() -> new int[] {0, 0, 0});
        List<String> costRows = JdbcValues.queryList(
                connection,
                SELECT_SUMMARY_COSTS,
                rows -> JdbcValues.readLargeText(rows, "cost_json"));
        Map<String, BigDecimal> totals = new TreeMap<>();
        for (String costJson : costRows) {
            for (Map.Entry<String, BigDecimal> entry : decodeCostMap(costJson).entrySet()) {
                totals.merge(entry.getKey(), entry.getValue(), BigDecimal::add);
            }
        }
        return new RunStateSummary(counts[0], counts[1], counts[2], totals);
    }

    private <T> T inWritableTx(String action, Function<TxContext, T> work) {
        TxContext existing = ACTIVE_TX.get();
        if (existing != null) {
            if (!existing.writable) {
                throw new IllegalStateException(
                        "Cannot execute writable action '" + action + "' inside a read-only transaction");
            }
            return work.apply(existing);
        }
        TxContext[] holder = new TxContext[1];
        boolean committed = false;
        try {
            T result = JdbcTransactions.execute(dataSource, action, connection -> {
                JdbcDialect dialect = JdbcDialect.detect(connection);
                Long initialDbNowMs = dialect == JdbcDialect.POSTGRESQL
                        ? JdbcTransactions.initWritablePostgresSession(connection, idleTransactionTimeoutMs)
                        : null;
                TxContext tx = new TxContext(connection, dialect, true, initialDbNowMs);
                holder[0] = tx;
                ACTIVE_TX.set(tx);
                try {
                    return work.apply(tx);
                } finally {
                    ACTIVE_TX.remove();
                }
            });
            committed = true;
            return result;
        } finally {
            TxContext tx = holder[0];
            if (tx != null) {
                if (committed) {
                    deleteSessionsBestEffort(tx.deletedSessions);
                } else {
                    compensateDeleteBlobs(tx.writtenBlobs);
                }
            }
        }
    }

    private <T> T withReadableConnection(String action, JdbcTransactions.Work<T> work) {
        TxContext existing = ACTIVE_TX.get();
        if (existing != null) {
            try {
                return work.run(existing.connection);
            } catch (SQLException error) {
                throw JdbcTransactions.storage(action, error);
            }
        }
        return JdbcTransactions.read(dataSource, action, work);
    }

    private io.github.kongweiguang.ja.agent.session.SessionSnapshot readSnapshot(ResultSet rows)
            throws SQLException {
        return new io.github.kongweiguang.ja.agent.session.SessionSnapshot(
                JdbcValues.readSessionKey(rows),
                rows.getLong("version"),
                rows.getString("tip_entry_id"),
                rows.getString("active_run_id"),
                rows.getString("title"),
                decodeMetadataMap(JdbcValues.readLargeText(rows, "metadata_json")),
                JdbcValues.getInstantMs(rows, "created_at"),
                JdbcValues.getInstantMs(rows, "updated_at"),
                JdbcValues.getNullableInstantMs(rows, "archived_at"));
    }

    private SessionIndexEntry readIndexEntry(ResultSet rows) throws SQLException {
        return new SessionIndexEntry(
                readSnapshot(rows),
                rows.getInt("active_runs"),
                rows.getInt("waiting_runs"),
                rows.getInt("unknown_outcome_runs"),
                rows.getInt("has_pending_work") != 0,
                rows.getInt("has_open_suspension") != 0,
                decodeParentIds(JdbcValues.readLargeText(rows, "parent_session_ids_json")),
                decodeCostMap(JdbcValues.readLargeText(rows, "cost_json")));
    }

    private String encodeMetadataMap(Map<String, String> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return "{}";
        }
        return jsonCodec.toJson(metadata);
    }

    private Map<String, String> decodeMetadataMap(String json) {
        if (json == null || json.isBlank() || "{}".equals(json)) {
            return Map.of();
        }
        Map<String, Object> object = jsonCodec.parseObject(json);
        if (object.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, String> result = LinkedHashMap.newLinkedHashMap(object.size());
        for (Map.Entry<String, Object> entry : object.entrySet()) {
            if (entry.getValue() instanceof String s) {
                result.put(entry.getKey(), s);
            }
        }
        return result;
    }

    private String encodeParentIds(Set<String> parentIds) {
        if (parentIds == null || parentIds.isEmpty()) {
            return "[]";
        }
        return jsonCodec.toJson(new ArrayList<>(parentIds));
    }

    private Set<String> decodeParentIds(String json) {
        if (json == null || json.isBlank() || "[]".equals(json)) {
            return Set.of();
        }
        Object parsed = jsonCodec.parse(json);
        if (!(parsed instanceof List<?> list) || list.isEmpty()) {
            return Set.of();
        }
        TreeSet<String> result = new TreeSet<>();
        for (Object item : list) {
            if (item instanceof String s && !s.isBlank()) {
                result.add(s);
            }
        }
        return result;
    }

    private String encodeCostMap(Map<String, BigDecimal> costs) {
        if (costs == null || costs.isEmpty()) {
            return "{}";
        }
        Map<String, Object> encoded = LinkedHashMap.newLinkedHashMap(costs.size());
        for (Map.Entry<String, BigDecimal> entry : costs.entrySet()) {
            encoded.put(entry.getKey(), entry.getValue().toPlainString());
        }
        return jsonCodec.toJson(encoded);
    }

    private Map<String, BigDecimal> decodeCostMap(String json) {
        if (json == null || json.isBlank() || "{}".equals(json)) {
            return Map.of();
        }
        Map<String, Object> object = jsonCodec.parseObject(json);
        if (object.isEmpty()) {
            return Map.of();
        }
        TreeMap<String, BigDecimal> result = new TreeMap<>();
        for (Map.Entry<String, Object> entry : object.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof String s) {
                result.put(entry.getKey(), new BigDecimal(s));
            } else if (value instanceof Number n) {
                result.put(entry.getKey(), JsonMaps.toBigDecimal(n));
            }
        }
        return result;
    }

    private void insertAttachments(
            TxContext tx, SessionKey key, List<StoredAttachment> attachments, Instant now)
            throws SQLException {
        if (attachments == null || attachments.isEmpty()) {
            return;
        }
        Map<String, StoredAttachment> deduplicated = new LinkedHashMap<>();
        for (StoredAttachment attachment : attachments) {
            Objects.requireNonNull(attachment, "attachment");
            AttachmentRef ref = attachment.reference();
            StoredAttachment previous = deduplicated.putIfAbsent(ref.attachmentId(), attachment);
            if (previous != null && !previous.reference().equals(ref)) {
                throw JaException.invalidAttachment(
                        "Duplicate conflicting attachment id in batch: " + ref.attachmentId());
            }
        }
        List<StoredAttachment> toInsert = new ArrayList<>();
        for (StoredAttachment attachment : deduplicated.values()) {
            AttachmentRef ref = attachment.reference();
            Optional<AttachmentRef> existing = findAttachmentMeta(tx.connection, key, ref.attachmentId());
            if (existing.isPresent()) {
                if (!existing.get().equals(ref)) {
                    throw JaException.invalidAttachment(
                            "Conflicting attachment metadata for id: " + ref.attachmentId());
                }
                continue;
            }
            toInsert.add(attachment);
        }
        if (toInsert.isEmpty()) {
            return;
        }
        try (PreparedStatement statement = tx.connection.prepareStatement(INSERT_ATTACHMENT)) {
            long createdAtMs = now.toEpochMilli();
            for (StoredAttachment attachment : toInsert) {
                AttachmentRef ref = attachment.reference();
                String blobRef = null;
                byte[] inlineBytes = null;
                if (blobStore != null) {
                    blobRef = putExternalBlob(key, ref, attachment.content());
                    tx.writtenBlobs.add(new WrittenBlob(key, blobRef));
                } else {
                    inlineBytes = attachment.content();
                }
                JdbcValues.bindSessionKey(statement, 1, key);
                statement.setString(4, ref.attachmentId());
                statement.setString(5, ref.modality().name());
                statement.setString(6, ref.mimeType());
                JdbcValues.setNullableString(statement, 7, ref.fileName());
                statement.setLong(8, ref.sizeBytes());
                statement.setString(9, ref.sha256());
                JdbcValues.setNullableString(statement, 10, blobRef);
                statement.setBytes(11, inlineBytes);
                statement.setLong(12, createdAtMs);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private Optional<AttachmentRef> findAttachmentMeta(
            Connection connection, SessionKey key, String attachmentId) throws SQLException {
        return JdbcValues.queryOne(connection, SELECT_ATTACHMENT_META, s -> {
            JdbcValues.bindSessionKey(s, 1, key);
            s.setString(4, attachmentId);
        }, JdbcSessionWalRepository::readAttachmentMeta);
    }

    private static AttachmentRef readAttachmentMeta(ResultSet rows) throws SQLException {
        return new AttachmentRef(
                rows.getString("attachment_id"),
                MediaModality.valueOf(rows.getString("modality")),
                rows.getString("mime_type"),
                rows.getString("file_name"),
                rows.getLong("size_bytes"),
                rows.getString("sha256"));
    }

    private String putExternalBlob(SessionKey key, AttachmentRef ref, byte[] content) {
        String storageKey = blobStore.put(key, ref, content);
        if (storageKey == null || storageKey.isBlank()) {
            throw JaException.internalError(
                    "AttachmentBlobStore returned blank storage key for attachment: "
                            + ref.attachmentId(),
                    null);
        }
        if (storageKey.length() > MAX_BLOB_REF_LENGTH) {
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
                            + MAX_BLOB_REF_LENGTH + " characters for attachment: "
                            + ref.attachmentId(),
                    null);
        }
        return storageKey;
    }

    private void compensateDeleteBlobs(List<WrittenBlob> written) {
        if (blobStore == null || written.isEmpty()) {
            return;
        }
        for (int i = written.size() - 1; i >= 0; i--) {
            WrittenBlob item = written.get(i);
            try {
                blobStore.delete(item.sessionKey(), item.blobRef());
            } catch (RuntimeException cleanupError) {
                LOGGER.log(
                        System.Logger.Level.WARNING,
                        "Failed to compensate-delete orphan attachment blob ("
                                + cleanupError.getClass().getSimpleName() + ")");
            }
        }
    }

    private void deleteSessionsBestEffort(List<SessionKey> deletedSessions) {
        if (blobStore == null || deletedSessions.isEmpty()) {
            return;
        }
        for (SessionKey key : deletedSessions) {
            try {
                blobStore.deleteSession(key);
            } catch (RuntimeException cleanupError) {
                LOGGER.log(
                        System.Logger.Level.WARNING,
                        "Failed to delete external blobs for removed session ("
                                + cleanupError.getClass().getSimpleName() + ")");
            }
        }
    }

    private void insertIndexRow(
            Connection connection, SessionState state, long nextSeq) throws SQLException {
        SessionIndexEntry entry = SessionIndexEntry.fromState(state);
        var snapshot = entry.snapshot();
        try (PreparedStatement statement = connection.prepareStatement(INSERT_INDEX)) {
            JdbcValues.bindSessionKey(statement, 1, entry.key());
            statement.setLong(4, snapshot.version());
            JdbcValues.setNullableString(statement, 5, snapshot.tipEntryId());
            JdbcValues.setNullableString(statement, 6, snapshot.activeRunId());
            JdbcValues.setNullableString(statement, 7, snapshot.title());
            statement.setString(8, encodeMetadataMap(snapshot.metadata()));
            statement.setLong(9, entry.createdAt().toEpochMilli());
            statement.setLong(10, entry.updatedAt().toEpochMilli());
            JdbcValues.setNullableInstantMs(statement, 11, entry.archivedAt());
            statement.setInt(12, entry.activeRuns());
            statement.setInt(13, entry.waitingRuns());
            statement.setInt(14, entry.unknownOutcomeRuns());
            statement.setInt(15, entry.hasPendingWork() ? 1 : 0);
            statement.setInt(16, entry.hasOpenSuspension() ? 1 : 0);
            statement.setString(17, encodeParentIds(entry.parentSessionIds()));
            statement.setString(18, encodeCostMap(entry.estimatedCostByCurrency()));
            statement.setLong(19, nextSeq);
            statement.executeUpdate();
        }
    }

    private void updateIndexRow(
            Connection connection, SessionState state, long nextSeq) throws SQLException {
        SessionIndexEntry entry = SessionIndexEntry.fromState(state);
        var snapshot = entry.snapshot();
        try (PreparedStatement statement = connection.prepareStatement(UPDATE_INDEX)) {
            statement.setLong(1, snapshot.version());
            JdbcValues.setNullableString(statement, 2, snapshot.tipEntryId());
            JdbcValues.setNullableString(statement, 3, snapshot.activeRunId());
            JdbcValues.setNullableString(statement, 4, snapshot.title());
            statement.setString(5, encodeMetadataMap(snapshot.metadata()));
            statement.setLong(6, entry.updatedAt().toEpochMilli());
            JdbcValues.setNullableInstantMs(statement, 7, entry.archivedAt());
            statement.setInt(8, entry.activeRuns());
            statement.setInt(9, entry.waitingRuns());
            statement.setInt(10, entry.unknownOutcomeRuns());
            statement.setInt(11, entry.hasPendingWork() ? 1 : 0);
            statement.setInt(12, entry.hasOpenSuspension() ? 1 : 0);
            statement.setString(13, encodeParentIds(entry.parentSessionIds()));
            statement.setString(14, encodeCostMap(entry.estimatedCostByCurrency()));
            statement.setLong(15, nextSeq);
            JdbcValues.bindSessionKey(statement, 16, entry.key());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Missing ja_session_index row for " + entry.key().sessionId());
            }
        }
    }

    private void insertWalLines(
            Connection connection, SessionKey key, long startSeq, List<String> lines)
            throws SQLException {
        if (lines == null || lines.isEmpty()) {
            return;
        }
        try (PreparedStatement statement = connection.prepareStatement(INSERT_WAL_LINE)) {
            long seq = startSeq;
            for (String line : lines) {
                JdbcValues.bindSessionKey(statement, 1, key);
                statement.setLong(4, seq++);
                statement.setString(5, line);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private final class SqlSessionHandle implements SessionHandle {
        private final TxContext tx;
        private final SessionKey key;
        private final boolean lockForUpdate;
        private final boolean skipLocked;
        private boolean probed;
        private Long nextSeq;

        private SqlSessionHandle(TxContext tx, SessionKey key, boolean lockForUpdate) {
            this(tx, key, lockForUpdate, false);
        }

        private SqlSessionHandle(
                TxContext tx, SessionKey key, boolean lockForUpdate, boolean skipLocked) {
            this.tx = tx;
            this.key = key;
            this.lockForUpdate = lockForUpdate && tx.writable;
            this.skipLocked = skipLocked && this.lockForUpdate;
        }

        private void ensureLocked() {
            if (probed) {
                return;
            }
            String sql = lockIndexSql(lockForUpdate && JdbcTransactions.supportsForUpdate(tx.dialect), false);
            try {
                nextSeq = JdbcValues.queryOne(
                        tx.connection,
                        sql,
                        s -> JdbcValues.bindSessionKey(s, 1, key),
                        rows -> rows.getLong("next_seq"))
                        .orElse(null);
                probed = true;
            } catch (SQLException error) {
                throw JdbcTransactions.storage("lock session index", error);
            }
        }

        private boolean tryEnsureLocked() {
            if (probed) {
                return nextSeq != null;
            }
            if (!skipLocked) {
                ensureLocked();
                return nextSeq != null;
            }
            String sql = lockIndexSql(true, true);
            try {
                Optional<Long> locked = JdbcValues.queryOne(
                        tx.connection,
                        sql,
                        s -> JdbcValues.bindSessionKey(s, 1, key),
                        rows -> rows.getLong("next_seq"));
                if (locked.isEmpty()) {
                    return false;
                }
                nextSeq = locked.get();
                probed = true;
                return true;
            } catch (SQLException error) {
                throw JdbcTransactions.storage("skip-lock session index", error);
            }
        }

        @Override
        public long persistedWalLineCount() {
            return nextSeq == null ? 0L : nextSeq;
        }

        private void copyLockFrom(SqlSessionHandle other) {
            this.probed = other.probed;
            this.nextSeq = other.nextSeq;
        }

        @Override
        public SessionKey key() {
            return key;
        }

        @Override
        public boolean exists() {
            ensureLocked();
            return nextSeq != null;
        }

        @Override
        public Optional<SessionState> loadForRead() {
            ensureLocked();
            if (nextSeq == null) {
                return Optional.empty();
            }
            try {
                List<String> lines = JdbcValues.queryList(
                        tx.connection,
                        SELECT_WAL_LINES,
                        s -> JdbcValues.bindSessionKey(s, 1, key),
                        rows -> JdbcValues.readLargeText(rows, "line_json"));
                String source = "jdbc:" + key.tenantId() + "/" + key.userId() + "/" + key.sessionId();
                return Optional.ofNullable(SessionStoreJson.replayLines(lines, source, clock));
            } catch (SQLException error) {
                throw JdbcTransactions.storage("load session WAL", error);
            }
        }

        @Override
        public Optional<SessionState> loadForMutation() {
            return loadForRead();
        }

        @Override
        public void create(SessionState state, String headerLine, List<StoredAttachment> attachments) {
            requireWritable("create");
            try {
                try {
                    insertIndexRow(tx.connection, state, 1L);
                } catch (SQLException error) {
                    if (JdbcValues.isDuplicateKey(error)) {
                        throw new SessionConflictException(key.sessionId(), 0L, 0L);
                    }
                    throw error;
                }
                insertAttachments(tx, key, attachments, state.snapshot().updatedAt());
                insertWalLines(tx.connection, key, 0L, List.of(headerLine));
                probed = true;
                nextSeq = 1L;
            } catch (SQLException error) {
                throw JdbcTransactions.storage("create session", error);
            }
        }

        @Override
        public void append(
                SessionState state, List<String> walLines, List<StoredAttachment> attachments) {
            requireWritable("append");
            ensureLocked();
            if (nextSeq == null) {
                throw new IllegalStateException("Cannot append to missing session: " + key.sessionId());
            }
            long startSeq = nextSeq;
            long updatedNextSeq = startSeq + walLines.size();
            try {
                insertAttachments(tx, key, attachments, state.snapshot().updatedAt());
                insertWalLines(tx.connection, key, startSeq, walLines);
                updateIndexRow(tx.connection, state, updatedNextSeq);
                nextSeq = updatedNextSeq;
            } catch (SQLException error) {
                throw JdbcTransactions.storage("append session WAL", error);
            }
        }

        @Override
        public void rewrite(
                SessionState state, List<String> walLines, List<StoredAttachment> attachments) {
            requireWritable("rewrite");
            ensureLocked();
            long updatedNextSeq = walLines == null ? 0L : walLines.size();
            try {
                if (nextSeq == null) {
                    try {
                        insertIndexRow(tx.connection, state, updatedNextSeq);
                    } catch (SQLException error) {
                        if (JdbcValues.isDuplicateKey(error)) {
                            throw new SessionConflictException(key.sessionId(), 0L, 0L);
                        }
                        throw error;
                    }
                } else {
                    JdbcValues.update(
                            tx.connection,
                            DELETE_WAL_LINES,
                            s -> JdbcValues.bindSessionKey(s, 1, key));
                    updateIndexRow(tx.connection, state, updatedNextSeq);
                }
                insertAttachments(tx, key, attachments, state.snapshot().updatedAt());
                insertWalLines(tx.connection, key, 0L, walLines);
                probed = true;
                nextSeq = updatedNextSeq;
            } catch (SQLException error) {
                throw JdbcTransactions.storage("rewrite session WAL", error);
            }
        }

        @Override
        public void delete() {
            requireWritable("delete");
            try {
                JdbcValues.update(
                        tx.connection,
                        DELETE_WAL_LINES,
                        s -> JdbcValues.bindSessionKey(s, 1, key));
                JdbcValues.update(
                        tx.connection,
                        DELETE_ATTACHMENTS,
                        s -> JdbcValues.bindSessionKey(s, 1, key));
                // ja_tool_output carries no FK to ja_session_index for standalone support, so purge
                // its rows explicitly inside the session deletion transaction to prevent orphans.
                JdbcValues.update(
                        tx.connection,
                        DELETE_TOOL_OUTPUTS,
                        s -> JdbcValues.bindSessionKey(s, 1, key));
                int deleted = JdbcValues.update(
                        tx.connection,
                        DELETE_INDEX,
                        s -> JdbcValues.bindSessionKey(s, 1, key));
                if (deleted > 0 && blobStore != null) {
                    tx.deletedSessions.add(key);
                }
                probed = true;
                nextSeq = null;
            } catch (SQLException error) {
                throw JdbcTransactions.storage("delete session", error);
            }
        }

        private void requireWritable(String op) {
            if (!tx.writable) {
                throw new IllegalStateException("Cannot execute '" + op + "' on read-only handle");
            }
        }
    }

    private static final class TxContext {
        private final Connection connection;
        private final JdbcDialect dialect;
        private final boolean writable;
        private Long dbNowMs;
        private final List<WrittenBlob> writtenBlobs = new ArrayList<>();
        private final List<SessionKey> deletedSessions = new ArrayList<>();

        private TxContext(Connection connection, JdbcDialect dialect, boolean writable) {
            this(connection, dialect, writable, null);
        }

        private TxContext(
                Connection connection, JdbcDialect dialect, boolean writable, Long dbNowMs) {
            this.connection = connection;
            this.dialect = dialect;
            this.writable = writable;
            this.dbNowMs = dbNowMs;
        }

        private Instant databaseInstant() {
            if (dbNowMs == null) {
                try {
                    dbNowMs = JdbcTransactions.queryDatabaseEpochMillis(connection, dialect);
                } catch (SQLException error) {
                    throw JdbcTransactions.storage("read database clock", error);
                }
            }
            return Instant.ofEpochMilli(dbNowMs);
        }
    }

    /**
     * Database-authoritative {@link Clock} avoiding cross-node JVM clock skew.
     *
     * <p>Reuses the active transaction's cached epoch millis (already fetched during PostgreSQL
     * writable session initialization with zero extra round-trips).
     */
    private final class DatabaseClock extends Clock {
        private final ZoneId zone;

        private DatabaseClock(ZoneId zone) {
            this.zone = Objects.requireNonNull(zone, "zone");
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this.zone.equals(zone) ? this : new DatabaseClock(zone);
        }

        @Override
        public Instant instant() {
            TxContext current = ACTIVE_TX.get();
            if (current != null) {
                return current.databaseInstant();
            }
            return JdbcTransactions.read(dataSource, "read database clock", connection ->
                    Instant.ofEpochMilli(JdbcTransactions.queryDatabaseEpochMillis(
                            connection, JdbcDialect.detect(connection))));
        }
    }

    private record WrittenBlob(SessionKey sessionKey, String blobRef) {
    }
}
