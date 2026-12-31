/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.session;

import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC DAO for the {@code ja_session} header and write-slot table.
 *
 * <p>Accepts a caller-owned {@link Connection} and never commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcSessionDao {
    /** Canonical column projection shared with {@code JdbcMaintenanceDao}. */
    public static final String SELECT_COLUMNS =
            "tenant_id, user_id, session_id, version, tip_entry_id, active_run_id, "
                    + "title, metadata_json, created_at_ms, updated_at_ms, archived_at_ms";

    private static final String SELECT_BY_KEY =
            "SELECT " + SELECT_COLUMNS
                    + " FROM ja_session WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String SELECT_BY_KEY_FOR_UPDATE = SELECT_BY_KEY + " FOR UPDATE";
    private static final String SELECT_BY_KEY_FOR_UPDATE_SKIP_LOCKED =
            SELECT_BY_KEY + " FOR UPDATE SKIP LOCKED";

    /** Key (3) + {@code created_at_ms} (1) precede the 7 mutable columns shared with {@link #UPDATE_HEADER}. */
    private static final String INSERT_SESSION =
            "INSERT INTO ja_session ("
                    + "tenant_id, user_id, session_id, created_at_ms, "
                    + "version, tip_entry_id, active_run_id, title, metadata_json, updated_at_ms, archived_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String UPDATE_HEADER =
            "UPDATE ja_session SET version = ?, tip_entry_id = ?, active_run_id = ?, "
                    + "title = ?, metadata_json = ?, updated_at_ms = ?, archived_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ?";

    private static final String DELETE_SESSION =
            "DELETE FROM ja_session WHERE tenant_id = ? AND user_id = ? AND session_id = ?";

    private final JdbcCodec codec;

    /** Creates a session DAO using the shared JSON codec adapter. */
    public JdbcSessionDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Inserts a brand-new empty version-zero session header, mapping duplicates to conflict. */
    public SessionSnapshot create(
            Connection connection, SessionKey key, String title, Map<String, String> metadata, Instant now)
            throws SQLException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(now, "now");
        SessionSnapshot snapshot = new SessionSnapshot(key, 0L, null, null, title, metadata, now, now, null);
        try {
            insert(connection, snapshot);
            return snapshot;
        } catch (SQLException error) {
            if (JdbcValues.isDuplicateKey(error)) {
                throw new SessionConflictException(
                        key.sessionId(), 0L, 0L, "Session already exists: " + key.sessionId(), null);
            }
            throw error;
        }
    }

    /** Inserts an explicit session header snapshot inside the caller's transaction. */
    public void insert(Connection connection, SessionSnapshot snapshot) throws SQLException {
        Objects.requireNonNull(snapshot, "snapshot");
        JdbcValues.update(connection, INSERT_SESSION, s -> {
            JdbcValues.bindSessionKey(s, 1, snapshot.key());
            s.setLong(4, snapshot.createdAt().toEpochMilli());
            bindMutableHeader(s, 5, snapshot);
        });
    }

    /** Reads a session header without acquiring a row lock. */
    public Optional<SessionSnapshot> find(Connection connection, SessionKey key) throws SQLException {
        return select(connection, key, false, false);
    }

    /** Reads and optionally row-locks a session header as the first lock in the store hierarchy. */
    public Optional<SessionSnapshot> lock(Connection connection, SessionKey key, boolean forUpdate)
            throws SQLException {
        return select(connection, key, forUpdate, false);
    }

    /** Reads and optionally locks a session header using {@code FOR UPDATE SKIP LOCKED} when requested. */
    public Optional<SessionSnapshot> lock(
            Connection connection, SessionKey key, boolean forUpdate, boolean skipLocked)
            throws SQLException {
        return select(connection, key, forUpdate, skipLocked);
    }

    /** Loads and optionally row-locks a session header, throwing when absent. */
    public SessionSnapshot requireSession(Connection connection, SessionKey key, boolean forUpdate)
            throws SQLException {
        return lock(connection, key, forUpdate)
                .orElseThrow(() -> new SessionNotFoundException(key.sessionId()));
    }

    /** Releases {@code active_run_id} and increments version when the slot still points at {@code runId}. */
    public SessionSnapshot releaseActiveRunIfMatches(
            Connection connection, SessionSnapshot session, String runId, Instant now)
            throws SQLException {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(now, "now");
        if (!runId.equals(session.activeRunId())) {
            return session;
        }
        return saveHeader(connection, withHeader(
                session, Math.addExact(session.version(), 1L), session.tipEntryId(),
                null, session.title(), session.metadata(), now, session.archivedAt()));
    }

    /** Computes the updated session header after appending {@code entries} and switching {@code activeRunId}. */
    public static SessionSnapshot applyEntriesAndSlot(
            SessionSnapshot session, List<SessionEntry> entries, String nextActiveRunId, Instant updatedAt) {
        boolean slotChanged = !Objects.equals(session.activeRunId(), nextActiveRunId);
        if (entries.isEmpty() && !slotChanged) {
            return session;
        }
        long nextVersion = entries.isEmpty()
                ? Math.addExact(session.version(), 1L)
                : entries.getLast().revision();
        String nextTip = entries.isEmpty() ? session.tipEntryId() : entries.getLast().id();
        return withHeader(
                session, nextVersion, nextTip, nextActiveRunId,
                session.title(), session.metadata(), updatedAt.truncatedTo(ChronoUnit.MILLIS),
                session.archivedAt());
    }

    /** Updates mutable header columns inside the caller's transaction after acquiring the row lock. */
    public void updateHeader(Connection connection, SessionSnapshot snapshot) throws SQLException {
        Objects.requireNonNull(snapshot, "snapshot");
        int updated = JdbcValues.update(connection, UPDATE_HEADER, s -> {
            int next = bindMutableHeader(s, 1, snapshot);
            JdbcValues.bindSessionKey(s, next, snapshot.key());
        });
        if (updated != 1) {
            throw new SessionConflictException(
                    snapshot.sessionId(),
                    "Session row disappeared during header update: " + snapshot.sessionId());
        }
    }

    /** Updates the session header to point at {@code targetEntryId} when different from current tip. */
    public SessionSnapshot updateTip(
            Connection connection, SessionSnapshot session, String targetEntryId, Instant now)
            throws SQLException {
        if (targetEntryId.equals(session.tipEntryId())) {
            return session;
        }
        return saveHeader(connection, withHeader(
                session, Math.addExact(session.version(), 1L), targetEntryId,
                session.activeRunId(), session.title(), session.metadata(), now, session.archivedAt()));
    }

    /** Updates title and metadata, bumping version by one. */
    public SessionSnapshot updateMetadata(
            Connection connection, SessionSnapshot session, String title,
            Map<String, String> metadata, Instant now) throws SQLException {
        return saveHeader(connection, withHeader(
                session, Math.addExact(session.version(), 1L), session.tipEntryId(),
                session.activeRunId(), title, metadata, now, session.archivedAt()));
    }

    /** Marks an idle session archived at {@code now}, returning current header when already archived. */
    public SessionSnapshot archiveHeader(Connection connection, SessionSnapshot session, Instant now)
            throws SQLException {
        if (session.archivedAt() != null) {
            return session;
        }
        Instant timestamp = now.truncatedTo(ChronoUnit.MILLIS);
        return saveHeader(connection, withHeader(
                session, Math.addExact(session.version(), 1L), session.tipEntryId(),
                null, session.title(), session.metadata(), timestamp, timestamp));
    }

    /** Deletes a session row; composite {@code ON DELETE CASCADE} FKs remove all dependent rows. */
    public int delete(Connection connection, SessionKey key) throws SQLException {
        Objects.requireNonNull(key, "key");
        return JdbcValues.update(connection, DELETE_SESSION, s -> JdbcValues.bindSessionKey(s, 1, key));
    }

    /** Maps a {@code ja_session} result row into an immutable {@link SessionSnapshot}. */
    public SessionSnapshot mapRow(ResultSet row) throws SQLException {
        return new SessionSnapshot(
                JdbcValues.readSessionKey(row),
                row.getLong("version"),
                row.getString("tip_entry_id"),
                row.getString("active_run_id"),
                row.getString("title"),
                codec.decodeMetadata(JdbcValues.readLargeText(row, "metadata_json")),
                JdbcValues.getInstantMs(row, "created_at_ms"),
                JdbcValues.getInstantMs(row, "updated_at_ms"),
                JdbcValues.getNullableInstantMs(row, "archived_at_ms"));
    }

    private SessionSnapshot saveHeader(Connection connection, SessionSnapshot updated) throws SQLException {
        updateHeader(connection, updated);
        return updated;
    }

    private int bindMutableHeader(PreparedStatement statement, int startIndex, SessionSnapshot snapshot)
            throws SQLException {
        int i = startIndex;
        statement.setLong(i++, snapshot.version());
        JdbcValues.setNullableString(statement, i++, snapshot.tipEntryId());
        JdbcValues.setNullableString(statement, i++, snapshot.activeRunId());
        JdbcValues.setNullableString(statement, i++, snapshot.title());
        statement.setString(i++, codec.encodeMetadata(snapshot.metadata()));
        statement.setLong(i++, snapshot.updatedAt().toEpochMilli());
        JdbcValues.setNullableInstantMs(statement, i++, snapshot.archivedAt());
        return i;
    }

    private static SessionSnapshot withHeader(
            SessionSnapshot base, long version, String tipEntryId, String activeRunId,
            String title, Map<String, String> metadata, Instant updatedAt, Instant archivedAt) {
        return new SessionSnapshot(
                base.key(), version, tipEntryId, activeRunId, title, metadata,
                base.createdAt(), updatedAt, archivedAt);
    }

    private Optional<SessionSnapshot> select(
            Connection connection, SessionKey key, boolean forUpdate, boolean skipLocked)
            throws SQLException {
        Objects.requireNonNull(key, "key");
        String sql = !forUpdate
                ? SELECT_BY_KEY
                : (skipLocked ? SELECT_BY_KEY_FOR_UPDATE_SKIP_LOCKED : SELECT_BY_KEY_FOR_UPDATE);
        return JdbcValues.queryOne(connection, sql, s -> JdbcValues.bindSessionKey(s, 1, key), this::mapRow);
    }
}
