/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.maintenance;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.RetentionBatchResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcRunDao;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcToolIntentDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcSessionDao;
import io.github.kongweiguang.ja.store.jdbc.suspension.JdbcSuspensionDao;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * JDBC DAO for paginated administrative session listing and bounded retention purging.
 *
 * <p>Returns sessions in deterministic {@code updated_at_ms DESC, tenant_id ASC, user_id ASC,
 * session_id ASC} order matching {@code InMemoryAgentStore}. Accepts a caller-owned
 * {@link Connection} and never commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcMaintenanceDao {
    /** Minimum scan page size used during retention purging to avoid 2-tx-per-row storms on skipped rows. */
    public static final int MIN_RETENTION_PAGE_SIZE = 32;
    /** Maximum number of archived sessions locked and deleted inside one bounded retention transaction. */
    public static final int MAX_RETENTION_PAGE_SIZE = 256;

    private static final String LIST_PARTITION =
            "SELECT " + JdbcSessionDao.SELECT_COLUMNS + " FROM ja_session "
                    + "WHERE tenant_id = ? AND user_id = ? "
                    + "ORDER BY updated_at_ms DESC, tenant_id ASC, user_id ASC, session_id ASC LIMIT ? OFFSET ?";

    private static final String LIST_ALL =
            "SELECT " + JdbcSessionDao.SELECT_COLUMNS + " FROM ja_session "
                    + "ORDER BY updated_at_ms DESC, tenant_id ASC, user_id ASC, session_id ASC LIMIT ? OFFSET ?";

    private static final String SELECT_ARCHIVED_BEFORE =
            "SELECT tenant_id, user_id, session_id, archived_at_ms FROM ja_session "
                    + "WHERE archived_at_ms IS NOT NULL AND archived_at_ms < ? "
                    + "ORDER BY archived_at_ms ASC, tenant_id ASC, user_id ASC, session_id ASC LIMIT ?";

    private static final String SELECT_ARCHIVED_BEFORE_AFTER =
            "SELECT tenant_id, user_id, session_id, archived_at_ms FROM ja_session "
                    + "WHERE archived_at_ms IS NOT NULL AND archived_at_ms < ? "
                    + "AND (archived_at_ms > ? "
                    + "OR (archived_at_ms = ? AND tenant_id > ?) "
                    + "OR (archived_at_ms = ? AND tenant_id = ? AND user_id > ?) "
                    + "OR (archived_at_ms = ? AND tenant_id = ? AND user_id = ? AND session_id > ?)) "
                    + "ORDER BY archived_at_ms ASC, tenant_id ASC, user_id ASC, session_id ASC LIMIT ?";

    private final JdbcSessionDao sessionDao;

    /** Creates a maintenance DAO reusing {@link JdbcSessionDao} header mapping. */
    public JdbcMaintenanceDao(JdbcSessionDao sessionDao) {
        this.sessionDao = Objects.requireNonNull(sessionDao, "sessionDao");
    }

    /** Lists all sessions within one tenant/user partition using bounded pagination. */
    public List<SessionSnapshot> listSessions(
            Connection connection, String tenantId, String userId, int limit, int offset)
            throws SQLException {
        validatePagination(limit, offset);
        if (limit == 0) {
            return List.of();
        }
        String normalizedTenant = normalize(tenantId, SessionKey.DEFAULT_TENANT);
        String normalizedUser = normalize(userId, SessionKey.DEFAULT_USER);
        return JdbcValues.queryList(connection, LIST_PARTITION, s -> {
            s.setString(1, normalizedTenant);
            s.setString(2, normalizedUser);
            s.setInt(3, limit);
            s.setInt(4, offset);
        }, sessionDao::mapRow);
    }

    /** Lists all sessions across every tenant/user partition using bounded pagination. */
    public List<SessionSnapshot> listAllSessions(Connection connection, int limit, int offset)
            throws SQLException {
        validatePagination(limit, offset);
        if (limit == 0) {
            return List.of();
        }
        return JdbcValues.queryList(connection, LIST_ALL, s -> {
            s.setInt(1, limit);
            s.setInt(2, offset);
        }, sessionDao::mapRow);
    }

    /** Scans up to {@code limit} archived sessions older than {@code cutoff} with composite keyset pagination. */
    public List<ArchivedSessionCursor> findArchivedSessionsPage(
            Connection connection, Instant cutoff, ArchivedSessionCursor after, int limit)
            throws SQLException {
        Objects.requireNonNull(cutoff, "cutoff");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        String sql = after == null ? SELECT_ARCHIVED_BEFORE : SELECT_ARCHIVED_BEFORE_AFTER;
        return JdbcValues.queryList(
                connection,
                sql,
                s -> {
                    s.setLong(1, JdbcValues.exclusiveCutoffMillis(cutoff));
                    int limitParam = after == null
                            ? 2
                            : JdbcValues.bindCompositeAfter(
                                    s, 2,
                                    after.archivedAtMs(),
                                    after.sessionKey().tenantId(),
                                    after.sessionKey().userId(),
                                    after.sessionKey().sessionId());
                    s.setInt(limitParam, limit);
                },
                rows -> new ArchivedSessionCursor(
                        JdbcValues.getInstantMs(rows, "archived_at_ms"),
                        JdbcValues.readSessionKey(rows)));
    }

    /**
     * Locks candidates in canonical {@code lockOrder} inside one bounded transaction, then
     * evaluates and deletes eligible sessions in original {@code cursorOrderedPage} order up to
     * {@code maxPurge}.
     */
    public PurgeOutcome purgeCandidatePage(
            Connection connection,
            Instant cutoff,
            List<ArchivedSessionCursor> cursorOrderedPage,
            List<SessionKey> lockOrder,
            int maxPurge,
            boolean forUpdate,
            JdbcRunDao runDao,
            JdbcSuspensionDao suspensionDao,
            JdbcToolIntentDao intentDao) throws SQLException {
        Objects.requireNonNull(cutoff, "cutoff");
        Objects.requireNonNull(cursorOrderedPage, "cursorOrderedPage");
        Objects.requireNonNull(lockOrder, "lockOrder");
        if (maxPurge <= 0 || cursorOrderedPage.isEmpty()) {
            return new PurgeOutcome(RetentionBatchResult.EMPTY, List.of(), null);
        }
        Map<SessionKey, SessionSnapshot> locked = new HashMap<>(lockOrder.size());
        for (SessionKey key : lockOrder) {
            sessionDao.lock(connection, key, forUpdate).ifPresent(snapshot -> locked.put(key, snapshot));
        }
        int inspected = 0;
        int purged = 0;
        int skipped = 0;
        List<SessionKey> purgedSessions = new ArrayList<>();
        ArchivedSessionCursor lastInspected = null;
        for (ArchivedSessionCursor entry : cursorOrderedPage) {
            if (purged >= maxPurge) {
                break;
            }
            lastInspected = entry;
            inspected++;
            SessionKey candidate = entry.sessionKey();
            SessionSnapshot session = locked.get(candidate);
            if (session == null
                    || session.archivedAt() == null
                    || !session.archivedAt().isBefore(cutoff)
                    || session.activeRunId() != null
                    || runDao.hasNonTerminalRun(connection, candidate)
                    || suspensionDao.hasNonTerminalSuspension(connection, candidate)
                    || intentDao.hasOutcomeUnknownForSession(connection, candidate)
                    || runDao.hasBlockedChildOutsideSession(connection, candidate, cutoff)) {
                skipped++;
                continue;
            }
            sessionDao.delete(connection, candidate);
            purgedSessions.add(candidate);
            purged++;
        }
        return new PurgeOutcome(
                new RetentionBatchResult(inspected, purged, skipped),
                List.copyOf(purgedSessions),
                lastInspected);
    }

    /** Retention batch result paired with deleted session keys and the last inspected cursor. */
    public record PurgeOutcome(
            RetentionBatchResult result,
            List<SessionKey> purgedSessions,
            ArchivedSessionCursor lastInspected) {
        /** Validates required purge outcome fields and defensively copies deleted session keys. */
        public PurgeOutcome {
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(purgedSessions, "purgedSessions");
            purgedSessions = List.copyOf(purgedSessions);
        }
    }

    /** Composite keyset cursor for {@code archived_at_ms ASC, tenant_id ASC, user_id ASC, session_id ASC}. */
    public record ArchivedSessionCursor(Instant archivedAt, SessionKey sessionKey) {
        /** Validates required cursor components. */
        public ArchivedSessionCursor {
            Objects.requireNonNull(archivedAt, "archivedAt");
            Objects.requireNonNull(sessionKey, "sessionKey");
        }

        /** Returns the epoch-millisecond timestamp stored in {@code ja_session.archived_at_ms}. */
        public long archivedAtMs() {
            return archivedAt.toEpochMilli();
        }
    }

    private static void validatePagination(int limit, int offset) {
        if (limit < 0 || offset < 0) {
            throw JaException.invalidArgument("limit and offset cannot be negative");
        }
    }

    private static String normalize(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }
}
