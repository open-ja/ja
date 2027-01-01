/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import javax.sql.DataSource;

/**
 * JDBC transaction boundary with dialect-aware row-lock detection, UTC time normalization, and
 * secret-safe {@link SessionStorageException} translation.
 *
 * <p>Subpackage DAOs receive the caller-owned {@link Connection} and never commit or roll back so
 * cross-port writes stay strictly inside a single database transaction.
 *
 * @author kongweiguang
 */
final class JdbcTransactions {
    static final long DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS = 30_000L;
    private static final String POSTGRES_TIME_SQL =
            "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000) AS BIGINT)";
    private static final String MYSQL_TIME_SQL =
            "SELECT CAST(FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000) AS SIGNED)";
    private static final String H2_TIME_SQL =
            "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP(3)) * 1000) AS BIGINT)";
    private static final String POSTGRES_INIT_WRITABLE_SQL =
            "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000) AS BIGINT), "
                    + "CASE WHEN current_setting('idle_in_transaction_session_timeout')::interval = interval '0' "
                    + "OR current_setting('idle_in_transaction_session_timeout')::interval > ?::interval "
                    + "THEN set_config('idle_in_transaction_session_timeout', ?, true) END";

    private JdbcTransactions() {
    }

    /** Queries the database server's authoritative UTC epoch milliseconds for {@code dialect}. */
    static long queryDatabaseEpochMillis(Connection connection, JdbcDialect dialect)
            throws SQLException {
        String sql = switch (Objects.requireNonNull(dialect, "dialect")) {
            case POSTGRESQL -> POSTGRES_TIME_SQL;
            case MYSQL -> MYSQL_TIME_SQL;
            case H2 -> H2_TIME_SQL;
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
        try (Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(sql)) {
            if (!rows.next()) {
                throw new SQLException("Database clock query returned no rows");
            }
            return rows.getLong(1);
        }
    }

    /**
     * Initializes a writable PostgreSQL transaction in one round-trip: returns
     * {@code clock_timestamp()} epoch millis and tightens transaction-local
     * {@code idle_in_transaction_session_timeout} when unset or looser than {@code idleTimeoutMs}.
     */
    static long initWritablePostgresSession(Connection connection, long idleTimeoutMs)
            throws SQLException {
        if (idleTimeoutMs <= 0L) {
            return queryDatabaseEpochMillis(connection, JdbcDialect.POSTGRESQL);
        }
        String timeoutLiteral = idleTimeoutMs + "ms";
        try (PreparedStatement statement = connection.prepareStatement(POSTGRES_INIT_WRITABLE_SQL)) {
            statement.setString(1, timeoutLiteral);
            statement.setString(2, timeoutLiteral);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new SQLException("PostgreSQL session init query returned no rows");
                }
                return rows.getLong(1);
            }
        }
    }

    /** Runs one unit of work with rollback, READ COMMITTED lowering on MySQL RR pools, and sanitized errors. */
    static <T> T execute(DataSource dataSource, String action, Work<T> work) {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(work, "work");
        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            int originalIsolation = connection.getTransactionIsolation();
            boolean isolationChanged = false;
            Throwable failure = null;
            boolean committed = false;
            try {
                // Lower InnoDB default REPEATABLE_READ to READ_COMMITTED before starting writable
                // transactions so concurrent inserts into empty PK gaps never deadlock on gap locks.
                if (originalIsolation == Connection.TRANSACTION_REPEATABLE_READ
                        && supportsReadCommitted(connection)) {
                    connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                    isolationChanged = true;
                }
                connection.setAutoCommit(false);
                T result = work.run(connection);
                connection.commit();
                committed = true;
                return result;
            } catch (SQLException error) {
                failure = error;
                rollback(connection, error);
                throw error;
            } catch (RuntimeException | Error error) {
                failure = error;
                rollback(connection, error);
                throw error;
            } finally {
                SQLException restoreFailure = null;
                restoreFailure = restoreSetting(
                        () -> connection.setAutoCommit(originalAutoCommit),
                        action,
                        "autoCommit",
                        failure,
                        committed,
                        restoreFailure);
                if (isolationChanged) {
                    restoreFailure = restoreSetting(
                            () -> connection.setTransactionIsolation(originalIsolation),
                            action,
                            "transactionIsolation",
                            failure,
                            committed,
                            restoreFailure);
                }
                if (restoreFailure != null) {
                    throw restoreFailure;
                }
            }
        } catch (SQLException error) {
            throw storage(action, error);
        }
    }

    private static boolean supportsReadCommitted(Connection connection) throws SQLException {
        DatabaseMetaData metaData = connection.getMetaData();
        return metaData != null
                && metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_READ_COMMITTED);
    }

    /** Runs one read-only or transactional work unit on a borrowed connection without committing. */
    static <T> T read(DataSource dataSource, String action, Work<T> work) {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(work, "work");
        try (Connection connection = dataSource.getConnection()) {
            return work.run(connection);
        } catch (SQLException error) {
            throw storage(action, error);
        }
    }

    /**
     * Runs multi-statement read work inside one explicit read-only snapshot transaction so all
     * queries observe a consistent database view.
     *
     * <p>Raises isolation to {@link Connection#TRANSACTION_REPEATABLE_READ} when the driver reports
     * support and the connection currently uses a weaker level, then restores {@code autoCommit},
     * {@code readOnly}, and {@code transactionIsolation} before returning the connection to the
     * pool.
     */
    static <T> T readSnapshot(DataSource dataSource, String action, Work<T> work) {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(work, "work");
        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            boolean originalReadOnly = connection.isReadOnly();
            int originalIsolation = connection.getTransactionIsolation();
            boolean isolationChanged = false;
            boolean readOnlyChanged = false;
            Throwable failure = null;
            boolean committed = false;
            try {
                // Raise isolation before beginning the transaction so drivers like MySQL/PostgreSQL
                // never reject setTransactionIsolation inside an active snapshot transaction.
                if (shouldRaiseToRepeatableRead(connection, originalIsolation)) {
                    connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                    isolationChanged = true;
                }
                connection.setAutoCommit(false);
                if (!originalReadOnly) {
                    connection.setReadOnly(true);
                    readOnlyChanged = true;
                }
                T result = work.run(connection);
                connection.commit();
                committed = true;
                return result;
            } catch (SQLException error) {
                failure = error;
                rollback(connection, error);
                throw error;
            } catch (RuntimeException | Error error) {
                failure = error;
                rollback(connection, error);
                throw error;
            } finally {
                SQLException restoreFailure = null;
                restoreFailure = restoreSetting(
                        () -> connection.setAutoCommit(originalAutoCommit),
                        action,
                        "autoCommit",
                        failure,
                        committed,
                        restoreFailure);
                if (readOnlyChanged) {
                    restoreFailure = restoreSetting(
                            () -> connection.setReadOnly(originalReadOnly),
                            action,
                            "readOnly",
                            failure,
                            committed,
                            restoreFailure);
                }
                if (isolationChanged) {
                    restoreFailure = restoreSetting(
                            () -> connection.setTransactionIsolation(originalIsolation),
                            action,
                            "transactionIsolation",
                            failure,
                            committed,
                            restoreFailure);
                }
                if (restoreFailure != null) {
                    throw restoreFailure;
                }
            }
        } catch (SQLException error) {
            throw storage(action, error);
        }
    }

    /** Reports whether raising isolation to {@code REPEATABLE READ} is both needed and supported. */
    private static boolean shouldRaiseToRepeatableRead(Connection connection, int originalIsolation)
            throws SQLException {
        if (originalIsolation == Connection.TRANSACTION_NONE
                || originalIsolation >= Connection.TRANSACTION_REPEATABLE_READ) {
            return false;
        }
        DatabaseMetaData metaData = connection.getMetaData();
        return metaData != null
                && metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_REPEATABLE_READ);
    }

    /** Restores one connection attribute without masking an active failure or skipping other restores. */
    private static SQLException restoreSetting(
            SqlAction action,
            String operation,
            String settingName,
            Throwable failure,
            boolean committed,
            SQLException firstRestoreFailure) {
        try {
            action.run();
        } catch (SQLException restoreError) {
            if (failure != null) {
                failure.addSuppressed(restoreError);
            } else if (committed) {
                System.getLogger(JdbcTransactions.class.getName()).log(
                        System.Logger.Level.DEBUG,
                        "Committed JDBC snapshot transaction for " + operation
                                + " but failed restoring " + settingName,
                        restoreError);
            } else if (firstRestoreFailure == null) {
                return restoreError;
            } else {
                firstRestoreFailure.addSuppressed(restoreError);
            }
        }
        return firstRestoreFailure;
    }

    /**
     * Reports whether the active dialect supports portable {@code SELECT ... FOR UPDATE} row
     * locks (PostgreSQL, MySQL 8+, and H2 including compatibility modes).
     */
    static boolean supportsForUpdate(JdbcDialect dialect) {
        return switch (Objects.requireNonNull(dialect, "dialect")) {
            case POSTGRESQL, MYSQL, H2 -> true;
            default -> false;
        };
    }

    /** Returns the current UTC instant truncated to millisecond precision matching {@code BIGINT} columns. */
    static Instant nowMillis(Clock clock) {
        return Objects.requireNonNull(clock, "clock").instant().truncatedTo(ChronoUnit.MILLIS);
    }

    /**
     * Wraps a SQL failure without leaking raw SQL statements, bound parameter values, or driver
     * messages that might contain user payloads or credentials.
     *
     * <p>Only the SQLState and vendor error code are surfaced in a sanitized {@link SQLException}
     * cause so operational diagnostics remain actionable while sensitive data stays redacted.
     */
    static SessionStorageException storage(String action, SQLException cause) {
        String state = cause == null ? null : cause.getSQLState();
        int vendorCode = cause == null ? 0 : cause.getErrorCode();
        String safeDetail = "state=" + (state == null ? "unknown" : state) + ", code=" + vendorCode;
        SQLException sanitized = new SQLException("Database error (" + safeDetail + ")", state, vendorCode);
        return new SessionStorageException(
                "JDBC session store failed to " + action + " (" + safeDetail + ")",
                sanitized);
    }

    /** Recognizes unique-key violations across H2, PostgreSQL, and MySQL 8+ driver chains. */
    static boolean isDuplicateKey(Throwable error) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        return isDuplicateKey(error, visited);
    }

    /** Walks causes and SQLException next-exceptions while guarding against driver cycles. */
    private static boolean isDuplicateKey(Throwable error, Set<Throwable> visited) {
        if (error == null || !visited.add(error)) {
            return false;
        }
        if (error instanceof SQLException sqlError) {
            String state = sqlError.getSQLState();
            int vendorCode = sqlError.getErrorCode();
            if ("23505".equals(state)
                    || vendorCode == 23505
                    || vendorCode == 1062
                    || vendorCode == 1022
                    || vendorCode == 1569) {
                return true;
            }
            if ("23000".equals(state) && containsDuplicateWords(sqlError.getMessage())) {
                return true;
            }
            SQLException next = sqlError.getNextException();
            if (next != null && next != sqlError && isDuplicateKey(next, visited)) {
                return true;
            }
        }
        return isDuplicateKey(error.getCause(), visited);
    }

    /** Checks portable duplicate-word fallback for drivers reporting generic integrity SQLState. */
    private static boolean containsDuplicateWords(String message) {
        if (message == null) {
            return false;
        }
        String normalized = message.toLowerCase(Locale.ROOT);
        return normalized.contains("duplicate")
                || normalized.contains("already exists")
                || normalized.contains("unique constraint")
                || normalized.contains("primary key");
    }

    /** Rolls back without replacing the primary failure, retaining rollback failure as suppressed. */
    private static void rollback(Connection connection, Throwable failure) {
        try {
            connection.rollback();
        } catch (SQLException rollbackError) {
            failure.addSuppressed(rollbackError);
        }
    }

    /** Void JDBC action used when restoring connection attributes in {@code finally}. */
    @FunctionalInterface
    private interface SqlAction {
        /** Performs a single JDBC state-restoration call. */
        void run() throws SQLException;
    }

    /** SQL callback permitting driver exceptions to propagate to the transaction boundary. */
    @FunctionalInterface
    interface Work<T> {
        /** Executes statements on the caller-owned JDBC connection. */
        T run(Connection connection) throws SQLException;
    }
}
