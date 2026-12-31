/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Shared portable JDBC parameter binding, query execution, large-object reading, timestamp
 * conversion, and digest helpers reused across the subpackage DAOs.
 *
 * @author kongweiguang
 */
public final class JdbcValues {
    private static final int IO_BUFFER_SIZE = 8192;

    private JdbcValues() {
    }

    /** Callback binding parameters onto a freshly prepared JDBC statement. */
    @FunctionalInterface
    public interface StatementBinder {
        /** Binds parameters on {@code statement}. */
        void bind(PreparedStatement statement) throws SQLException;
    }

    /** Callback mapping the current row of a {@link ResultSet} to a value. */
    @FunctionalInterface
    public interface RowMapper<T> {
        /** Maps the current row. */
        T map(ResultSet row) throws SQLException;
    }

    /** Binds {@code (tenant_id, user_id, session_id)} starting at {@code index}. */
    public static void bindSessionKey(PreparedStatement statement, int index, SessionKey key)
            throws SQLException {
        Objects.requireNonNull(key, "key");
        statement.setString(index, key.tenantId());
        statement.setString(index + 1, key.userId());
        statement.setString(index + 2, key.sessionId());
    }

    /** Binds {@code (tenant_id, user_id, session_id, run_id)} starting at {@code index}. */
    public static void bindRunKey(PreparedStatement statement, int index, RunKey key)
            throws SQLException {
        Objects.requireNonNull(key, "key");
        bindSessionKey(statement, index, key.sessionKey());
        statement.setString(index + 3, key.runId());
    }

    /** Binds {@code (tenant_id, user_id, session_id, run_id, batch_id)} starting at {@code index}. */
    public static void bindBatchKey(
            PreparedStatement statement, int index, RunKey key, String batchId) throws SQLException {
        bindRunKey(statement, index, key);
        statement.setString(index + 4, batchId);
    }

    /**
     * Binds triangular composite keyset cursor parameters ({@code c1 > v1 OR (c1 = v1 AND c2 > v2) ...})
     * for {@link Long} and {@link String} segments and returns the next free parameter index.
     */
    public static int bindCompositeAfter(
            PreparedStatement statement, int startIndex, Object... values) throws SQLException {
        int i = startIndex;
        for (int row = 0; row < values.length; row++) {
            for (int col = 0; col <= row; col++) {
                Object value = values[col];
                if (value instanceof Long l) {
                    statement.setLong(i++, l);
                } else if (value instanceof String s) {
                    statement.setString(i++, s);
                } else {
                    throw new IllegalArgumentException(
                            "Unsupported cursor component type: " + value.getClass().getName());
                }
            }
        }
        return i;
    }

    /** Appends comma-separated {@code ?} placeholders to {@code sql}. */
    public static void appendPlaceholders(StringBuilder sql, int count) {
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('?');
        }
    }

    /** Appends comma-separated fixed-arity tuple placeholders {@code (?, ..., ?)} to {@code sql}. */
    public static void appendTuplePlaceholders(StringBuilder sql, int count, int arity) {
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('(');
            appendPlaceholders(sql, arity);
            sql.append(')');
        }
    }

    /** Returns {@code true} if the query produces at least one row. */
    public static boolean exists(Connection connection, String sql, StatementBinder binder)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Queries at most one row without bound parameters, mapping it when present. */
    public static <T> Optional<T> queryOne(Connection connection, String sql, RowMapper<T> mapper)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet rows = statement.executeQuery()) {
            return rows.next() ? Optional.of(mapper.map(rows)) : Optional.empty();
        }
    }

    /** Queries at most one row, mapping it when present. */
    public static <T> Optional<T> queryOne(
            Connection connection, String sql, StatementBinder binder, RowMapper<T> mapper)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapper.map(rows)) : Optional.empty();
            }
        }
    }

    /** Queries all matching rows into an immutable list. */
    public static <T> List<T> queryList(
            Connection connection, String sql, StatementBinder binder, RowMapper<T> mapper)
            throws SQLException {
        List<T> results = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    results.add(mapper.map(rows));
                }
            }
        }
        return List.copyOf(results);
    }

    /** Executes an update statement and returns the affected row count. */
    public static int update(Connection connection, String sql, StatementBinder binder)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            return statement.executeUpdate();
        }
    }

    /** Executes an update statement requiring exactly one affected row. */
    public static void updateOne(
            Connection connection, String sql, StatementBinder binder, String missingMessage)
            throws SQLException {
        if (update(connection, sql, binder) != 1) {
            throw new IllegalStateException(missingMessage);
        }
    }

    /** Reads the canonical {@code (tenant_id, user_id, session_id)} prefix from a row. */
    public static SessionKey readSessionKey(ResultSet row) throws SQLException {
        return new SessionKey(
                row.getString("tenant_id"),
                row.getString("user_id"),
                row.getString("session_id"));
    }

    /** Reads the canonical {@code (tenant_id, user_id, session_id, run_id)} prefix from a row. */
    public static RunKey readRunKey(ResultSet row) throws SQLException {
        return new RunKey(readSessionKey(row), row.getString("run_id"));
    }

    /** Reads an optional {@link ExecutionFence} using a pre-read {@code generation} column. */
    public static ExecutionFence readFence(ResultSet row, long rawGeneration) throws SQLException {
        String ownerId = row.getString("owner_id");
        Instant leaseUntil = getNullableInstantMs(row, "lease_until_ms");
        return ownerId != null && leaseUntil != null
                ? new ExecutionFence(ownerId, rawGeneration, leaseUntil)
                : null;
    }

    /** Reads an optional {@link CancellationIntent} from {@code cancellation_json}. */
    public static CancellationIntent readCancellation(ResultSet row, JdbcCodec codec)
            throws SQLException {
        String json = readLargeText(row, "cancellation_json");
        return json == null ? null : codec.decodeCancellationIntent(json);
    }

    /** Sets a nullable {@code VARCHAR} or unbounded text parameter portably. */
    public static void setNullableString(PreparedStatement statement, int index, String value)
            throws SQLException {
        if (value == null) {
            statement.setNull(index, Types.VARCHAR);
        } else {
            statement.setString(index, value);
        }
    }

    /** Sets a nullable {@code BIGINT} parameter portably. */
    public static void setNullableLong(PreparedStatement statement, int index, Long value)
            throws SQLException {
        if (value == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, value);
        }
    }

    /** Sets a nullable {@code DECIMAL} parameter portably for exact monetary scalars. */
    public static void setNullableDecimal(PreparedStatement statement, int index, BigDecimal value)
            throws SQLException {
        if (value == null) {
            statement.setNull(index, Types.DECIMAL);
        } else {
            statement.setBigDecimal(index, value);
        }
    }

    /** Reads a nullable {@code BIGINT} column without coercing SQL {@code NULL} to zero. */
    public static Long getNullableLong(ResultSet row, String column) throws SQLException {
        long value = row.getLong(column);
        return row.wasNull() ? null : value;
    }

    /** Sets a nullable epoch-millisecond UTC timestamp parameter. */
    public static void setNullableInstantMs(PreparedStatement statement, int index, Instant value)
            throws SQLException {
        if (value == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, value.toEpochMilli());
        }
    }

    /** Reads a nullable epoch-millisecond UTC timestamp column. */
    public static Instant getNullableInstantMs(ResultSet row, String column) throws SQLException {
        Long value = getNullableLong(row, column);
        return value == null ? null : Instant.ofEpochMilli(value);
    }

    /** Reads a required epoch-millisecond UTC timestamp column. */
    public static Instant getInstantMs(ResultSet row, String column) throws SQLException {
        return Instant.ofEpochMilli(row.getLong(column));
    }

    /**
     * Converts an exclusive {@link Instant} cutoff into the exact epoch-millisecond upper bound
     * for {@code BIGINT} millisecond columns so {@code stored_ms < exclusiveCutoffMillis(cutoff)}
     * and {@code stored_ms >= exclusiveCutoffMillis(cutoff)} match {@link Instant#isBefore(Instant)}
     * identically even when {@code cutoff} carries sub-millisecond nanoseconds.
     */
    public static long exclusiveCutoffMillis(Instant cutoff) {
        Objects.requireNonNull(cutoff, "cutoff");
        return cutoff.getNano() % 1_000_000 != 0
                ? Math.addExact(cutoff.toEpochMilli(), 1L)
                : cutoff.toEpochMilli();
    }

    /** Reads a CLOB/TEXT/LONGTEXT column portably without leaking open character streams. */
    public static String readLargeText(ResultSet row, String column) throws SQLException {
        String value = row.getString(column);
        if (value != null) {
            return value;
        }
        try (Reader reader = row.getCharacterStream(column)) {
            if (reader == null) {
                return null;
            }
            StringBuilder builder = new StringBuilder();
            char[] buffer = new char[IO_BUFFER_SIZE];
            int count;
            while ((count = reader.read(buffer)) >= 0) {
                builder.append(buffer, 0, count);
            }
            return builder.toString();
        } catch (IOException error) {
            throw new SQLException("Failed to read large text column", error);
        }
    }

    /** Delegates unique-constraint detection across H2, PostgreSQL, and MySQL 8+. */
    public static boolean isDuplicateKey(Throwable error) {
        return JdbcTransactions.isDuplicateKey(error);
    }

    /** Computes a lowercase hexadecimal SHA-256 digest of a UTF-8 string. */
    public static String sha256Hex(String value) {
        Objects.requireNonNull(value, "value");
        return sha256Hex(value.getBytes(StandardCharsets.UTF_8));
    }

    /** Computes a lowercase hexadecimal SHA-256 digest of raw bytes. */
    public static String sha256Hex(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", error);
        }
    }
}
