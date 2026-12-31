/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.io.IOException;
import java.io.Reader;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Shared portable JDBC parameter binding, query execution, and large-object reading helpers used
 * by the 4-table WAL repository and schema verifier.
 *
 * @author kongweiguang
 */
final class JdbcValues {
    private static final int IO_BUFFER_SIZE = 8192;

    private JdbcValues() {
    }

    /** Callback binding parameters onto a freshly prepared JDBC statement. */
    @FunctionalInterface
    interface StatementBinder {
        /** Binds parameters on {@code statement}. */
        void bind(PreparedStatement statement) throws SQLException;
    }

    /** Callback mapping the current row of a {@link ResultSet} to a value. */
    @FunctionalInterface
    interface RowMapper<T> {
        /** Maps the current row. */
        T map(ResultSet row) throws SQLException;
    }

    /** Binds {@code (tenant_id, user_id, session_id)} starting at {@code index}. */
    static void bindSessionKey(PreparedStatement statement, int index, SessionKey key)
            throws SQLException {
        Objects.requireNonNull(key, "key");
        statement.setString(index, key.tenantId());
        statement.setString(index + 1, key.userId());
        statement.setString(index + 2, key.sessionId());
    }

    /** Returns {@code true} if the query produces at least one row. */
    static boolean exists(Connection connection, String sql, StatementBinder binder)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Queries at most one row without bound parameters, mapping it when present. */
    static <T> Optional<T> queryOne(Connection connection, String sql, RowMapper<T> mapper)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet rows = statement.executeQuery()) {
            return rows.next() ? Optional.of(mapper.map(rows)) : Optional.empty();
        }
    }

    /** Queries at most one row, mapping it when present. */
    static <T> Optional<T> queryOne(
            Connection connection, String sql, StatementBinder binder, RowMapper<T> mapper)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapper.map(rows)) : Optional.empty();
            }
        }
    }

    /** Queries all matching rows without bound parameters into an immutable list. */
    static <T> List<T> queryList(Connection connection, String sql, RowMapper<T> mapper)
            throws SQLException {
        List<T> results = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                results.add(mapper.map(rows));
            }
        }
        return List.copyOf(results);
    }

    /** Queries all matching rows into an immutable list. */
    static <T> List<T> queryList(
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
    static int update(Connection connection, String sql, StatementBinder binder)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            return statement.executeUpdate();
        }
    }

    /** Reads the canonical {@code (tenant_id, user_id, session_id)} prefix from a row. */
    static SessionKey readSessionKey(ResultSet row) throws SQLException {
        return new SessionKey(
                row.getString("tenant_id"),
                row.getString("user_id"),
                row.getString("session_id"));
    }

    /** Sets a nullable {@code VARCHAR} or unbounded text parameter portably. */
    static void setNullableString(PreparedStatement statement, int index, String value)
            throws SQLException {
        if (value == null) {
            statement.setNull(index, Types.VARCHAR);
        } else {
            statement.setString(index, value);
        }
    }

    /** Sets a nullable epoch-millisecond UTC timestamp parameter. */
    static void setNullableInstantMs(PreparedStatement statement, int index, Instant value)
            throws SQLException {
        if (value == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, value.toEpochMilli());
        }
    }

    /** Reads a nullable epoch-millisecond UTC timestamp column. */
    static Instant getNullableInstantMs(ResultSet row, String column) throws SQLException {
        long value = row.getLong(column);
        return row.wasNull() ? null : Instant.ofEpochMilli(value);
    }

    /** Reads a required epoch-millisecond UTC timestamp column. */
    static Instant getInstantMs(ResultSet row, String column) throws SQLException {
        return Instant.ofEpochMilli(row.getLong(column));
    }

    /** Reads a CLOB/TEXT/LONGTEXT column portably without leaking open character streams. */
    static String readLargeText(ResultSet row, String column) throws SQLException {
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
    static boolean isDuplicateKey(Throwable error) {
        return JdbcTransactions.isDuplicateKey(error);
    }
}
