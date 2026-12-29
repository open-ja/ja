/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.execution;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC DAO for durable per-run control commands persisted in {@code ja_run_command}.
 *
 * <p>Accepts a caller-owned {@link Connection} and never commits or rolls back; callers own
 * transaction boundaries and hold the canonical {@code ja_session -> ja_run} row locks.
 *
 * @author kongweiguang
 */
public final class JdbcRunCommandDao {
    private static final String SELECT_COLUMNS =
            "tenant_id, user_id, session_id, run_id, command_id, command_kind, operation_key, "
                    + "payload_json, actor, reason, created_at_ms, consumed_at_ms";

    private static final String INSERT_COMMAND =
            "INSERT INTO ja_run_command ("
                    + "tenant_id, user_id, session_id, run_id, command_id, command_kind, "
                    + "operation_key, payload_json, actor, reason, created_at_ms, consumed_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String SELECT_BY_OP_KEY =
            "SELECT " + SELECT_COLUMNS + " FROM ja_run_command "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND operation_key = ?";

    private static final String SELECT_PENDING_ALL =
            "SELECT " + SELECT_COLUMNS + " FROM ja_run_command "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND consumed_at_ms IS NULL "
                    + "ORDER BY created_at_ms ASC, command_id ASC LIMIT ?";

    private static final String SELECT_PENDING_BY_KIND =
            "SELECT " + SELECT_COLUMNS + " FROM ja_run_command "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND consumed_at_ms IS NULL AND command_kind = ? "
                    + "ORDER BY created_at_ms ASC, command_id ASC LIMIT ?";

    private static final String MARK_CONSUMED =
            "UPDATE ja_run_command SET consumed_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND command_id = ? AND consumed_at_ms IS NULL";

    private static final String EXISTS_PENDING_RESUME =
            "SELECT 1 FROM ja_run_command "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND command_kind = 'RESUME' AND consumed_at_ms IS NULL LIMIT 1";

    private static final String EXISTS_PENDING_STEER_OR_FOLLOW_UP =
            "SELECT 1 FROM ja_run_command "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND consumed_at_ms IS NULL AND command_kind IN ('STEER', 'FOLLOW_UP') LIMIT 1";

    private final JdbcCodec codec;

    /** Creates a command DAO backed by the shared JSON codec adapter. */
    public JdbcRunCommandDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Finds an existing command bound to {@code (runKey, operationKey)} for idempotent replay. */
    public Optional<RunCommand> findByOperationKey(
            Connection connection, RunKey runKey, String operationKey) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(operationKey, "operationKey");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_BY_OP_KEY)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            statement.setString(5, operationKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapCommand(rows)) : Optional.empty();
            }
        }
    }

    /** Inserts a new unconsumed {@link RunCommand} row inside the caller's transaction. */
    public RunCommand insert(Connection connection, RunCommand command) throws SQLException {
        Objects.requireNonNull(command, "command");
        Instant createdAt = command.createdAt().truncatedTo(ChronoUnit.MILLIS);
        RunCommand stored = new RunCommand(
                command.commandId(),
                command.runKey(),
                command.kind(),
                command.operationKey(),
                command.payload(),
                command.actor(),
                command.reason(),
                createdAt,
                null);
        try (PreparedStatement statement = connection.prepareStatement(INSERT_COMMAND)) {
            JdbcValues.bindRunKey(statement, 1, stored.runKey());
            statement.setString(5, stored.commandId());
            statement.setString(6, stored.kind().name());
            statement.setString(7, stored.operationKey());
            JdbcValues.setNullableString(
                    statement,
                    8,
                    stored.payload() == null
                            ? null
                            : codec.encodeJsonObject(MessageCodec.toJson(stored.payload())));
            JdbcValues.setNullableString(statement, 9, stored.actor());
            JdbcValues.setNullableString(statement, 10, stored.reason());
            statement.setLong(11, createdAt.toEpochMilli());
            JdbcValues.setNullableInstantMs(statement, 12, null);
            statement.executeUpdate();
        }
        return stored;
    }

    /** Lists unconsumed commands for {@code runKey} in creation order, optionally filtered by kind. */
    public List<RunCommand> pollPending(
            Connection connection, RunKey runKey, RunCommandKind kind, int limit)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        String sql = kind == null ? SELECT_PENDING_ALL : SELECT_PENDING_BY_KIND;
        List<RunCommand> results = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            if (kind == null) {
                statement.setInt(5, limit);
            } else {
                statement.setString(5, kind.name());
                statement.setInt(6, limit);
            }
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    results.add(mapCommand(rows));
                }
            }
        }
        return List.copyOf(results);
    }

    /** Idempotently stamps {@code consumed_at_ms} on unconsumed matching command rows. */
    public void markConsumed(
            Connection connection, RunKey runKey, List<String> commandIds, Instant now)
            throws SQLException {
        markConsumedByIds(connection, runKey, commandIds, now);
    }

    /** Static helper allowing transactional commit executors to consume commands without a codec. */
    static void markConsumedByIds(
            Connection connection, RunKey runKey, List<String> commandIds, Instant now)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(commandIds, "commandIds");
        Objects.requireNonNull(now, "now");
        if (commandIds.isEmpty()) {
            return;
        }
        long consumedAtMs = now.truncatedTo(ChronoUnit.MILLIS).toEpochMilli();
        try (PreparedStatement statement = connection.prepareStatement(MARK_CONSUMED)) {
            for (String commandId : commandIds) {
                statement.setLong(1, consumedAtMs);
                JdbcValues.bindRunKey(statement, 2, runKey);
                statement.setString(6, commandId);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    /** Returns {@code true} when {@code runKey} has at least one unconsumed {@code RESUME} command. */
    static boolean hasPendingResume(Connection connection, RunKey runKey) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        try (PreparedStatement statement = connection.prepareStatement(EXISTS_PENDING_RESUME)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /**
     * Returns {@code true} when {@code runKey} has any unconsumed {@code STEER} or
     * {@code FOLLOW_UP} command so {@code FinishRun(COMPLETED)} cannot strand accepted input.
     */
    static boolean hasPendingSteerOrFollowUp(Connection connection, RunKey runKey)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        try (PreparedStatement statement = connection.prepareStatement(
                EXISTS_PENDING_STEER_OR_FOLLOW_UP)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Maps one {@code ja_run_command} row back into an immutable {@link RunCommand}. */
    private RunCommand mapCommand(ResultSet row) throws SQLException {
        String payloadJson = JdbcValues.readLargeText(row, "payload_json");
        UserMessage payload = null;
        if (payloadJson != null) {
            Message decoded = MessageCodec.fromJson(codec.decodeJsonObject(payloadJson));
            if (!(decoded instanceof UserMessage user)) {
                throw JaException.protocolError("ja_run_command payload_json must decode to UserMessage");
            }
            payload = user;
        }
        return new RunCommand(
                row.getString("command_id"),
                JdbcValues.readRunKey(row),
                RunCommandKind.valueOf(row.getString("command_kind")),
                row.getString("operation_key"),
                payload,
                row.getString("actor"),
                JdbcValues.readLargeText(row, "reason"),
                JdbcValues.getInstantMs(row, "created_at_ms"),
                JdbcValues.getNullableInstantMs(row, "consumed_at_ms"));
    }
}
