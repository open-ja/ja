/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.execution;

import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * JDBC DAO for the unified {@code ja_tool_intent} preflight and outcome ledger.
 *
 * <p>Uses portable update-then-insert under the caller's {@code ja_session -> ja_run} lock and
 * preserves {@code created_at_ms} across transitions. Accepts a caller-owned {@link Connection}
 * and never commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcToolIntentDao {
    private static final int EXEC_KEY_QUERY_CHUNK_SIZE = 256;

    private static final String SELECT_COLUMNS =
            "tenant_id, user_id, session_id, run_id, batch_id, call_index, tool_call_id, "
                    + "tool_name, execution_key, intent_state, attempt, generation, arguments_json, "
                    + "tool_fingerprint, replay_policy, result_json, projected_result_json, "
                    + "resolution_actor, resolution_reason, tool_origin_json, updated_at_ms";

    private static final String SELECT_ONE =
            "SELECT " + SELECT_COLUMNS + " FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? AND call_index = ?";

    private static final String SELECT_BATCH =
            "SELECT " + SELECT_COLUMNS + " FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? "
                    + "ORDER BY call_index ASC";

    private static final String SELECT_ALL_BY_RUN =
            "SELECT " + SELECT_COLUMNS + " FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "ORDER BY batch_id ASC, call_index ASC";

    private static final String SELECT_EXEC_KEY_OWNER =
            "SELECT tenant_id, user_id, session_id, run_id, batch_id, call_index "
                    + "FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND execution_key = ?";

    private static final String EXISTS_BATCH =
            "SELECT 1 FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? LIMIT 1";

    private static final String EXISTS_OUTCOME_UNKNOWN_FOR_SESSION =
            "SELECT 1 FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND intent_state = 'OUTCOME_UNKNOWN' LIMIT 1";

    private static final String UPDATE_INTENT =
            "UPDATE ja_tool_intent SET tool_call_id = ?, tool_name = ?, execution_key = ?, "
                    + "intent_state = ?, attempt = ?, generation = ?, arguments_json = ?, "
                    + "tool_fingerprint = ?, replay_policy = ?, result_json = ?, "
                    + "projected_result_json = ?, resolution_actor = ?, resolution_reason = ?, "
                    + "tool_origin_json = ?, updated_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? AND call_index = ?";

    private static final String INSERT_INTENT =
            "INSERT INTO ja_tool_intent ("
                    + "tenant_id, user_id, session_id, run_id, batch_id, call_index, tool_call_id, "
                    + "tool_name, execution_key, intent_state, attempt, generation, arguments_json, "
                    + "tool_fingerprint, replay_policy, result_json, projected_result_json, "
                    + "resolution_actor, resolution_reason, tool_origin_json, "
                    + "created_at_ms, updated_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private final JdbcCodec codec;

    /** Creates a tool-intent DAO backed by the shared JSON codec adapter. */
    public JdbcToolIntentDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /**
     * Returns {@code true} if {@code executionKey} is already owned by a different intent
     * coordinate within the same tenant/user/session partition.
     */
    public boolean isExecutionKeyOwnedByOther(Connection connection, ToolIntent intent)
            throws SQLException {
        Objects.requireNonNull(intent, "intent");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_EXEC_KEY_OWNER)) {
            JdbcValues.bindSessionKey(statement, 1, intent.run().sessionKey());
            statement.setString(4, intent.executionKey());
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return false;
                }
                RunKey ownerRun = JdbcValues.readRunKey(rows);
                String ownerBatch = rows.getString("batch_id");
                int ownerCallIndex = rows.getInt("call_index");
                return !(ownerRun.equals(intent.run())
                        && ownerBatch.equals(intent.batchId())
                        && ownerCallIndex == intent.callIndex());
            }
        }
    }

    /**
     * Batch-checks whether any intent in {@code intents} collides on {@code execution_key} with a
     * different intent coordinate within the same tenant/user/session partition.
     *
     * <p>Executes chunked {@code IN (...)} queries instead of one round-trip per intent and
     * returns the first conflicting {@code executionKey} in {@code intents} order so callers keep
     * deterministic error reporting.
     */
    public Optional<String> findConflictingExecutionKey(
            Connection connection, SessionKey sessionKey, List<ToolIntent> intents)
            throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(intents, "intents");
        if (intents.isEmpty()) {
            return Optional.empty();
        }
        Map<String, List<ToolIntent>> byKey = new LinkedHashMap<>(intents.size());
        for (ToolIntent intent : intents) {
            Objects.requireNonNull(intent, "intent");
            if (!sessionKey.equals(intent.run().sessionKey())) {
                throw JaException.invalidArgument(
                        "ToolIntent sessionKey must match lookup sessionKey");
            }
            byKey.computeIfAbsent(intent.executionKey(), ignored -> new ArrayList<>(1)).add(intent);
        }
        List<String> keys = new ArrayList<>(byKey.keySet());
        Set<String> conflictingKeys = null;
        for (int start = 0; start < keys.size(); start += EXEC_KEY_QUERY_CHUNK_SIZE) {
            int end = Math.min(start + EXEC_KEY_QUERY_CHUNK_SIZE, keys.size());
            List<String> chunk = keys.subList(start, end);
            String sql = buildExecKeyOwnersSql(chunk.size());
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                JdbcValues.bindSessionKey(statement, 1, sessionKey);
                for (int i = 0; i < chunk.size(); i++) {
                    statement.setString(4 + i, chunk.get(i));
                }
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String execKey = rows.getString("execution_key");
                        RunKey ownerRun = JdbcValues.readRunKey(rows);
                        String ownerBatch = rows.getString("batch_id");
                        int ownerCallIndex = rows.getInt("call_index");
                        for (ToolIntent candidate : byKey.getOrDefault(execKey, List.of())) {
                            if (!(ownerRun.equals(candidate.run())
                                    && ownerBatch.equals(candidate.batchId())
                                    && ownerCallIndex == candidate.callIndex())) {
                                if (conflictingKeys == null) {
                                    conflictingKeys = new HashSet<>();
                                }
                                conflictingKeys.add(execKey);
                                break;
                            }
                        }
                    }
                }
            }
        }
        if (conflictingKeys == null) {
            return Optional.empty();
        }
        for (ToolIntent intent : intents) {
            if (conflictingKeys.contains(intent.executionKey())) {
                return Optional.of(intent.executionKey());
            }
        }
        return Optional.empty();
    }

    /** Returns {@code true} when at least one intent row already exists for {@code (runKey, batchId)}. */
    public boolean hasBatch(Connection connection, RunKey runKey, String batchId)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        try (PreparedStatement statement = connection.prepareStatement(EXISTS_BATCH)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            statement.setString(5, batchId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static String buildExecKeyOwnersSql(int batchSize) {
        StringBuilder sql = new StringBuilder(176 + batchSize * 3);
        sql.append("SELECT execution_key, tenant_id, user_id, session_id, run_id, batch_id, call_index ")
                .append("FROM ja_tool_intent ")
                .append("WHERE tenant_id = ? AND user_id = ? AND session_id = ? ")
                .append("AND execution_key IN (");
        for (int i = 0; i < batchSize; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('?');
        }
        sql.append(')');
        return sql.toString();
    }

    /** Returns {@code true} when any intent in {@code sessionKey} remains {@code OUTCOME_UNKNOWN}. */
    public boolean hasOutcomeUnknownForSession(Connection connection, SessionKey sessionKey)
            throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        try (PreparedStatement statement = connection.prepareStatement(
                EXISTS_OUTCOME_UNKNOWN_FOR_SESSION)) {
            JdbcValues.bindSessionKey(statement, 1, sessionKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Inserts or updates one intent row while preserving its original {@code created_at_ms}. */
    public void upsert(Connection connection, ToolIntent intent, Instant now) throws SQLException {
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(now, "now");
        String argsJson = codec.encodeJsonObject(intent.arguments());
        String resultJson = intent.result() == null
                ? null
                : codec.encodeToolResult(intent.result());
        String projectedResultJson = intent.projectedResult() == null
                ? null
                : codec.encodeToolResult(intent.projectedResult());
        String originJson = codec.encodeToolOrigin(intent.origin());
        try (PreparedStatement update = connection.prepareStatement(UPDATE_INTENT)) {
            update.setString(1, intent.toolCallId());
            update.setString(2, intent.toolName());
            update.setString(3, intent.executionKey());
            update.setString(4, intent.state().name());
            update.setInt(5, intent.attempt());
            update.setLong(6, intent.generation());
            update.setString(7, argsJson);
            update.setString(8, intent.toolFingerprint());
            update.setString(9, intent.replayPolicy().name());
            JdbcValues.setNullableString(update, 10, resultJson);
            JdbcValues.setNullableString(update, 11, projectedResultJson);
            JdbcValues.setNullableString(update, 12, intent.resolutionActor());
            JdbcValues.setNullableString(update, 13, intent.resolutionReason());
            update.setString(14, originJson);
            update.setLong(15, intent.updatedAt().toEpochMilli());
            JdbcValues.bindRunKey(update, 16, intent.run());
            update.setString(20, intent.batchId());
            update.setInt(21, intent.callIndex());
            if (update.executeUpdate() > 0) {
                return;
            }
        }
        try (PreparedStatement insert = connection.prepareStatement(INSERT_INTENT)) {
            bindInsert(insert, intent, argsJson, resultJson, projectedResultJson, originJson, now);
            insert.executeUpdate();
        }
    }

    /**
     * Inserts a batch of new tool-intent rows via JDBC batching instead of per-row update-then-insert
     * round-trips.
     *
     * <p>Callers must verify batch absence and {@code execution_key} uniqueness under the session
     * and run lock before invoking this method so duplicate-key violations remain exceptional.
     */
    public void insertBatch(Connection connection, List<ToolIntent> intents, Instant now)
            throws SQLException {
        Objects.requireNonNull(intents, "intents");
        Objects.requireNonNull(now, "now");
        if (intents.isEmpty()) {
            return;
        }
        try (PreparedStatement insert = connection.prepareStatement(INSERT_INTENT)) {
            for (ToolIntent intent : intents) {
                Objects.requireNonNull(intent, "intent");
                String argsJson = codec.encodeJsonObject(intent.arguments());
                String resultJson = intent.result() == null
                        ? null
                        : codec.encodeToolResult(intent.result());
                String projectedResultJson = intent.projectedResult() == null
                        ? null
                        : codec.encodeToolResult(intent.projectedResult());
                String originJson = codec.encodeToolOrigin(intent.origin());
                bindInsert(
                        insert,
                        intent,
                        argsJson,
                        resultJson,
                        projectedResultJson,
                        originJson,
                        now);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    private static void bindInsert(
            PreparedStatement insert,
            ToolIntent intent,
            String argsJson,
            String resultJson,
            String projectedResultJson,
            String originJson,
            Instant now) throws SQLException {
        JdbcValues.bindRunKey(insert, 1, intent.run());
        insert.setString(5, intent.batchId());
        insert.setInt(6, intent.callIndex());
        insert.setString(7, intent.toolCallId());
        insert.setString(8, intent.toolName());
        insert.setString(9, intent.executionKey());
        insert.setString(10, intent.state().name());
        insert.setInt(11, intent.attempt());
        insert.setLong(12, intent.generation());
        insert.setString(13, argsJson);
        insert.setString(14, intent.toolFingerprint());
        insert.setString(15, intent.replayPolicy().name());
        JdbcValues.setNullableString(insert, 16, resultJson);
        JdbcValues.setNullableString(insert, 17, projectedResultJson);
        JdbcValues.setNullableString(insert, 18, intent.resolutionActor());
        JdbcValues.setNullableString(insert, 19, intent.resolutionReason());
        insert.setString(20, originJson);
        insert.setLong(21, now.toEpochMilli());
        insert.setLong(22, intent.updatedAt().toEpochMilli());
    }

    /** Finds a single intent row by its composite primary key. */
    public Optional<ToolIntent> findOne(
            Connection connection, RunKey runKey, String batchId, int callIndex)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_ONE)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            statement.setString(5, batchId);
            statement.setInt(6, callIndex);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapRow(rows)) : Optional.empty();
            }
        }
    }

    /** Finds all intents for one batch in original {@code call_index} order. */
    public List<ToolIntent> findBatch(Connection connection, RunKey runKey, String batchId)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        List<ToolIntent> intents = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_BATCH)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            statement.setString(5, batchId);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    intents.add(mapRow(rows));
                }
            }
        }
        return List.copyOf(intents);
    }

    /** Finds all intents persisted for one run in deterministic batch/call-index order. */
    public List<ToolIntent> findAllForRun(Connection connection, RunKey runKey)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        List<ToolIntent> intents = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_ALL_BY_RUN)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    intents.add(mapRow(rows));
                }
            }
        }
        return List.copyOf(intents);
    }

    private ToolIntent mapRow(ResultSet row) throws SQLException {
        String resultJson = JdbcValues.readLargeText(row, "result_json");
        ToolResult result = resultJson == null ? null : codec.decodeToolResult(resultJson);
        String projectedJson = JdbcValues.readLargeText(row, "projected_result_json");
        ToolResult projectedResult = projectedJson == null
                ? null
                : codec.decodeToolResult(projectedJson);
        String originJson = JdbcValues.readLargeText(row, "tool_origin_json");
        if (originJson == null) {
            throw JaException.protocolError("Missing required tool_origin_json on ja_tool_intent");
        }
        ToolOrigin origin = codec.decodeToolOrigin(originJson);
        return new ToolIntent(
                JdbcValues.readRunKey(row),
                row.getString("batch_id"),
                row.getInt("call_index"),
                row.getString("tool_call_id"),
                row.getString("tool_name"),
                codec.decodeJsonObject(JdbcValues.readLargeText(row, "arguments_json")),
                row.getString("tool_fingerprint"),
                ReplayPolicy.valueOf(row.getString("replay_policy")),
                row.getString("execution_key"),
                ToolIntentState.valueOf(row.getString("intent_state")),
                row.getInt("attempt"),
                row.getLong("generation"),
                result,
                row.getString("resolution_actor"),
                JdbcValues.readLargeText(row, "resolution_reason"),
                JdbcValues.getInstantMs(row, "updated_at_ms"),
                origin,
                projectedResult);
    }
}
