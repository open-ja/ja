/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.execution;

import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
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
 * <p>Uses portable update-then-insert for individual updates and JDBC batching for new batches
 * under the caller's {@code ja_session -> ja_run} lock while preserving {@code created_at_ms}.
 * Accepts a caller-owned {@link Connection} and never commits or rolls back.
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
                    + "AND run_id = ? AND batch_id = ? ORDER BY call_index ASC";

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

    private static final String EXISTS_INTENT =
            "SELECT 1 FROM ja_tool_intent "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? AND call_index = ? LIMIT 1";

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

    /** Key prefix (6) + {@code created_at_ms} (1) precede the 15 mutable columns shared with {@link #UPDATE_INTENT}. */
    private static final String INSERT_INTENT =
            "INSERT INTO ja_tool_intent ("
                    + "tenant_id, user_id, session_id, run_id, batch_id, call_index, created_at_ms, "
                    + "tool_call_id, tool_name, execution_key, intent_state, attempt, generation, "
                    + "arguments_json, tool_fingerprint, replay_policy, result_json, "
                    + "projected_result_json, resolution_actor, resolution_reason, "
                    + "tool_origin_json, updated_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private final JdbcCodec codec;

    /** Creates a tool-intent DAO backed by the shared JSON codec adapter. */
    public JdbcToolIntentDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Returns {@code true} if {@code executionKey} is owned by a different intent coordinate. */
    public boolean isExecutionKeyOwnedByOther(Connection connection, ToolIntent intent)
            throws SQLException {
        Objects.requireNonNull(intent, "intent");
        return JdbcValues.queryOne(
                connection,
                SELECT_EXEC_KEY_OWNER,
                s -> {
                    JdbcValues.bindSessionKey(s, 1, intent.run().sessionKey());
                    s.setString(4, intent.executionKey());
                },
                rows -> !matchesCoordinate(rows, intent)).orElse(false);
    }

    /**
     * Batch-checks {@code execution_key} ownership using chunked {@code IN (...)} queries and
     * returns the first conflicting key in input order.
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
                throw JaException.invalidArgument("ToolIntent sessionKey must match lookup sessionKey");
            }
            byKey.computeIfAbsent(intent.executionKey(), ignored -> new ArrayList<>(1)).add(intent);
        }
        List<String> keys = new ArrayList<>(byKey.keySet());
        Set<String> conflictingKeys = new HashSet<>();
        for (int start = 0; start < keys.size(); start += EXEC_KEY_QUERY_CHUNK_SIZE) {
            List<String> chunk = keys.subList(start, Math.min(start + EXEC_KEY_QUERY_CHUNK_SIZE, keys.size()));
            StringBuilder sql = new StringBuilder(176 + chunk.size() * 3)
                    .append("SELECT execution_key, tenant_id, user_id, session_id, run_id, batch_id, call_index ")
                    .append("FROM ja_tool_intent WHERE tenant_id = ? AND user_id = ? AND session_id = ? ")
                    .append("AND execution_key IN (");
            JdbcValues.appendPlaceholders(sql, chunk.size());
            sql.append(')');
            try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
                JdbcValues.bindSessionKey(statement, 1, sessionKey);
                for (int i = 0; i < chunk.size(); i++) {
                    statement.setString(4 + i, chunk.get(i));
                }
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String execKey = rows.getString("execution_key");
                        for (ToolIntent candidate : byKey.getOrDefault(execKey, List.of())) {
                            if (!matchesCoordinate(rows, candidate)) {
                                conflictingKeys.add(execKey);
                                break;
                            }
                        }
                    }
                }
            }
        }
        if (conflictingKeys.isEmpty()) {
            return Optional.empty();
        }
        for (ToolIntent intent : intents) {
            if (conflictingKeys.contains(intent.executionKey())) {
                return Optional.of(intent.executionKey());
            }
        }
        return Optional.empty();
    }

    /** Returns {@code true} when at least one intent row exists for {@code (runKey, batchId)}. */
    public boolean hasBatch(Connection connection, RunKey runKey, String batchId)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcValues.exists(
                connection, EXISTS_BATCH, s -> JdbcValues.bindBatchKey(s, 1, runKey, batchId));
    }

    /**
     * Returns {@code true} when an intent matching {@code intentId} ({@code batchId:callIndex})
     * exists in any batch of {@code runKey}.
     *
     * <p>Parses from the last colon and verifies canonical round-trip formatting so batch IDs
     * containing colons resolve cleanly while non-canonical indices (such as {@code "+1"} or
     * {@code "01"}) return {@code false}, matching {@code ToolIntent#intentId()} equality.
     */
    public boolean hasIntent(Connection connection, RunKey runKey, String intentId)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        if (intentId == null) {
            return false;
        }
        int separator = intentId.lastIndexOf(':');
        if (separator <= 0 || separator == intentId.length() - 1) {
            return false;
        }
        String batchId = intentId.substring(0, separator);
        int callIndex;
        try {
            callIndex = Integer.parseInt(intentId.substring(separator + 1));
        } catch (NumberFormatException ignored) {
            return false;
        }
        if (callIndex < 0 || !(batchId + ":" + callIndex).equals(intentId)) {
            return false;
        }
        return JdbcValues.exists(
                connection,
                EXISTS_INTENT,
                s -> {
                    JdbcValues.bindBatchKey(s, 1, runKey, batchId);
                    s.setInt(6, callIndex);
                });
    }

    /** Returns {@code true} when any intent in {@code sessionKey} remains {@code OUTCOME_UNKNOWN}. */
    public boolean hasOutcomeUnknownForSession(Connection connection, SessionKey sessionKey)
            throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return JdbcValues.exists(
                connection, EXISTS_OUTCOME_UNKNOWN_FOR_SESSION, s -> JdbcValues.bindSessionKey(s, 1, sessionKey));
    }

    /** Inserts or updates one intent row while preserving its original {@code created_at_ms}. */
    public void upsert(Connection connection, ToolIntent intent, Instant now) throws SQLException {
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(now, "now");
        EncodedIntent encoded = encode(intent);
        int updated = JdbcValues.update(connection, UPDATE_INTENT, s -> {
            int next = bindMutableColumns(s, 1, intent, encoded);
            JdbcValues.bindBatchKey(s, next, intent.run(), intent.batchId());
            s.setInt(next + 5, intent.callIndex());
        });
        if (updated > 0) {
            return;
        }
        JdbcValues.update(connection, INSERT_INTENT, s -> bindInsert(s, intent, encoded, now));
    }

    /**
     * Inserts a batch of new tool-intent rows via JDBC batching (keeping {@code PrepareToolBatch}
     * to three SQL round-trips total once batch absence and {@code execution_key} uniqueness are checked).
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
                bindInsert(insert, intent, encode(intent), now);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    /** Finds a single intent row by its composite primary key. */
    public Optional<ToolIntent> findOne(
            Connection connection, RunKey runKey, String batchId, int callIndex)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcValues.queryOne(
                connection,
                SELECT_ONE,
                s -> {
                    JdbcValues.bindBatchKey(s, 1, runKey, batchId);
                    s.setInt(6, callIndex);
                },
                this::mapRow);
    }

    /** Finds all intents for one batch in original {@code call_index} order. */
    public List<ToolIntent> findBatch(Connection connection, RunKey runKey, String batchId)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcValues.queryList(
                connection,
                SELECT_BATCH,
                s -> JdbcValues.bindBatchKey(s, 1, runKey, batchId),
                this::mapRow);
    }

    /** Finds all intents persisted for one run in deterministic batch/call-index order. */
    public List<ToolIntent> findAllForRun(Connection connection, RunKey runKey)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcValues.queryList(
                connection,
                SELECT_ALL_BY_RUN,
                s -> JdbcValues.bindRunKey(s, 1, runKey),
                this::mapRow);
    }

    private EncodedIntent encode(ToolIntent intent) {
        return new EncodedIntent(
                codec.encodeJsonObject(intent.arguments()),
                intent.result() == null ? null : codec.encodeToolResult(intent.result()),
                intent.projectedResult() == null ? null : codec.encodeToolResult(intent.projectedResult()),
                codec.encodeToolOrigin(intent.origin()));
    }

    private static void bindInsert(
            PreparedStatement insert, ToolIntent intent, EncodedIntent encoded, Instant now)
            throws SQLException {
        JdbcValues.bindBatchKey(insert, 1, intent.run(), intent.batchId());
        insert.setInt(6, intent.callIndex());
        insert.setLong(7, now.toEpochMilli());
        bindMutableColumns(insert, 8, intent, encoded);
    }

    private static int bindMutableColumns(
            PreparedStatement statement, int startIndex, ToolIntent intent, EncodedIntent encoded)
            throws SQLException {
        int i = startIndex;
        statement.setString(i++, intent.toolCallId());
        statement.setString(i++, intent.toolName());
        statement.setString(i++, intent.executionKey());
        statement.setString(i++, intent.state().name());
        statement.setInt(i++, intent.attempt());
        statement.setLong(i++, intent.generation());
        statement.setString(i++, encoded.argumentsJson());
        statement.setString(i++, intent.toolFingerprint());
        statement.setString(i++, intent.replayPolicy().name());
        JdbcValues.setNullableString(statement, i++, encoded.resultJson());
        JdbcValues.setNullableString(statement, i++, encoded.projectedResultJson());
        JdbcValues.setNullableString(statement, i++, intent.resolutionActor());
        JdbcValues.setNullableString(statement, i++, intent.resolutionReason());
        statement.setString(i++, encoded.originJson());
        statement.setLong(i++, intent.updatedAt().toEpochMilli());
        return i;
    }

    private static boolean matchesCoordinate(ResultSet row, ToolIntent candidate) throws SQLException {
        return JdbcValues.readRunKey(row).equals(candidate.run())
                && row.getString("batch_id").equals(candidate.batchId())
                && row.getInt("call_index") == candidate.callIndex();
    }

    private ToolIntent mapRow(ResultSet row) throws SQLException {
        String resultJson = JdbcValues.readLargeText(row, "result_json");
        ToolResult result = resultJson == null ? null : codec.decodeToolResult(resultJson);
        String projectedJson = JdbcValues.readLargeText(row, "projected_result_json");
        ToolResult projectedResult = projectedJson == null ? null : codec.decodeToolResult(projectedJson);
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

    private record EncodedIntent(
            String argumentsJson,
            String resultJson,
            String projectedResultJson,
            String originJson) {
    }
}
