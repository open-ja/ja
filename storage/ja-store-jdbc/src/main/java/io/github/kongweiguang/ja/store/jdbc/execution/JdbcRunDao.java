/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.execution;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * JDBC DAO for durable {@code ja_run} lifecycle rows and {@code ja_operation} idempotency bindings.
 *
 * <p>Preserves raw {@code generation} values even when {@code owner_id} and {@code lease_until_ms}
 * are cleared during suspension or {@code OUTCOME_UNKNOWN} transitions so subsequent claims always
 * advance the fencing token monotonically. Accepts a caller-owned {@link Connection} and never
 * commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcRunDao {
    private static final int STATUS_QUERY_CHUNK_SIZE = 256;

    private static final String SELECT_RUN_COLUMNS =
            "tenant_id, user_id, session_id, run_id, run_state, execution_phase, run_revision, "
                    + "owner_id, generation, lease_until_ms, first_entry_id, final_entry_id, "
                    + "parent_session_id, parent_run_id, subrun_depth, output_contract_id, "
                    + "output_contract_fingerprint, profile_json, accounting_json, "
                    + "estimated_cost_currency, estimated_cost_amount, "
                    + "terminal_result_json, error_code, error_message, cancellation_json, "
                    + "created_at_ms, updated_at_ms, completed_at_ms";

    private static final String SELECT_RUN_STATUS_COLUMNS =
            "tenant_id, user_id, session_id, run_id, run_state, run_revision, "
                    + "owner_id, generation, lease_until_ms, cancellation_json, "
                    + "updated_at_ms, completed_at_ms";

    private static final String SELECT_OPERATION =
            "SELECT request_fingerprint, run_id FROM ja_operation "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND operation_key = ?";

    private static final String INSERT_OPERATION =
            "INSERT INTO ja_operation ("
                    + "tenant_id, user_id, session_id, operation_key, request_fingerprint, "
                    + "run_id, created_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?)";

    private static final String INSERT_RUN =
            "INSERT INTO ja_run ("
                    + "tenant_id, user_id, session_id, run_id, run_state, execution_phase, "
                    + "run_revision, owner_id, generation, lease_until_ms, first_entry_id, "
                    + "final_entry_id, parent_session_id, parent_run_id, subrun_depth, "
                    + "output_contract_id, output_contract_fingerprint, profile_json, "
                    + "accounting_json, estimated_cost_currency, estimated_cost_amount, "
                    + "terminal_result_json, error_code, error_message, "
                    + "cancellation_json, created_at_ms, updated_at_ms, completed_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String UPDATE_RUN =
            "UPDATE ja_run SET run_state = ?, execution_phase = ?, run_revision = ?, "
                    + "owner_id = ?, generation = ?, lease_until_ms = ?, first_entry_id = ?, "
                    + "final_entry_id = ?, accounting_json = ?, "
                    + "estimated_cost_currency = ?, estimated_cost_amount = ?, "
                    + "terminal_result_json = ?, "
                    + "error_code = ?, error_message = ?, cancellation_json = ?, "
                    + "updated_at_ms = ?, completed_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";

    /**
     * Records a durable cancellation intent without mutating ownership, fencing generation, lease
     * expiry, or {@code run_revision}, preserving in-flight non-{@code SAFE} tool result commits.
     */
    private static final String UPDATE_CANCELLATION_INTENT =
            "UPDATE ja_run SET cancellation_json = ?, updated_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";

    /**
     * Converges an unleased {@code ACCEPTED} or {@code SUSPENDED} run directly to
     * {@code CANCELLED} while leaving the monotonic {@code generation} counter intact.
     */
    private static final String CONVERGE_CANCELLED =
            "UPDATE ja_run SET run_state = 'CANCELLED', execution_phase = 'FINALIZE_RUN', "
                    + "run_revision = run_revision + 1, owner_id = NULL, lease_until_ms = NULL, "
                    + "cancellation_json = ?, updated_at_ms = ?, completed_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";

    private static final String SELECT_RUN_BY_KEY =
            "SELECT " + SELECT_RUN_COLUMNS
                    + " FROM ja_run WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ?";

    private static final String SELECT_RUN_BY_KEY_FOR_UPDATE =
            SELECT_RUN_BY_KEY + " FOR UPDATE";

    private static final String SELECT_RUN_BY_KEY_FOR_UPDATE_SKIP_LOCKED =
            SELECT_RUN_BY_KEY + " FOR UPDATE SKIP LOCKED";

    private static final String SELECT_RUNS_BY_SESSION =
            "SELECT " + SELECT_RUN_COLUMNS
                    + " FROM ja_run WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "ORDER BY created_at_ms ASC, run_id ASC";

    private static final String SELECT_CHILDREN =
            "SELECT " + SELECT_RUN_COLUMNS
                    + " FROM ja_run WHERE tenant_id = ? AND user_id = ? "
                    + "AND parent_session_id = ? AND parent_run_id = ? "
                    + "ORDER BY created_at_ms ASC, run_id ASC";

    private static final String COUNT_ACTIVE_CHILDREN =
            "SELECT COUNT(*) FROM ja_run WHERE tenant_id = ? AND user_id = ? "
                    + "AND parent_session_id = ? AND parent_run_id = ? "
                    + "AND run_state IN ('ACCEPTED', 'RUNNING', 'SUSPENDED', 'PAUSED', "
                    + "'OUTCOME_UNKNOWN', 'CANCEL_REQUESTED')";

    /**
     * Single aggregation matching {@code StoredRun.effectiveState()} scoped to non-terminal rows
     * so {@code idx_ja_run_recovery} keeps cost proportional to active runs instead of history.
     */
    private static final String SUMMARIZE_RUN_STATES =
            "SELECT "
                    + "COALESCE(SUM(CASE WHEN run_state NOT IN ('COMPLETED', 'CANCELLED', 'FAILED') "
                    + "AND (cancellation_json IS NOT NULL "
                    + "OR run_state NOT IN ('SUSPENDED', 'PAUSED', 'OUTCOME_UNKNOWN')) "
                    + "THEN 1 ELSE 0 END), 0) AS active_runs, "
                    + "COALESCE(SUM(CASE WHEN run_state IN ('SUSPENDED', 'PAUSED') "
                    + "AND cancellation_json IS NULL "
                    + "THEN 1 ELSE 0 END), 0) AS waiting_runs, "
                    + "COALESCE(SUM(CASE WHEN run_state = 'OUTCOME_UNKNOWN' AND cancellation_json IS NULL "
                    + "THEN 1 ELSE 0 END), 0) AS unknown_outcome_runs "
                    + "FROM ja_run "
                    + "WHERE run_state IN ('ACCEPTED', 'RUNNING', 'SUSPENDED', 'PAUSED', "
                    + "'OUTCOME_UNKNOWN', 'CANCEL_REQUESTED')";

    /**
     * Aggregates projected scalar estimated-cost columns grouped by normalized currency code so
     * {@code idx_ja_run_cost} satisfies the query without scanning {@code accounting_json} CLOBs.
     */
    private static final String SELECT_ESTIMATED_COST_BY_CURRENCY =
            "SELECT estimated_cost_currency, SUM(estimated_cost_amount) AS total_amount "
                    + "FROM ja_run "
                    + "WHERE estimated_cost_currency IS NOT NULL "
                    + "AND estimated_cost_amount IS NOT NULL "
                    + "GROUP BY estimated_cost_currency";

    private static final String EXISTS_NON_TERMINAL_RUN =
            "SELECT 1 FROM ja_run WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_state IN ('ACCEPTED', 'RUNNING', 'SUSPENDED', 'PAUSED', "
                    + "'OUTCOME_UNKNOWN', 'CANCEL_REQUESTED') LIMIT 1";

    private static final String EXISTS_BLOCKED_CHILD_OUTSIDE_SESSION =
            "SELECT 1 FROM ja_run parent "
                    + "INNER JOIN ja_run child "
                    + "ON child.tenant_id = parent.tenant_id "
                    + "AND child.user_id = parent.user_id "
                    + "AND child.parent_session_id = parent.session_id "
                    + "AND child.parent_run_id = parent.run_id "
                    + "INNER JOIN ja_session child_session "
                    + "ON child_session.tenant_id = child.tenant_id "
                    + "AND child_session.user_id = child.user_id "
                    + "AND child_session.session_id = child.session_id "
                    + "WHERE parent.tenant_id = ? AND parent.user_id = ? AND parent.session_id = ? "
                    + "AND child.session_id <> parent.session_id "
                    + "AND (child.run_state NOT IN ('COMPLETED', 'CANCELLED', 'FAILED') "
                    + "OR child_session.archived_at_ms IS NULL "
                    + "OR child_session.archived_at_ms >= ?) "
                    + "LIMIT 1";

    private static final String RENEW_LEASE =
            "UPDATE ja_run SET lease_until_ms = ?, updated_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND owner_id = ? AND generation = ? "
                    + "AND (lease_until_ms IS NOT NULL AND lease_until_ms > ?) "
                    + "AND run_state NOT IN ('COMPLETED', 'CANCELLED', 'FAILED')";

    private static final String RECOVERABLE_PREDICATE =
            "r.run_state IN ('ACCEPTED', 'RUNNING', 'CANCEL_REQUESTED', 'PAUSED', 'SUSPENDED') "
                    + "AND (r.lease_until_ms IS NULL OR r.lease_until_ms <= ?) "
                    + "AND (r.run_state IN ('ACCEPTED', 'RUNNING', 'CANCEL_REQUESTED') "
                    + "OR (r.run_state = 'PAUSED' AND EXISTS ("
                    + "SELECT 1 FROM ja_run_command c "
                    + "WHERE c.tenant_id = r.tenant_id AND c.user_id = r.user_id "
                    + "AND c.session_id = r.session_id AND c.run_id = r.run_id "
                    + "AND c.command_kind = 'RESUME' AND c.consumed_at_ms IS NULL)) "
                    + "OR (r.run_state = 'SUSPENDED' AND EXISTS ("
                    + "SELECT 1 FROM ja_suspension s "
                    + "WHERE s.tenant_id = r.tenant_id AND s.user_id = r.user_id "
                    + "AND s.session_id = r.session_id AND s.run_id = r.run_id "
                    + "AND s.suspension_state IN ('READY', 'CANCELLED')) "
                    + "AND NOT EXISTS ("
                    + "SELECT 1 FROM ja_suspension s2 "
                    + "WHERE s2.tenant_id = r.tenant_id AND s2.user_id = r.user_id "
                    + "AND s2.session_id = r.session_id AND s2.run_id = r.run_id "
                    + "AND s2.suspension_state = 'OPEN'))) ";

    private static final String RECOVERABLE_ORDER =
            "ORDER BY r.run_id ASC, r.tenant_id ASC, r.user_id ASC, r.session_id ASC LIMIT ?";

    private static final String SELECT_RECOVERABLE =
            "SELECT " + SELECT_RUN_COLUMNS + " FROM ja_run r "
                    + "WHERE " + RECOVERABLE_PREDICATE
                    + RECOVERABLE_ORDER;

    private static final String SELECT_RECOVERABLE_AFTER =
            "SELECT " + SELECT_RUN_COLUMNS + " FROM ja_run r "
                    + "WHERE " + RECOVERABLE_PREDICATE
                    + "AND (r.run_id > ? "
                    + "OR (r.run_id = ? AND r.tenant_id > ?) "
                    + "OR (r.run_id = ? AND r.tenant_id = ? AND r.user_id > ?) "
                    + "OR (r.run_id = ? AND r.tenant_id = ? AND r.user_id = ? "
                    + "AND r.session_id > ?)) "
                    + RECOVERABLE_ORDER;

    private final JdbcCodec codec;

    /** Creates a run DAO backed by the shared JSON codec adapter. */
    public JdbcRunDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Looks up an idempotency operation binding within one session partition. */
    public Optional<OperationBinding> findOperation(
            Connection connection, SessionKey sessionKey, String operationKey) throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(operationKey, "operationKey");
        try (PreparedStatement statement = connection.prepareStatement(SELECT_OPERATION)) {
            JdbcValues.bindSessionKey(statement, 1, sessionKey);
            statement.setString(4, operationKey);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                return Optional.of(new OperationBinding(
                        rows.getString("request_fingerprint"),
                        rows.getString("run_id")));
            }
        }
    }

    /** Inserts an idempotency operation binding inside the caller's transaction. */
    public void insertOperation(
            Connection connection,
            SessionKey sessionKey,
            String operationKey,
            String requestFingerprint,
            String runId,
            Instant now) throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(operationKey, "operationKey");
        Objects.requireNonNull(requestFingerprint, "requestFingerprint");
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(now, "now");
        try (PreparedStatement statement = connection.prepareStatement(INSERT_OPERATION)) {
            JdbcValues.bindSessionKey(statement, 1, sessionKey);
            statement.setString(4, operationKey);
            statement.setString(5, requestFingerprint);
            statement.setString(6, runId);
            statement.setLong(7, now.toEpochMilli());
            statement.executeUpdate();
        }
    }

    /** Inserts a newly admitted durable run row; {@code first_entry_id} is nullable for entryless runs. */
    public void insertRun(Connection connection, StoredRun run) throws SQLException {
        Objects.requireNonNull(run, "run");
        try (PreparedStatement statement = connection.prepareStatement(INSERT_RUN)) {
            JdbcValues.bindRunKey(statement, 1, run.key());
            statement.setString(5, run.state().name());
            statement.setString(6, run.phase().name());
            statement.setLong(7, run.revision());
            ExecutionFence fence = run.fence();
            JdbcValues.setNullableString(statement, 8, fence == null ? null : fence.ownerId());
            statement.setLong(9, fence == null ? 0L : fence.generation());
            JdbcValues.setNullableInstantMs(statement, 10, fence == null ? null : fence.leaseUntil());
            JdbcValues.setNullableString(statement, 11, run.firstEntryId());
            JdbcValues.setNullableString(statement, 12, run.finalEntryId());
            JdbcValues.setNullableString(statement, 13, run.parentSessionId());
            JdbcValues.setNullableString(statement, 14, run.parentRunId());
            statement.setInt(15, run.subrunDepth());
            JdbcValues.setNullableString(statement, 16, run.outputContractId());
            JdbcValues.setNullableString(statement, 17, run.outputContractFingerprint());
            statement.setString(18, codec.encodeRunProfile(run.profile()));
            statement.setString(19, codec.encodeRunAccounting(run.accounting()));
            MoneyAmount estimatedCost = normalizedEstimatedCost(run.accounting());
            JdbcValues.setNullableString(statement, 20, estimatedCost == null ? null : estimatedCost.currency());
            JdbcValues.setNullableDecimal(statement, 21, estimatedCost == null ? null : estimatedCost.amount());
            JdbcValues.setNullableString(
                    statement,
                    22,
                    run.terminalResultJson() == null
                            ? null
                            : codec.encodeJsonObject(run.terminalResultJson()));
            JdbcValues.setNullableString(statement, 23, run.errorCode());
            JdbcValues.setNullableString(statement, 24, run.errorMessage());
            JdbcValues.setNullableString(
                    statement,
                    25,
                    run.cancellation() == null
                            ? null
                            : codec.encodeCancellationIntent(run.cancellation()));
            statement.setLong(26, run.createdAt().toEpochMilli());
            statement.setLong(27, run.updatedAt().toEpochMilli());
            JdbcValues.setNullableInstantMs(statement, 28, run.completedAt());
            statement.executeUpdate();
        }
    }

    /**
     * Updates mutable run columns while preserving the monotonic fencing {@code generation};
     * {@code first_entry_id} is nullable for entryless accounting-only runs.
     */
    public void updateRun(Connection connection, StoredRun run, long generation) throws SQLException {
        Objects.requireNonNull(run, "run");
        ExecutionFence fence = run.fence();
        // Never allow a caller-supplied fence (for example a restart resolution token) to regress
        // the monotonic fencing generation counter stored on ja_run.
        long persistedGeneration = Math.max(generation, fence == null ? 0L : fence.generation());
        try (PreparedStatement statement = connection.prepareStatement(UPDATE_RUN)) {
            statement.setString(1, run.state().name());
            statement.setString(2, run.phase().name());
            statement.setLong(3, run.revision());
            JdbcValues.setNullableString(statement, 4, fence == null ? null : fence.ownerId());
            statement.setLong(5, persistedGeneration);
            JdbcValues.setNullableInstantMs(statement, 6, fence == null ? null : fence.leaseUntil());
            JdbcValues.setNullableString(statement, 7, run.firstEntryId());
            JdbcValues.setNullableString(statement, 8, run.finalEntryId());
            statement.setString(9, codec.encodeRunAccounting(run.accounting()));
            MoneyAmount estimatedCost = normalizedEstimatedCost(run.accounting());
            JdbcValues.setNullableString(statement, 10, estimatedCost == null ? null : estimatedCost.currency());
            JdbcValues.setNullableDecimal(statement, 11, estimatedCost == null ? null : estimatedCost.amount());
            JdbcValues.setNullableString(
                    statement,
                    12,
                    run.terminalResultJson() == null
                            ? null
                            : codec.encodeJsonObject(run.terminalResultJson()));
            JdbcValues.setNullableString(statement, 13, run.errorCode());
            JdbcValues.setNullableString(statement, 14, run.errorMessage());
            JdbcValues.setNullableString(
                    statement,
                    15,
                    run.cancellation() == null
                            ? null
                            : codec.encodeCancellationIntent(run.cancellation()));
            statement.setLong(16, run.updatedAt().toEpochMilli());
            JdbcValues.setNullableInstantMs(statement, 17, run.completedAt());
            JdbcValues.bindRunKey(statement, 18, run.key());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Run row disappeared during update: " + run.runId());
            }
        }
    }

    /**
     * Persists a monotonic {@link CancellationIntent} without touching {@code owner_id},
     * {@code generation}, {@code lease_until_ms}, {@code run_revision}, or {@code run_state}.
     */
    public void updateCancellationIntent(
            Connection connection, RunKey runKey, CancellationIntent intent, Instant now)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(now, "now");
        try (PreparedStatement statement = connection.prepareStatement(UPDATE_CANCELLATION_INTENT)) {
            statement.setString(1, codec.encodeCancellationIntent(intent));
            statement.setLong(2, now.toEpochMilli());
            JdbcValues.bindRunKey(statement, 3, runKey);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException(
                        "Run row disappeared during cancellation intent update: " + runKey.runId());
            }
        }
    }

    /**
     * Converges an unleased {@code ACCEPTED} or {@code SUSPENDED} run directly to terminal
     * {@code CANCELLED} while preserving its monotonic fencing {@code generation}.
     */
    public void convergeCancelled(
            Connection connection, RunKey runKey, CancellationIntent intent, Instant now)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(now, "now");
        try (PreparedStatement statement = connection.prepareStatement(CONVERGE_CANCELLED)) {
            statement.setString(1, codec.encodeCancellationIntent(intent));
            statement.setLong(2, now.toEpochMilli());
            statement.setLong(3, now.toEpochMilli());
            JdbcValues.bindRunKey(statement, 4, runKey);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException(
                        "Run row disappeared during cancel convergence: " + runKey.runId());
            }
        }
    }

    /**
     * Batch-loads lightweight {@link RunStatus} projections in bounded chunks, omitting frozen
     * profile snapshots, accounting blobs, error messages, and terminal payloads.
     */
    public Map<RunKey, RunStatus> findRunStatuses(Connection connection, Collection<RunKey> keys)
            throws SQLException {
        Objects.requireNonNull(keys, "keys");
        if (keys.isEmpty()) {
            return Map.of();
        }
        LinkedHashSet<RunKey> unique = new LinkedHashSet<>(keys.size());
        for (RunKey key : keys) {
            unique.add(Objects.requireNonNull(key, "runKey"));
        }
        List<RunKey> ordered = new ArrayList<>(unique);
        Map<RunKey, RunStatus> result = new LinkedHashMap<>(ordered.size());
        for (int start = 0; start < ordered.size(); start += STATUS_QUERY_CHUNK_SIZE) {
            int end = Math.min(start + STATUS_QUERY_CHUNK_SIZE, ordered.size());
            List<RunKey> chunk = ordered.subList(start, end);
            String sql = buildRunStatusesSql(chunk.size());
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int param = 1;
                for (RunKey key : chunk) {
                    JdbcValues.bindRunKey(statement, param, key);
                    param += 4;
                }
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        RunStatus status = mapStatus(rows);
                        result.put(status.runKey(), status);
                    }
                }
            }
        }
        return Collections.unmodifiableMap(result);
    }

    private static String buildRunStatusesSql(int batchSize) {
        StringBuilder sql = new StringBuilder(160 + batchSize * 14);
        sql.append("SELECT ").append(SELECT_RUN_STATUS_COLUMNS)
                .append(" FROM ja_run WHERE (tenant_id, user_id, session_id, run_id) IN (");
        for (int i = 0; i < batchSize; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append("(?, ?, ?, ?)");
        }
        sql.append(')');
        return sql.toString();
    }

    /** Reads one run without locking. */
    public Optional<StoredRun> findRun(Connection connection, RunKey runKey) throws SQLException {
        return selectRunRecord(connection, runKey, false, false).map(RunRecord::run);
    }

    /** Reads and optionally locks one run row, exposing its raw monotonic generation counter. */
    public Optional<RunRecord> lockRun(Connection connection, RunKey runKey, boolean forUpdate)
            throws SQLException {
        return selectRunRecord(connection, runKey, forUpdate, false);
    }

    /**
     * Reads and optionally locks one run row using {@code FOR UPDATE SKIP LOCKED} when requested
     * so competing recovery workers return empty immediately instead of waiting on a peer lock.
     */
    public Optional<RunRecord> lockRunSkipLocked(
            Connection connection, RunKey runKey, boolean forUpdate, boolean skipLocked)
            throws SQLException {
        return selectRunRecord(connection, runKey, forUpdate, skipLocked);
    }

    /** Lists all runs belonging to a session in deterministic creation-time then run-id order. */
    public List<StoredRun> listRuns(Connection connection, SessionKey sessionKey)
            throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        List<StoredRun> runs = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_RUNS_BY_SESSION)) {
            JdbcValues.bindSessionKey(statement, 1, sessionKey);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    runs.add(mapRecord(rows).run());
                }
            }
        }
        return List.copyOf(runs);
    }

    /** Lists child runs spawned by {@code parentRun} in deterministic creation order. */
    public List<StoredRun> findChildren(Connection connection, RunKey parentRun) throws SQLException {
        Objects.requireNonNull(parentRun, "parentRun");
        List<StoredRun> children = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_CHILDREN)) {
            statement.setString(1, parentRun.tenantId());
            statement.setString(2, parentRun.userId());
            statement.setString(3, parentRun.sessionId());
            statement.setString(4, parentRun.runId());
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    children.add(mapRecord(rows).run());
                }
            }
        }
        return List.copyOf(children);
    }

    /** Counts child runs holding an active admission slot under the locked parent boundary. */
    public int countActiveChildren(Connection connection, RunKey parentRun) throws SQLException {
        Objects.requireNonNull(parentRun, "parentRun");
        try (PreparedStatement statement = connection.prepareStatement(COUNT_ACTIVE_CHILDREN)) {
            statement.setString(1, parentRun.tenantId());
            statement.setString(2, parentRun.userId());
            statement.setString(3, parentRun.sessionId());
            statement.setString(4, parentRun.runId());
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? rows.getInt(1) : 0;
            }
        }
    }

    /**
     * Aggregates effective run state counts over non-terminal rows and sums projected scalar
     * {@code estimated_cost_amount} values grouped by normalized uppercase currency code so
     * distinct currencies are never mixed and {@code accounting_json} CLOBs are never scanned.
     */
    public RunStateSummary summarizeRunStates(Connection connection) throws SQLException {
        int active = 0;
        int waiting = 0;
        int unknown = 0;
        try (PreparedStatement statement = connection.prepareStatement(SUMMARIZE_RUN_STATES);
                ResultSet rows = statement.executeQuery()) {
            if (rows.next()) {
                active = Math.toIntExact(rows.getLong("active_runs"));
                waiting = Math.toIntExact(rows.getLong("waiting_runs"));
                unknown = Math.toIntExact(rows.getLong("unknown_outcome_runs"));
            }
        }
        Map<String, BigDecimal> costByCurrency = new TreeMap<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_ESTIMATED_COST_BY_CURRENCY);
                ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                String currency = rows.getString("estimated_cost_currency");
                BigDecimal total = rows.getBigDecimal("total_amount");
                if (currency != null && !currency.isBlank() && total != null) {
                    costByCurrency.put(currency.trim().toUpperCase(Locale.ROOT), total);
                }
            }
        }
        return new RunStateSummary(active, waiting, unknown, costByCurrency);
    }

    /**
     * Extracts and normalizes the scalar estimated cost from {@code accounting}, returning
     * {@code null} when absent or incomplete so both projected SQL columns stay null together.
     */
    private static MoneyAmount normalizedEstimatedCost(RunAccounting accounting) {
        if (accounting == null) {
            return null;
        }
        MoneyAmount estimated = accounting.estimatedCost();
        if (estimated == null || estimated.amount() == null || estimated.currency() == null) {
            return null;
        }
        String currency = estimated.currency().trim().toUpperCase(Locale.ROOT);
        if (currency.isEmpty()) {
            return null;
        }
        return new MoneyAmount(estimated.amount(), currency);
    }

    /** Returns {@code true} if the session owns any non-terminal run (including suspended or unknown). */
    public boolean hasNonTerminalRun(Connection connection, SessionKey sessionKey)
            throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        try (PreparedStatement statement = connection.prepareStatement(EXISTS_NON_TERMINAL_RUN)) {
            JdbcValues.bindSessionKey(statement, 1, sessionKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /**
     * Returns {@code true} when any run in {@code parentSessionKey} acts as parent to a child run
     * in another session that is still non-terminal, unarchived, or archived at/after
     * {@code cutoff}.
     */
    public boolean hasBlockedChildOutsideSession(
            Connection connection, SessionKey parentSessionKey, Instant cutoff)
            throws SQLException {
        Objects.requireNonNull(parentSessionKey, "parentSessionKey");
        Objects.requireNonNull(cutoff, "cutoff");
        try (PreparedStatement statement = connection.prepareStatement(
                EXISTS_BLOCKED_CHILD_OUTSIDE_SESSION)) {
            JdbcValues.bindSessionKey(statement, 1, parentSessionKey);
            statement.setLong(4, JdbcValues.exclusiveCutoffMillis(cutoff));
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Renews an active, unexpired execution lease strictly matching owner id and fencing generation. */
    public boolean renew(
            Connection connection,
            RunKey runKey,
            ExecutionFence fence,
            Instant newLeaseUntil,
            Instant now) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(newLeaseUntil, "newLeaseUntil");
        Objects.requireNonNull(now, "now");
        try (PreparedStatement statement = connection.prepareStatement(RENEW_LEASE)) {
            statement.setLong(1, newLeaseUntil.toEpochMilli());
            statement.setLong(2, now.toEpochMilli());
            JdbcValues.bindRunKey(statement, 3, runKey);
            statement.setString(7, fence.ownerId());
            statement.setLong(8, fence.generation());
            statement.setLong(9, now.toEpochMilli());
            return statement.executeUpdate() == 1;
        }
    }

    /**
     * Scans runs eligible for lease claim or recovery ordered deterministically by
     * {@code (run_id, tenant_id, user_id, session_id)} with composite keyset pagination so
     * partitions sharing local run identifiers never skip rows.
     */
    public List<StoredRun> findRecoverable(
            Connection connection, Instant now, int limit, RecoveryCursor after)
            throws SQLException {
        Objects.requireNonNull(now, "now");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        String sql = after == null ? SELECT_RECOVERABLE : SELECT_RECOVERABLE_AFTER;
        List<StoredRun> matches = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, now.toEpochMilli());
            if (after == null) {
                statement.setInt(2, limit);
            } else {
                statement.setString(2, after.runId());
                statement.setString(3, after.runId());
                statement.setString(4, after.tenantId());
                statement.setString(5, after.runId());
                statement.setString(6, after.tenantId());
                statement.setString(7, after.userId());
                statement.setString(8, after.runId());
                statement.setString(9, after.tenantId());
                statement.setString(10, after.userId());
                statement.setString(11, after.sessionId());
                statement.setInt(12, limit);
            }
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    matches.add(mapRecord(rows).run());
                }
            }
        }
        return List.copyOf(matches);
    }

    private Optional<RunRecord> selectRunRecord(
            Connection connection, RunKey runKey, boolean forUpdate, boolean skipLocked)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        String sql;
        if (!forUpdate) {
            sql = SELECT_RUN_BY_KEY;
        } else if (skipLocked) {
            sql = SELECT_RUN_BY_KEY_FOR_UPDATE_SKIP_LOCKED;
        } else {
            sql = SELECT_RUN_BY_KEY_FOR_UPDATE;
        }
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            JdbcValues.bindRunKey(statement, 1, runKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(mapRecord(rows)) : Optional.empty();
            }
        }
    }

    private RunRecord mapRecord(ResultSet row) throws SQLException {
        String ownerId = row.getString("owner_id");
        long rawGeneration = row.getLong("generation");
        Instant leaseUntil = JdbcValues.getNullableInstantMs(row, "lease_until_ms");
        ExecutionFence fence = ownerId != null && leaseUntil != null
                ? new ExecutionFence(ownerId, rawGeneration, leaseUntil)
                : null;
        String terminalJson = JdbcValues.readLargeText(row, "terminal_result_json");
        JsonObject terminalResult = terminalJson == null
                ? null
                : codec.decodeJsonObject(terminalJson);
        String cancellationJson = JdbcValues.readLargeText(row, "cancellation_json");
        CancellationIntent cancellation = cancellationJson == null
                ? null
                : codec.decodeCancellationIntent(cancellationJson);
        StoredRun run = new StoredRun(
                JdbcValues.readRunKey(row),
                RunState.valueOf(row.getString("run_state")),
                ExecutionPhase.valueOf(row.getString("execution_phase")),
                row.getLong("run_revision"),
                fence,
                row.getString("first_entry_id"),
                row.getString("final_entry_id"),
                codec.decodeRunProfile(JdbcValues.readLargeText(row, "profile_json")),
                codec.decodeRunAccounting(JdbcValues.readLargeText(row, "accounting_json")),
                row.getString("output_contract_id"),
                row.getString("output_contract_fingerprint"),
                row.getString("parent_session_id"),
                row.getString("parent_run_id"),
                row.getInt("subrun_depth"),
                row.getString("error_code"),
                JdbcValues.readLargeText(row, "error_message"),
                terminalResult,
                JdbcValues.getInstantMs(row, "created_at_ms"),
                JdbcValues.getInstantMs(row, "updated_at_ms"),
                JdbcValues.getNullableInstantMs(row, "completed_at_ms"),
                cancellation);
        return new RunRecord(run, rawGeneration);
    }

    private RunStatus mapStatus(ResultSet row) throws SQLException {
        String ownerId = row.getString("owner_id");
        long rawGeneration = row.getLong("generation");
        Instant leaseUntil = JdbcValues.getNullableInstantMs(row, "lease_until_ms");
        ExecutionFence fence = ownerId != null && leaseUntil != null
                ? new ExecutionFence(ownerId, rawGeneration, leaseUntil)
                : null;
        String cancellationJson = JdbcValues.readLargeText(row, "cancellation_json");
        CancellationIntent cancellation = cancellationJson == null
                ? null
                : codec.decodeCancellationIntent(cancellationJson);
        return new RunStatus(
                JdbcValues.readRunKey(row),
                RunState.valueOf(row.getString("run_state")),
                row.getLong("run_revision"),
                fence,
                cancellation,
                JdbcValues.getInstantMs(row, "updated_at_ms"),
                JdbcValues.getNullableInstantMs(row, "completed_at_ms"));
    }

    /** Copies a {@link StoredRun} replacing only the mutable transition fields. */
    public static StoredRun copyRun(
            StoredRun base,
            RunState state,
            ExecutionPhase phase,
            long revision,
            ExecutionFence fence,
            String firstEntryId,
            String finalEntryId,
            RunAccounting accounting,
            String errorCode,
            String errorMessage,
            JsonObject terminalResultJson,
            Instant updatedAt,
            Instant completedAt) {
        return new StoredRun(
                base.key(),
                state,
                phase,
                revision,
                fence,
                firstEntryId,
                finalEntryId,
                base.profile(),
                accounting,
                base.outputContractId(),
                base.outputContractFingerprint(),
                base.parentSessionId(),
                base.parentRunId(),
                base.subrunDepth(),
                errorCode,
                errorMessage,
                terminalResultJson,
                base.createdAt(),
                updatedAt,
                completedAt,
                base.cancellation());
    }

    /** Builds the initial persisted {@link StoredRun} binding the start fence and first entry id. */
    public static StoredRun withStartBinding(
            StoredRun incoming, ExecutionFence fence, String firstEntryId, Instant now) {
        return new StoredRun(
                incoming.key(),
                incoming.state(),
                incoming.phase(),
                incoming.revision(),
                fence,
                firstEntryId,
                incoming.finalEntryId(),
                incoming.profile(),
                incoming.accounting(),
                incoming.outputContractId(),
                incoming.outputContractFingerprint(),
                incoming.parentSessionId(),
                incoming.parentRunId(),
                incoming.subrunDepth(),
                incoming.errorCode(),
                incoming.errorMessage(),
                incoming.terminalResultJson(),
                incoming.createdAt(),
                now,
                incoming.completedAt(),
                incoming.cancellation());
    }

    /** Stored idempotency binding pairing a request fingerprint with its run id. */
    public record OperationBinding(String requestFingerprint, String runId) {
    }

    /** Persisted run paired with its monotonic raw fencing generation column. */
    public record RunRecord(StoredRun run, long rawGeneration) {
    }
}
