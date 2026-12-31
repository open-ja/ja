/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.suspension;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.store.transition.SuspensionTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC DAO for unified {@code ja_suspension} batches and {@code ja_suspension_item} rows covering
 * tool approvals, user input, and child waits.
 *
 * <p>Accepts a caller-owned {@link Connection} and never commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcSuspensionDao {
    /** Reserved actor identity accepted for trusted clock-driven suspension expirations. */
    public static final String SYSTEM_EXPIRY_ACTOR = SuspensionTransitionRules.SYSTEM_EXPIRY_ACTOR;

    private static final String SELECT_BATCH_COLUMNS =
            "tenant_id, user_id, session_id, run_id, batch_id, revision, suspension_state, "
                    + "created_at_ms, ready_at_ms";

    private static final String SELECT_ITEM_COLUMNS =
            "item_id, ordinal, intent_id, request_json, expires_at_ms, item_state, "
                    + "answer_json, actor, operation_key, decided_at_ms";

    private static final String INSERT_BATCH =
            "INSERT INTO ja_suspension ("
                    + "tenant_id, user_id, session_id, run_id, batch_id, revision, "
                    + "suspension_state, created_at_ms, updated_at_ms, ready_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String UPDATE_BATCH =
            "UPDATE ja_suspension SET revision = ?, suspension_state = ?, updated_at_ms = ?, "
                    + "ready_at_ms = ? WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ?";

    private static final String INSERT_ITEM =
            "INSERT INTO ja_suspension_item ("
                    + "tenant_id, user_id, session_id, run_id, batch_id, item_id, ordinal, "
                    + "intent_id, item_kind, item_state, expires_at_ms, request_json, answer_json, "
                    + "actor, operation_key, created_at_ms, decided_at_ms, updated_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String UPDATE_ITEM =
            "UPDATE ja_suspension_item SET item_state = ?, answer_json = ?, actor = ?, "
                    + "operation_key = ?, decided_at_ms = ?, updated_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? AND item_id = ?";

    private static final String SELECT_BATCH_BY_ID =
            "SELECT " + SELECT_BATCH_COLUMNS + " FROM ja_suspension "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? AND batch_id = ?";
    private static final String SELECT_BATCH_BY_ID_FOR_UPDATE = SELECT_BATCH_BY_ID + " FOR UPDATE";

    private static final String SELECT_ALL_OPEN_BATCHES =
            "SELECT " + SELECT_BATCH_COLUMNS + " FROM ja_suspension "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ? "
                    + "AND suspension_state IN ('OPEN', 'READY') ORDER BY created_at_ms ASC, batch_id ASC";
    private static final String SELECT_ALL_OPEN_BATCHES_FOR_UPDATE = SELECT_ALL_OPEN_BATCHES + " FOR UPDATE";

    private static final String SELECT_OPEN_BATCH = SELECT_ALL_OPEN_BATCHES + " LIMIT 1";
    private static final String SELECT_OPEN_BATCH_FOR_UPDATE = SELECT_OPEN_BATCH + " FOR UPDATE";

    private static final String SELECT_ITEMS_BY_BATCH =
            "SELECT " + SELECT_ITEM_COLUMNS + " FROM ja_suspension_item "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND run_id = ? AND batch_id = ? ORDER BY ordinal ASC";
    private static final String SELECT_ITEMS_BY_BATCH_FOR_UPDATE = SELECT_ITEMS_BY_BATCH + " FOR UPDATE";

    private static final String EXISTS_CLAIMABLE_FOR_RUN =
            "SELECT 1 FROM ja_suspension s "
                    + "WHERE s.tenant_id = ? AND s.user_id = ? AND s.session_id = ? AND s.run_id = ? "
                    + "AND s.suspension_state IN ('READY', 'CANCELLED') "
                    + "AND NOT EXISTS (SELECT 1 FROM ja_suspension s2 WHERE s2.tenant_id = s.tenant_id "
                    + "AND s2.user_id = s.user_id AND s2.session_id = s.session_id AND s2.run_id = s.run_id "
                    + "AND s2.suspension_state = 'OPEN') LIMIT 1";

    private static final String EXISTS_NON_TERMINAL_FOR_SESSION =
            "SELECT 1 FROM ja_suspension WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                    + "AND suspension_state IN ('OPEN', 'READY') LIMIT 1";

    private static final String SUSPENSION_ITEM_JOIN_BASE =
            "SELECT i.tenant_id, i.user_id, i.session_id, i.run_id, i.batch_id, "
                    + "i.item_id, i.ordinal, i.intent_id, i.request_json, i.expires_at_ms, "
                    + "i.item_state, i.answer_json, i.actor, i.operation_key, i.decided_at_ms "
                    + "FROM ja_suspension_item i INNER JOIN ja_suspension s "
                    + "ON s.tenant_id = i.tenant_id AND s.user_id = i.user_id "
                    + "AND s.session_id = i.session_id AND s.run_id = i.run_id "
                    + "AND s.batch_id = i.batch_id "
                    + "WHERE s.suspension_state = 'OPEN' AND i.item_state = 'PENDING' ";

    private static final String DUE_SELECT_BASE =
            SUSPENSION_ITEM_JOIN_BASE + "AND i.expires_at_ms IS NOT NULL AND i.expires_at_ms <= ? ";
    private static final String OPEN_BY_KIND_SELECT_BASE =
            SUSPENSION_ITEM_JOIN_BASE + "AND i.item_kind = ? ";

    private static final String DUE_CURSOR_AFTER_CLAUSE =
            "AND (i.item_id > ? "
                    + "OR (i.item_id = ? AND i.tenant_id > ?) "
                    + "OR (i.item_id = ? AND i.tenant_id = ? AND i.user_id > ?) "
                    + "OR (i.item_id = ? AND i.tenant_id = ? AND i.user_id = ? AND i.session_id > ?) "
                    + "OR (i.item_id = ? AND i.tenant_id = ? AND i.user_id = ? AND i.session_id = ? AND i.run_id > ?) "
                    + "OR (i.item_id = ? AND i.tenant_id = ? AND i.user_id = ? AND i.session_id = ? "
                    + "AND i.run_id = ? AND i.batch_id > ?)) ";

    private static final String DUE_ORDER =
            "ORDER BY i.item_id ASC, i.tenant_id ASC, i.user_id ASC, i.session_id ASC, "
                    + "i.run_id ASC, i.batch_id ASC LIMIT ?";

    private static final String SELECT_DUE = DUE_SELECT_BASE + DUE_ORDER;
    private static final String SELECT_DUE_AFTER = DUE_SELECT_BASE + DUE_CURSOR_AFTER_CLAUSE + DUE_ORDER;
    private static final String SELECT_OPEN_BY_KIND = OPEN_BY_KIND_SELECT_BASE + DUE_ORDER;
    private static final String SELECT_OPEN_BY_KIND_AFTER =
            OPEN_BY_KIND_SELECT_BASE + DUE_CURSOR_AFTER_CLAUSE + DUE_ORDER;

    private final JdbcCodec codec;

    /** Creates a suspension DAO backed by the shared JSON codec adapter. */
    public JdbcSuspensionDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Inserts a new suspension batch and all of its items inside the caller's transaction. */
    public void insertBatch(Connection connection, SuspensionBatch batch, Instant now)
            throws SQLException {
        Objects.requireNonNull(batch, "batch");
        Objects.requireNonNull(now, "now");
        long createdAtMs = batch.createdAt().toEpochMilli();
        long nowMs = now.toEpochMilli();
        JdbcValues.update(connection, INSERT_BATCH, s -> {
            JdbcValues.bindBatchKey(s, 1, batch.run(), batch.batchId());
            s.setLong(6, batch.revision());
            s.setString(7, batch.state().name());
            s.setLong(8, createdAtMs);
            s.setLong(9, nowMs);
            JdbcValues.setNullableInstantMs(s, 10, batch.readyAt());
        });
        if (batch.items().isEmpty()) {
            return;
        }
        try (PreparedStatement insertItem = connection.prepareStatement(INSERT_ITEM)) {
            for (SuspensionItem item : batch.items()) {
                JdbcValues.bindBatchKey(insertItem, 1, batch.run(), batch.batchId());
                insertItem.setString(6, item.itemId());
                insertItem.setInt(7, item.ordinal());
                JdbcValues.setNullableString(insertItem, 8, item.intentId());
                insertItem.setString(9, item.kind().name());
                insertItem.setString(10, item.state().name());
                JdbcValues.setNullableInstantMs(insertItem, 11, item.effectiveExpiresAt());
                insertItem.setString(12, codec.encodeSuspensionRequest(item.request()));
                JdbcValues.setNullableString(
                        insertItem, 13, item.answer() == null ? null : codec.encodeSuspensionAnswer(item.answer()));
                JdbcValues.setNullableString(insertItem, 14, item.actor());
                JdbcValues.setNullableString(insertItem, 15, item.operationKey());
                insertItem.setLong(16, createdAtMs);
                JdbcValues.setNullableInstantMs(insertItem, 17, item.decidedAt());
                insertItem.setLong(18, nowMs);
                insertItem.addBatch();
            }
            insertItem.executeBatch();
        }
    }

    /** Updates batch revision, lifecycle state, and ready timestamp. */
    public void updateBatch(Connection connection, SuspensionBatch batch, Instant now)
            throws SQLException {
        Objects.requireNonNull(batch, "batch");
        Objects.requireNonNull(now, "now");
        JdbcValues.updateOne(
                connection,
                UPDATE_BATCH,
                s -> {
                    s.setLong(1, batch.revision());
                    s.setString(2, batch.state().name());
                    s.setLong(3, now.toEpochMilli());
                    JdbcValues.setNullableInstantMs(s, 4, batch.readyAt());
                    JdbcValues.bindBatchKey(s, 5, batch.run(), batch.batchId());
                },
                "Suspension batch disappeared during update: " + batch.batchId());
    }

    /** Updates a single suspension item's state, answer, actor, operation key, and timestamp. */
    public void updateItem(
            Connection connection, RunKey runKey, String batchId, SuspensionItem item, Instant now)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(now, "now");
        JdbcValues.updateOne(
                connection,
                UPDATE_ITEM,
                s -> {
                    s.setString(1, item.state().name());
                    JdbcValues.setNullableString(
                            s, 2, item.answer() == null ? null : codec.encodeSuspensionAnswer(item.answer()));
                    JdbcValues.setNullableString(s, 3, item.actor());
                    JdbcValues.setNullableString(s, 4, item.operationKey());
                    JdbcValues.setNullableInstantMs(s, 5, item.decidedAt());
                    s.setLong(6, now.toEpochMilli());
                    JdbcValues.bindBatchKey(s, 7, runKey, batchId);
                    s.setString(12, item.itemId());
                },
                "Suspension item disappeared during update: " + item.itemId());
    }

    /** Finds the run's currently open ({@code OPEN} or {@code READY}) suspension batch. */
    public Optional<SuspensionBatch> findOpen(Connection connection, RunKey runKey, boolean forUpdate)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        return findSingleBatch(
                connection,
                forUpdate ? SELECT_OPEN_BATCH_FOR_UPDATE : SELECT_OPEN_BATCH,
                s -> JdbcValues.bindRunKey(s, 1, runKey),
                forUpdate);
    }

    /** Finds all non-terminal ({@code OPEN} or {@code READY}) batches belonging to one run. */
    public List<SuspensionBatch> findOpenOrReadyForRun(
            Connection connection, RunKey runKey, boolean forUpdate) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        List<BatchHeader> headers = JdbcValues.queryList(
                connection,
                forUpdate ? SELECT_ALL_OPEN_BATCHES_FOR_UPDATE : SELECT_ALL_OPEN_BATCHES,
                s -> JdbcValues.bindRunKey(s, 1, runKey),
                JdbcSuspensionDao::readHeader);
        List<SuspensionBatch> batches = new ArrayList<>(headers.size());
        for (BatchHeader header : headers) {
            batches.add(hydrate(connection, header, forUpdate));
        }
        return List.copyOf(batches);
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    public Optional<SuspensionBatch> findBatch(
            Connection connection, RunKey runKey, String batchId, boolean forUpdate)
            throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return findSingleBatch(
                connection,
                forUpdate ? SELECT_BATCH_BY_ID_FOR_UPDATE : SELECT_BATCH_BY_ID,
                s -> JdbcValues.bindBatchKey(s, 1, runKey, batchId),
                forUpdate);
    }

    /** Returns {@code true} when {@code runKey} has a claimable {@code READY}/{@code CANCELLED} batch and no {@code OPEN} batch. */
    public boolean hasClaimableSuspension(Connection connection, RunKey runKey) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcValues.exists(
                connection, EXISTS_CLAIMABLE_FOR_RUN, s -> JdbcValues.bindRunKey(s, 1, runKey));
    }

    /** Returns {@code true} when the session has any non-terminal ({@code OPEN}/{@code READY}) batch. */
    public boolean hasNonTerminalSuspension(Connection connection, SessionKey sessionKey)
            throws SQLException {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return JdbcValues.exists(
                connection, EXISTS_NON_TERMINAL_FOR_SESSION, s -> JdbcValues.bindSessionKey(s, 1, sessionKey));
    }

    /** Scans overdue pending items inside {@code OPEN} batches with composite keyset pagination. */
    public List<DueSuspension> findDue(
            Connection connection, Instant now, int limit, DueSuspensionCursor after)
            throws SQLException {
        Objects.requireNonNull(now, "now");
        long nowMs = now.toEpochMilli();
        return scanPendingItems(
                connection,
                after == null ? SELECT_DUE : SELECT_DUE_AFTER,
                limit,
                after,
                s -> s.setLong(1, nowMs));
    }

    /** Scans pending items of {@code kind} inside {@code OPEN} batches via the kind/state composite index. */
    public List<DueSuspension> findOpenByKind(
            Connection connection, SuspensionKind kind, int limit, DueSuspensionCursor after)
            throws SQLException {
        Objects.requireNonNull(kind, "kind");
        return scanPendingItems(
                connection,
                after == null ? SELECT_OPEN_BY_KIND : SELECT_OPEN_BY_KIND_AFTER,
                limit,
                after,
                s -> s.setString(1, kind.name()));
    }

    /** Validates and applies one suspension submission or clock-driven expiry via {@link SuspensionTransitionRules}. */
    public SuspensionSubmitResult submit(
            Connection connection,
            RunKey runKey,
            String batchId,
            SuspensionSubmission submission,
            Instant now,
            boolean forUpdate) throws SQLException {
        SuspensionBatch batch = findBatch(connection, runKey, batchId, forUpdate).orElse(null);
        SuspensionSubmitResult result =
                SuspensionTransitionRules.applySubmit(runKey, batchId, batch, submission, now);
        if (!result.idempotentReplay()) {
            Instant decidedAt = result.item().decidedAt();
            updateItem(connection, runKey, batchId, result.item(), decidedAt);
            updateBatch(connection, result.batch(), decidedAt);
        }
        return result;
    }

    /** Cancels one non-terminal suspension batch and all of its {@code PENDING} items in place. */
    public SuspensionBatch cancelBatch(
            Connection connection, SuspensionBatch batch, String actor, Instant now)
            throws SQLException {
        String effectiveActor = actor != null && !actor.isBlank() ? actor : null;
        List<SuspensionItem> cancelledItems = new ArrayList<>(batch.items().size());
        for (SuspensionItem item : batch.items()) {
            if (item.state() == ItemState.PENDING) {
                SuspensionItem cancelled = new SuspensionItem(
                        item.itemId(), item.ordinal(), item.intentId(), item.request(),
                        item.expiresAt(), ItemState.CANCELLED, item.answer(),
                        effectiveActor != null ? effectiveActor : item.actor(),
                        item.operationKey(), now);
                updateItem(connection, batch.run(), batch.batchId(), cancelled, now);
                cancelledItems.add(cancelled);
            } else {
                cancelledItems.add(item);
            }
        }
        SuspensionBatch cancelledBatch = new SuspensionBatch(
                batch.batchId(), batch.run(), Math.addExact(batch.revision(), 1L),
                SuspensionState.CANCELLED, cancelledItems, batch.createdAt(), batch.readyAt());
        updateBatch(connection, cancelledBatch, now);
        return cancelledBatch;
    }

    /** Cancels every non-terminal ({@code OPEN} or {@code READY}) batch owned by {@code runKey}. */
    public void cancelAllOpen(
            Connection connection, RunKey runKey, String actor, Instant now, boolean forUpdate)
            throws SQLException {
        for (SuspensionBatch batch : findOpenOrReadyForRun(connection, runKey, forUpdate)) {
            cancelBatch(connection, batch, actor, now);
        }
    }

    /** Loads and transitions a {@code READY} suspension batch to {@code CONSUMED} without writing yet. */
    public SuspensionBatch prepareConsumeReadyBatch(
            Connection connection, RunKey runKey, String batchId, boolean forUpdate)
            throws SQLException {
        SuspensionBatch suspension = findBatch(connection, runKey, batchId, forUpdate)
                .orElseThrow(() -> JaException.suspensionConflict(
                        "Suspension batch '" + batchId + "' must be READY before consumption"));
        if (suspension.state() != SuspensionState.READY) {
            throw JaException.suspensionConflict(
                    "Suspension batch '" + batchId + "' must be READY before consumption");
        }
        suspension.state().transitionTo(SuspensionState.CONSUMED);
        return new SuspensionBatch(
                suspension.batchId(), suspension.run(), Math.addExact(suspension.revision(), 1L),
                SuspensionState.CONSUMED, suspension.items(), suspension.createdAt(), suspension.readyAt());
    }

    private Optional<SuspensionBatch> findSingleBatch(
            Connection connection, String sql, JdbcValues.StatementBinder binder, boolean forUpdate)
            throws SQLException {
        Optional<BatchHeader> header = JdbcValues.queryOne(
                connection, sql, binder, JdbcSuspensionDao::readHeader);
        if (header.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(hydrate(connection, header.get(), forUpdate));
    }

    private List<DueSuspension> scanPendingItems(
            Connection connection,
            String sql,
            int limit,
            DueSuspensionCursor after,
            JdbcValues.StatementBinder firstParamBinder) throws SQLException {
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        return JdbcValues.queryList(
                connection,
                sql,
                s -> {
                    firstParamBinder.bind(s);
                    int limitParam = after == null
                            ? 2
                            : JdbcValues.bindCompositeAfter(
                                    s, 2,
                                    after.itemId(), after.tenantId(), after.userId(),
                                    after.sessionId(), after.runId(), after.batchId());
                    s.setInt(limitParam, limit);
                },
                rows -> new DueSuspension(
                        JdbcValues.readRunKey(rows), rows.getString("batch_id"), readItem(rows)));
    }

    private SuspensionBatch hydrate(Connection connection, BatchHeader header, boolean forUpdate)
            throws SQLException {
        List<SuspensionItem> items = JdbcValues.queryList(
                connection,
                forUpdate ? SELECT_ITEMS_BY_BATCH_FOR_UPDATE : SELECT_ITEMS_BY_BATCH,
                s -> JdbcValues.bindBatchKey(s, 1, header.runKey(), header.batchId()),
                this::readItem);
        return new SuspensionBatch(
                header.batchId(), header.runKey(), header.revision(), header.state(),
                items, header.createdAt(), header.readyAt());
    }

    private static BatchHeader readHeader(ResultSet row) throws SQLException {
        return new BatchHeader(
                JdbcValues.readRunKey(row),
                row.getString("batch_id"),
                row.getLong("revision"),
                SuspensionState.valueOf(row.getString("suspension_state")),
                JdbcValues.getInstantMs(row, "created_at_ms"),
                JdbcValues.getNullableInstantMs(row, "ready_at_ms"));
    }

    private SuspensionItem readItem(ResultSet row) throws SQLException {
        String answerJson = JdbcValues.readLargeText(row, "answer_json");
        SuspensionAnswer answer = answerJson == null ? null : codec.decodeSuspensionAnswer(answerJson);
        return new SuspensionItem(
                row.getString("item_id"),
                row.getInt("ordinal"),
                row.getString("intent_id"),
                codec.decodeSuspensionRequest(JdbcValues.readLargeText(row, "request_json")),
                JdbcValues.getNullableInstantMs(row, "expires_at_ms"),
                ItemState.valueOf(row.getString("item_state")),
                answer,
                row.getString("actor"),
                row.getString("operation_key"),
                JdbcValues.getNullableInstantMs(row, "decided_at_ms"));
    }

    private record BatchHeader(
            RunKey runKey,
            String batchId,
            long revision,
            SuspensionState state,
            Instant createdAt,
            Instant readyAt) {
    }
}
