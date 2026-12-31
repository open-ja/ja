/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc.execution;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.store.jdbc.JdbcCodec;
import io.github.kongweiguang.ja.store.jdbc.JdbcValues;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC DAO for the single-row-per-run {@code ja_checkpoint} table.
 *
 * <p>Uses portable update-then-insert under the caller's {@code ja_session -> ja_run} row lock so
 * H2, PostgreSQL, and MySQL share identical SQL with zero dialect-specific upsert branches.
 * Accepts a caller-owned {@link Connection} and never commits or rolls back.
 *
 * @author kongweiguang
 */
public final class JdbcCheckpointDao {
    private static final String SELECT_CHECKPOINT =
            "SELECT payload_json FROM ja_checkpoint "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";

    private static final String UPDATE_CHECKPOINT =
            "UPDATE ja_checkpoint SET revision = ?, payload_json = ?, updated_at_ms = ? "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";

    private static final String INSERT_CHECKPOINT =
            "INSERT INTO ja_checkpoint ("
                    + "tenant_id, user_id, session_id, run_id, revision, payload_json, updated_at_ms"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?)";

    private static final String DELETE_CHECKPOINT =
            "DELETE FROM ja_checkpoint "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";

    private final JdbcCodec codec;

    /** Creates a checkpoint DAO backed by the shared JSON codec adapter. */
    public JdbcCheckpointDao(JdbcCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Replaces or inserts the single latest durable checkpoint for {@code checkpoint.key()}. */
    public void upsert(Connection connection, RunCheckpoint checkpoint, Instant now)
            throws SQLException {
        Objects.requireNonNull(checkpoint, "checkpoint");
        Objects.requireNonNull(now, "now");
        String payloadJson = codec.encodeCheckpoint(checkpoint);
        long nowMs = now.toEpochMilli();
        int updated = JdbcValues.update(connection, UPDATE_CHECKPOINT, s -> {
            s.setLong(1, checkpoint.revision());
            s.setString(2, payloadJson);
            s.setLong(3, nowMs);
            JdbcValues.bindRunKey(s, 4, checkpoint.key());
        });
        if (updated > 0) {
            return;
        }
        JdbcValues.update(connection, INSERT_CHECKPOINT, s -> {
            JdbcValues.bindRunKey(s, 1, checkpoint.key());
            s.setLong(5, checkpoint.revision());
            s.setString(6, payloadJson);
            s.setLong(7, nowMs);
        });
    }

    /** Reads the latest durable checkpoint for {@code runKey}, if present. */
    public Optional<RunCheckpoint> find(Connection connection, RunKey runKey) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcValues.queryOne(
                connection,
                SELECT_CHECKPOINT,
                s -> JdbcValues.bindRunKey(s, 1, runKey),
                rows -> codec.decodeCheckpoint(JdbcValues.readLargeText(rows, "payload_json")));
    }

    /** Deletes the checkpoint row when a run terminates. */
    public void delete(Connection connection, RunKey runKey) throws SQLException {
        Objects.requireNonNull(runKey, "runKey");
        JdbcValues.update(connection, DELETE_CHECKPOINT, s -> JdbcValues.bindRunKey(s, 1, runKey));
    }

    /** Advances the stored checkpoint revision while preserving its existing accounting snapshot. */
    public RunCheckpoint advanceRevision(
            Connection connection, RunKey runKey, long nextRevision, Instant now)
            throws SQLException {
        return advanceRevision(connection, runKey, nextRevision, now, null);
    }

    /** Advances checkpoint revision and atomically aligns its tool-call accounting snapshot. */
    public RunCheckpoint advanceRevision(
            Connection connection, RunKey runKey, long nextRevision, Instant now, RunAccounting accounting)
            throws SQLException {
        Optional<RunCheckpoint> current = find(connection, runKey);
        if (current.isEmpty()) {
            return null;
        }
        RunCheckpoint existing = current.get();
        RunCheckpoint advanced = copy(
                existing, nextRevision, accounting == null ? existing.accounting() : accounting);
        upsert(connection, advanced, now);
        return advanced;
    }

    /** Returns the supplied checkpoint with accounting aligned to its enclosing run commit. */
    public static RunCheckpoint withAccounting(RunCheckpoint checkpoint, RunAccounting accounting) {
        return copy(checkpoint, checkpoint.revision(), accounting);
    }

    private static RunCheckpoint copy(RunCheckpoint base, long revision, RunAccounting accounting) {
        return new RunCheckpoint(
                base.key(), revision, base.phase(), base.turnIndex(),
                base.expectedTipEntryId(), base.assistantEntryId(), base.batchId(),
                base.profile(), base.turn(), accounting, base.output(),
                base.queues(), base.discoveredTools());
    }
}
