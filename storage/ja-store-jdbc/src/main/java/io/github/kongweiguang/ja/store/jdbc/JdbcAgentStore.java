/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.OperationKeys;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RetentionBatchResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcCheckpointDao;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcRunCommandDao;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcRunCommitExecutor;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcRunDao;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcToolIntentDao;
import io.github.kongweiguang.ja.store.jdbc.journal.JdbcJournalDao;
import io.github.kongweiguang.ja.store.jdbc.maintenance.JdbcMaintenanceDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcAttachmentDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcEntryDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcSessionDao;
import io.github.kongweiguang.ja.store.jdbc.suspension.JdbcSuspensionDao;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * Clean-slate Ja 1.0 relational {@link AgentStore} coordinating all five persistence ports over
 * the 12-table JDBC schema inside single-transaction boundaries.
 *
 * <p>Enforces the strict lock order {@code Session -> Run -> Checkpoint -> Intent/Suspension ->
 * Journal} across every mutation, and locks parent/child sessions in canonical key order during
 * {@link #admitChildRun(ChildRunAdmission)} so concurrent workers never deadlock. Subpackage DAOs
 * and {@link JdbcRunCommitExecutor} never commit or roll back; this coordinator owns every
 * connection and transaction lifecycle.
 *
 * @author kongweiguang
 */
public final class JdbcAgentStore implements AgentStore {
    private static final System.Logger LOGGER =
            System.getLogger(JdbcAgentStore.class.getName());
    private static final Comparator<SessionKey> SESSION_KEY_ORDER = Comparator
            .comparing(SessionKey::tenantId)
            .thenComparing(SessionKey::userId)
            .thenComparing(SessionKey::sessionId);
    private static final String SELECT_SESSION_EXISTS =
            "SELECT session_id FROM ja_session "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String SELECT_SESSION_EXISTS_FOR_UPDATE =
            SELECT_SESSION_EXISTS + " FOR UPDATE";
    private static final String SELECT_RUN_RENEW_SNAPSHOT =
            "SELECT run_state, owner_id, generation, lease_until_ms, cancellation_json "
                    + "FROM ja_run "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";
    private static final String SELECT_RUN_RENEW_SNAPSHOT_FOR_UPDATE =
            SELECT_RUN_RENEW_SNAPSHOT + " FOR UPDATE";

    private final DataSource dataSource;
    private final JdbcCodec codec;
    private final Clock clock;
    private final AttachmentBlobStore blobStore;
    private final JdbcSessionDao sessionDao;
    private final JdbcEntryDao entryDao;
    private final JdbcAttachmentDao attachmentDao;
    private final JdbcRunDao runDao;
    private final JdbcCheckpointDao checkpointDao;
    private final JdbcToolIntentDao intentDao;
    private final JdbcSuspensionDao suspensionDao;
    private final JdbcJournalDao journalDao;
    private final JdbcRunCommandDao commandDao;
    private final JdbcMaintenanceDao maintenanceDao;
    private final JdbcRunCommitExecutor commitExecutor;
    private volatile JdbcDialect cachedDialect;

    /**
     * Creates a JDBC store using the default Jackson JSON codec, UTC system clock, and an
     * ephemeral {@link InMemoryAttachmentBlobStore}.
     *
     * <p>Intended for unit tests and ephemeral runs; production deployments should supply a
     * durable {@link AttachmentBlobStore} such as {@code LocalFileAttachmentBlobStore} or
     * {@code S3AttachmentBlobStore}.
     */
    public JdbcAgentStore(DataSource dataSource) {
        this(dataSource, new JacksonJsonCodec(), Clock.systemUTC(), new InMemoryAttachmentBlobStore());
    }

    /**
     * Creates a JDBC store using the default Jackson JSON codec, UTC system clock, and the
     * supplied {@link AttachmentBlobStore}.
     */
    public JdbcAgentStore(DataSource dataSource, AttachmentBlobStore blobStore) {
        this(dataSource, new JacksonJsonCodec(), Clock.systemUTC(), blobStore);
    }

    /**
     * Creates a JDBC store using a caller-configured JSON codec, UTC system clock, and an
     * ephemeral {@link InMemoryAttachmentBlobStore}.
     */
    public JdbcAgentStore(DataSource dataSource, JsonCodec jsonCodec) {
        this(dataSource, jsonCodec, Clock.systemUTC(), new InMemoryAttachmentBlobStore());
    }

    /**
     * Creates a JDBC store using caller-supplied data source, JSON codec, clock, and an
     * ephemeral {@link InMemoryAttachmentBlobStore}.
     */
    public JdbcAgentStore(DataSource dataSource, JsonCodec jsonCodec, Clock clock) {
        this(dataSource, jsonCodec, clock, new InMemoryAttachmentBlobStore());
    }

    /**
     * Creates a JDBC store using caller-supplied data source, JSON codec, clock, and required
     * {@link AttachmentBlobStore}.
     */
    public JdbcAgentStore(
            DataSource dataSource,
            JsonCodec jsonCodec,
            Clock clock,
            AttachmentBlobStore blobStore) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.codec = new JdbcCodec(Objects.requireNonNull(jsonCodec, "jsonCodec"));
        this.clock = Objects.requireNonNull(clock, "clock");
        this.blobStore = Objects.requireNonNull(blobStore, "blobStore");
        this.sessionDao = new JdbcSessionDao(this.codec);
        this.entryDao = new JdbcEntryDao(this.codec);
        this.attachmentDao = new JdbcAttachmentDao(this.blobStore);
        this.runDao = new JdbcRunDao(this.codec);
        this.checkpointDao = new JdbcCheckpointDao(this.codec);
        this.intentDao = new JdbcToolIntentDao(this.codec);
        this.suspensionDao = new JdbcSuspensionDao(this.codec);
        this.journalDao = new JdbcJournalDao(this.codec);
        this.commandDao = new JdbcRunCommandDao(this.codec);
        this.maintenanceDao = new JdbcMaintenanceDao(sessionDao);
        this.commitExecutor = new JdbcRunCommitExecutor(
                sessionDao,
                entryDao,
                attachmentDao,
                runDao,
                checkpointDao,
                intentDao,
                suspensionDao,
                journalDao);
    }

    /** Creates an empty session header or rejects duplicate tenant-scoped identities. */
    @Override
    public SessionSnapshot create(SessionKey key, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        return JdbcTransactions.execute(
                dataSource,
                "create session",
                connection -> sessionDao.create(
                        connection, key, title, metadata, JdbcTransactions.nowMillis(clock)));
    }

    /** Finds a session header by its full tenant-scoped identity. */
    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return JdbcTransactions.read(
                dataSource, "find session", connection -> sessionDao.find(connection, key));
    }

    /** Reads the session header and active path back to the effective compaction boundary in one snapshot. */
    @Override
    public SessionReadView readActive(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return JdbcTransactions.readSnapshot(dataSource, "read active session", connection -> {
            SessionSnapshot session = sessionDao.requireSession(connection, key, false);
            return entryDao.readActive(connection, session);
        });
    }

    /** Loads the complete session tree including dead branches in one consistent read-only snapshot. */
    @Override
    public SessionTree readTree(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return JdbcTransactions.readSnapshot(dataSource, "read session tree", connection -> {
            SessionSnapshot session = sessionDao.requireSession(connection, key, false);
            List<SessionEntry> entries = entryDao.readTree(connection, key);
            return new SessionTree(session, entries);
        });
    }

    /** Moves only the active tip pointer without copying history, guarding against active runs/suspensions. */
    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(targetEntryId, "targetEntryId");
        return JdbcTransactions.execute(dataSource, "branch session", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            SessionSnapshot session = sessionDao.requireSession(connection, key, forUpdate);
            ensureNotBusyForHeaderMutation(connection, session);
            RunTransitionRules.verifyVersion(session, expectedVersion);
            if (!entryDao.exists(connection, key, targetEntryId)) {
                throw JaException.invalidArgument("Unknown target entry: " + targetEntryId);
            }
            return sessionDao.updateTip(
                    connection, session, targetEntryId, JdbcTransactions.nowMillis(clock));
        });
    }

    /** Updates session title and metadata using optimistic-lock compare-and-set. */
    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        return JdbcTransactions.execute(dataSource, "update session metadata", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            SessionSnapshot session = sessionDao.requireSession(connection, key, forUpdate);
            ensureNotBusyForHeaderMutation(connection, session);
            RunTransitionRules.verifyVersion(session, expectedVersion);
            return sessionDao.updateMetadata(
                    connection, session, title, metadata, JdbcTransactions.nowMillis(clock));
        });
    }

    /** Finds one stored binary attachment payload scoped by session and attachment identity. */
    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        return JdbcTransactions.read(
                dataSource,
                "find attachment",
                connection -> attachmentDao.find(connection, key, attachmentId));
    }

    /** Deletes an idle session and cascades all dependent records; rejects busy or unknown-outcome sessions. */
    @Override
    public void delete(SessionKey key) {
        Objects.requireNonNull(key, "key");
        boolean deleted = Boolean.TRUE.equals(JdbcTransactions.execute(dataSource, "delete session", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            Optional<SessionSnapshot> existing = sessionDao.lock(connection, key, forUpdate);
            if (existing.isEmpty()) {
                return false;
            }
            ensureIdleForMaintenance(connection, existing.get());
            sessionDao.delete(connection, key);
            return true;
        }));
        if (deleted) {
            deleteSessionBlobsBestEffort(key);
        }
    }

    /** Atomically creates a child session populated with a frozen context seed and attachments. */
    @Override
    public SessionSnapshot createSeededSession(
            SessionKey childKey,
            String title,
            Map<String, String> metadata,
            InitialContextSeed seed,
            List<StoredAttachment> attachments) {
        Objects.requireNonNull(childKey, "childKey");
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(seed, "seed");
        Objects.requireNonNull(attachments, "attachments");
        seed.validateTargetSession(childKey);
        Instant now = JdbcTransactions.nowMillis(clock);
        JdbcEntryDao.SeededData seeded = JdbcEntryDao.buildSeededData(childKey, seed, attachments);
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "create seeded session", connection -> {
                    SessionSnapshot initial = sessionDao.create(connection, childKey, title, metadata, now);
                    entryDao.insertEntries(connection, childKey, seeded.entries());
                    attachmentDao.validateAndInsert(
                            connection, childKey, seeded.entries(), seeded.attachments(), now);
                    SessionSnapshot updated = JdbcSessionDao.applyEntriesAndSlot(
                            initial, seeded.entries(), null, now);
                    if (!updated.equals(initial)) {
                        sessionDao.updateHeader(connection, updated);
                    }
                    return updated;
                }));
    }

    /** Atomically starts a new run or replays an already-bound idempotent operation. */
    @Override
    public CommitResult start(StartRunCommand command) {
        Objects.requireNonNull(command, "command");
        OperationKeys.requireValidOperationKey(command.operationKey());
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "start run", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            SessionKey sessionKey = command.sessionKey();
            SessionSnapshot session = sessionDao.requireSession(connection, sessionKey, forUpdate);

            // Operation-key replay intentionally precedes slot, version, and tip checks.
            Optional<JdbcRunDao.OperationBinding> existingOp =
                    runDao.findOperation(connection, sessionKey, command.operationKey());
            if (existingOp.isPresent()) {
                return commitExecutor.replayOperation(
                        connection,
                        session,
                        command.operationKey(),
                        command.requestFingerprint(),
                        existingOp.get());
            }

            if (session.activeRunId() != null) {
                throw new SessionBusyException(session.sessionId());
            }
            RunTransitionRules.verifyVersion(session, command.expectedSessionVersion());
            RunTransitionRules.verifyTip(session, command.expectedTipEntryId());
            StoredRun incoming = command.run();
            if (runDao.findRun(connection, incoming.key()).isPresent()) {
                throw new SessionConflictException(
                        session.sessionId(), "Run already exists: " + incoming.runId());
            }
            if (session.archivedAt() != null) {
                throw JaException.executionRejected(
                        "Cannot start a run in archived session: " + session.sessionId());
            }

            List<SessionEntry> entries = entryDao.validateEntries(
                    connection,
                    session,
                    command.expectedSessionVersion(),
                    command.expectedTipEntryId(),
                    command.initialBatch().entries());
            Instant now = JdbcTransactions.nowMillis(clock);
            String firstEntryId = incoming.firstEntryId() != null
                    ? incoming.firstEntryId()
                    : (entries.isEmpty() ? null : entries.getFirst().id());
            StoredRun storedRun = JdbcRunDao.withStartBinding(
                    incoming, command.fence(), firstEntryId, now);

            entryDao.insertEntries(connection, sessionKey, entries);
            attachmentDao.validateAndInsert(
                    connection, sessionKey, entries, command.initialBatch().attachments(), now);
            SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                    session, entries, storedRun.runId(), now);
            sessionDao.updateHeader(connection, updatedSession);
            runDao.insertRun(connection, storedRun);
            runDao.insertOperation(
                    connection,
                    sessionKey,
                    command.operationKey(),
                    command.requestFingerprint(),
                    storedRun.runId(),
                    now);
            checkpointDao.upsert(connection, command.checkpoint(), now);
            JdbcJournalDao.AppendResult journal = journalDao.append(
                    connection, storedRun.key(), command.events(), now);
            return new CommitResult(
                    updatedSession,
                    storedRun,
                    command.checkpoint(),
                    journal.highWatermark(),
                    journal.appendedEvents(),
                    false);
        }));
    }

    /** Attempts to claim execution ownership of a recoverable run with a strictly higher generation. */
    @Override
    public Optional<ExecutionFence> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        if (ownerId == null || ownerId.isBlank()) {
            throw JaException.invalidArgument("ownerId cannot be blank");
        }
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(leaseUntil, "leaseUntil");
        return JdbcTransactions.execute(dataSource, "claim run", connection -> {
            JdbcDialect dialect = dialect(connection);
            boolean forUpdate = JdbcTransactions.supportsForUpdate(dialect);
            boolean skipLocked = forUpdate && dialect.supportsSkipLocked();
            // Skip rows already locked by a competing replica on dialects supporting SKIP LOCKED
            // so recovery claims fail fast without blocking worker connection pool threads.
            if (sessionDao.lock(connection, runKey.sessionKey(), forUpdate, skipLocked).isEmpty()) {
                return Optional.empty();
            }
            Optional<JdbcRunDao.RunRecord> maybeRecord =
                    runDao.lockRunSkipLocked(connection, runKey, forUpdate, skipLocked);
            if (maybeRecord.isEmpty()) {
                return Optional.empty();
            }
            JdbcRunDao.RunRecord record = maybeRecord.get();
            StoredRun run = record.run();
            if (!commitExecutor.isClaimable(connection, run, now)) {
                return Optional.empty();
            }
            long nextGeneration = Math.addExact(record.rawGeneration(), 1L);
            ExecutionFence newFence = new ExecutionFence(ownerId, nextGeneration, leaseUntil);
            RunState nextState = switch (run.state()) {
                case ACCEPTED, SUSPENDED, PAUSED, RUNNING -> RunState.RUNNING;
                case CANCEL_REQUESTED -> RunState.CANCEL_REQUESTED;
                default -> throw JaException.internalError(
                        "Unexpected claimable run state: " + run.state(), null);
            };
            StoredRun updated = JdbcRunDao.copyRun(
                    run,
                    nextState,
                    run.phase(),
                    run.revision(),
                    newFence,
                    run.firstEntryId(),
                    run.finalEntryId(),
                    run.accounting(),
                    run.errorCode(),
                    run.errorMessage(),
                    run.terminalResultJson(),
                    now.truncatedTo(ChronoUnit.MILLIS),
                    run.completedAt());
            runDao.updateRun(connection, updated, nextGeneration);
            return Optional.of(newFence);
        });
    }

    /**
     * Renews an active execution lease only when {@code fence} matches owner and generation,
     * still extending the lease when cancellation has been requested so the owner finishes cleanup
     * safely without losing exclusive ownership.
     *
     * <p>Reads only the minimal lifecycle, fence, and cancellation columns instead of hydrating a
     * full {@link StoredRun}, avoiding {@code profile_json}, {@code accounting_json}, and
     * {@code terminal_result_json} CLOB reads and JSON decoding on every heartbeat.
     */
    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(newLeaseUntil, "newLeaseUntil");
        return JdbcTransactions.execute(dataSource, "renew run lease", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            if (!lockSessionExists(connection, runKey.sessionKey(), forUpdate)) {
                return RenewResult.fenceLost();
            }
            Instant now;
            RenewResult evaluation;
            String sql = forUpdate
                    ? SELECT_RUN_RENEW_SNAPSHOT_FOR_UPDATE
                    : SELECT_RUN_RENEW_SNAPSHOT;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                JdbcValues.bindRunKey(statement, 1, runKey);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        return RenewResult.fenceLost();
                    }
                    RunState state = RunState.valueOf(rows.getString("run_state"));
                    String ownerId = rows.getString("owner_id");
                    long rawGeneration = rows.getLong("generation");
                    Instant leaseUntil = JdbcValues.getNullableInstantMs(rows, "lease_until_ms");
                    ExecutionFence persisted = ownerId != null && leaseUntil != null
                            ? new ExecutionFence(ownerId, rawGeneration, leaseUntil)
                            : null;
                    now = JdbcTransactions.nowMillis(clock);
                    // Mirrors RunTransitionRules.evaluateRenew without constructing a full StoredRun.
                    if (state.isTerminal()
                            || persisted == null
                            || !persisted.matches(fence.ownerId(), fence.generation())
                            || persisted.isExpiredAt(now)) {
                        return RenewResult.fenceLost();
                    }
                    ExecutionFence renewed = new ExecutionFence(
                            persisted.ownerId(),
                            persisted.generation(),
                            newLeaseUntil.truncatedTo(ChronoUnit.MILLIS));
                    String cancellationJson = JdbcValues.readLargeText(rows, "cancellation_json");
                    CancellationIntent cancellation = cancellationJson == null
                            ? null
                            : codec.decodeCancellationIntent(cancellationJson);
                    boolean cancelRequested =
                            cancellation != null || state == RunState.CANCEL_REQUESTED;
                    if (cancelRequested && cancellation == null) {
                        throw JaException.protocolError(
                                "Run '" + runKey.runId()
                                        + "' is in CANCEL_REQUESTED state without a durable CancellationIntent");
                    }
                    evaluation = cancelRequested
                            ? RenewResult.cancelRequested(renewed, cancellation)
                            : RenewResult.renewed(renewed);
                }
            }
            boolean extended = runDao.renew(
                    connection, runKey, fence, evaluation.fence().leaseUntil(), now);
            return extended ? evaluation : RenewResult.fenceLost();
        });
    }

    /**
     * Checks session presence and acquires the leading {@code ja_session} row lock without
     * fetching or JSON-decoding {@code metadata_json}.
     */
    private boolean lockSessionExists(
            Connection connection, SessionKey sessionKey, boolean forUpdate) throws SQLException {
        String sql = forUpdate ? SELECT_SESSION_EXISTS_FOR_UPDATE : SELECT_SESSION_EXISTS;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            JdbcValues.bindSessionKey(statement, 1, sessionKey);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /**
     * Durably records a monotonic {@link CancellationIntent} without mutating {@code owner_id},
     * {@code generation}, or {@code run_revision} while another owner holds a live lease.
     */
    @Override
    public CancelResult requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        return JdbcTransactions.execute(dataSource, "request run cancel", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            RunKey runKey = request.runKey();
            SessionSnapshot session = sessionDao.requireSession(connection, runKey.sessionKey(), forUpdate);
            JdbcRunDao.RunRecord record = runDao.lockRun(connection, runKey, forUpdate)
                    .orElseThrow(() -> new SessionConflictException(
                            session.sessionId(), "Unknown run: " + runKey.runId()));
            StoredRun run = record.run();
            Instant now = JdbcTransactions.nowMillis(clock);
            RunTransitionRules.CancelPlan plan = RunTransitionRules.planCancel(run, request, now);
            if (run.state().isTerminal()) {
                return plan.toResult(runKey);
            }
            CancellationIntent effective = plan.effectiveIntent();
            if (plan.closeOpenSuspension()) {
                suspensionDao.cancelAllOpen(connection, runKey, effective.actor(), now, forUpdate);
            }
            if (plan.targetState() == RunState.CANCELLED) {
                runDao.convergeCancelled(connection, runKey, effective, now);
                checkpointDao.delete(connection, runKey);
                sessionDao.releaseActiveRunIfMatches(connection, session, run.runId(), now);
                journalDao.appendCancelEvent(
                        connection,
                        runKey,
                        effective,
                        RunTransitionRules.EVENT_RUN_CANCELLED,
                        plan.targetState(),
                        now);
            } else if (plan.newlyRequested()) {
                runDao.updateCancellationIntent(connection, runKey, effective, now);
                journalDao.appendCancelEvent(
                        connection,
                        runKey,
                        effective,
                        RunTransitionRules.EVENT_RUN_CANCEL_REQUESTED,
                        plan.targetState(),
                        now);
            }
            return plan.toResult(runKey);
        });
    }

    /** Batch-loads lightweight {@link RunStatus} projections without large JSON columns. */
    @Override
    public Map<RunKey, RunStatus> findRunStatuses(Collection<RunKey> keys) {
        Objects.requireNonNull(keys, "keys");
        if (keys.isEmpty()) {
            return Map.of();
        }
        return JdbcTransactions.read(
                dataSource,
                "find run statuses",
                connection -> runDao.findRunStatuses(connection, keys));
    }

    /**
     * Summarizes effective run state counts via a single SQL aggregation over {@code ja_run} and
     * aggregates persisted {@code estimatedCost} values by normalized currency within one
     * read-only snapshot transaction so counts and costs reflect the same database view.
     */
    @Override
    public RunStateSummary summarizeRunStates() {
        return JdbcTransactions.readSnapshot(
                dataSource,
                "summarize run states",
                runDao::summarizeRunStates);
    }

    /** Executes one atomic {@link RunCommit} transaction across all affected store tables. */
    @Override
    public CommitResult commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "commit run transition", connection -> {
                    boolean forUpdate = supportsForUpdate(connection);
                    RunKey runKey = commit.runKey();
                    SessionSnapshot session = sessionDao.requireSession(connection, runKey.sessionKey(), forUpdate);
                    JdbcRunDao.RunRecord record = runDao.lockRun(connection, runKey, forUpdate)
                            .orElseThrow(() -> new SessionConflictException(
                                    session.sessionId(), "Unknown run: " + runKey.runId()));
                    return commitExecutor.execute(
                            connection, session, record, commit, JdbcTransactions.nowMillis(clock), forUpdate);
                }));
    }

    /** Finds one durable run record by full tenant-scoped run identity. */
    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource, "find run", connection -> runDao.findRun(connection, runKey));
    }

    /** Looks up a persisted start- or resolution-operation binding scoped to {@code sessionKey}. */
    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(operationKey, "operationKey");
        String lookupKey = operationKey.startsWith(RunTransitionRules.RESOLUTION_OPERATION_PREFIX)
                ? JdbcRunCommitExecutor.hashedResolutionOperationKey(
                        operationKey.substring(RunTransitionRules.RESOLUTION_OPERATION_PREFIX.length()))
                : operationKey;
        return JdbcTransactions.read(
                dataSource,
                "find operation",
                connection -> runDao.findOperation(connection, sessionKey, lookupKey)
                        .map(op -> new StoredOperation(
                                operationKey, op.requestFingerprint(), op.runId())));
    }

    /** Lists durable runs belonging to one session in deterministic creation order. */
    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return JdbcTransactions.read(
                dataSource, "list runs", connection -> runDao.listRuns(connection, sessionKey));
    }

    /** Lists child runs spawned by {@code parentRun} in deterministic creation order. */
    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        Objects.requireNonNull(parentRun, "parentRun");
        return JdbcTransactions.read(
                dataSource, "find child runs", connection -> runDao.findChildren(connection, parentRun));
    }

    /** Finds the latest durable checkpoint for {@code runKey}, if present. */
    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource, "find checkpoint", connection -> checkpointDao.find(connection, runKey));
    }

    /** Lists frozen tool intents for one batch in original call order. */
    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcTransactions.read(
                dataSource,
                "find tool intents",
                connection -> intentDao.findBatch(connection, runKey, batchId));
    }

    /** Lists all tool intents persisted for {@code runKey}. */
    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource,
                "find all tool intents",
                connection -> intentDao.findAllForRun(connection, runKey));
    }

    /** Scans recoverable runs ordered deterministically by composite {@link RecoveryCursor}. */
    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.read(
                dataSource,
                "find recoverable runs",
                connection -> runDao.findRecoverable(connection, now, limit, after));
    }

    /**
     * Atomically locks the parent session boundary, checks durable active-child capacity, and
     * publishes the prepared child aggregate inside one transaction.
     */
    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "admit child run", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            SessionKey parentKey = admission.parentKey();
            SessionKey childKey = admission.childKey();
            SessionSnapshot existingChild = lockParentAndChild(
                    connection, parentKey, childKey, forUpdate);
            if (existingChild != null) {
                Optional<JdbcRunDao.OperationBinding> op =
                        runDao.findOperation(connection, childKey, admission.operationKey());
                if (op.isPresent()
                        && op.get().requestFingerprint().equals(admission.requestFingerprint())) {
                    return Optional.of(commitExecutor.replayOperation(
                            connection,
                            existingChild,
                            admission.operationKey(),
                            admission.requestFingerprint(),
                            op.get()));
                }
                throw new SessionConflictException(
                        childKey.sessionId(), 0L, existingChild.version());
            }

            StoredRun parentRun = runDao.lockRun(connection, admission.parentRun(), forUpdate)
                    .map(JdbcRunDao.RunRecord::run)
                    .orElse(null);
            RunTransitionRules.verifyParentForChildAdmission(
                    parentRun, JdbcTransactions.nowMillis(clock));
            int activeChildren = runDao.countActiveChildren(connection, admission.parentRun());
            if (activeChildren >= admission.maxConcurrentChildren()) {
                return Optional.empty();
            }

            SessionSnapshot target = admission.snapshot();
            SessionSnapshot initialHeader = new SessionSnapshot(
                    childKey,
                    0L,
                    null,
                    null,
                    target.title(),
                    target.metadata(),
                    target.createdAt(),
                    target.createdAt(),
                    null);
            List<SessionEntry> validatedEntries = entryDao.validateEntries(
                    connection,
                    initialHeader,
                    0L,
                    null,
                    admission.initialBatch().entries());
            SessionSnapshot updatedHeader = JdbcSessionDao.applyEntriesAndSlot(
                    initialHeader, validatedEntries, admission.initialRun().runId(), target.updatedAt());
            if (!updatedHeader.equals(target)) {
                throw JaException.protocolError(
                        "Prepared child snapshot does not match its entry chain");
            }
            try {
                sessionDao.insert(connection, target);
            } catch (SQLException error) {
                if (JdbcValues.isDuplicateKey(error)) {
                    throw new SessionConflictException(childKey.sessionId(), 0L, 0L);
                }
                throw error;
            }
            entryDao.insertEntries(connection, childKey, validatedEntries);
            attachmentDao.validateAndInsert(
                    connection,
                    childKey,
                    validatedEntries,
                    admission.initialBatch().attachments(),
                    target.updatedAt());
            StoredRun childRun = admission.initialRun();
            runDao.insertRun(connection, childRun);
            runDao.insertOperation(
                    connection,
                    childKey,
                    admission.operationKey(),
                    admission.requestFingerprint(),
                    childRun.runId(),
                    target.updatedAt());
            checkpointDao.upsert(connection, admission.initialCheckpoint(), target.updatedAt());
            JdbcJournalDao.AppendResult journal = journalDao.append(
                    connection, childRun.key(), admission.events(), target.updatedAt());
            return Optional.of(new CommitResult(
                    target,
                    childRun,
                    admission.initialCheckpoint(),
                    journal.highWatermark(),
                    journal.appendedEvents(),
                    false));
        }));
    }

    /** Finds the run's currently open ({@code OPEN} or {@code READY}) suspension batch, if any. */
    @Override
    public Optional<SuspensionBatch> findOpen(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource,
                "find open suspension",
                connection -> suspensionDao.findOpen(connection, runKey, false));
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcTransactions.read(
                dataSource,
                "find suspension batch",
                connection -> suspensionDao.findBatch(connection, runKey, batchId, false));
    }

    /** Atomically records one submission or clock-driven expiry against {@code batchId}. */
    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.execute(dataSource, "submit suspension answer", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            sessionDao.requireSession(connection, runKey.sessionKey(), forUpdate);
            runDao.lockRun(connection, runKey, forUpdate)
                    .orElseThrow(() -> JaException.suspensionConflict(
                            "Unknown suspension run: " + runKey.runId()));
            return suspensionDao.submit(connection, runKey, batchId, submission, now, forUpdate);
        });
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch for {@code runKey}. */
    @Override
    public Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(now, "now");
        Instant timestamp = now.truncatedTo(ChronoUnit.MILLIS);
        return JdbcTransactions.execute(dataSource, "cancel open suspension", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            if (sessionDao.lock(connection, runKey.sessionKey(), forUpdate).isEmpty()) {
                return Optional.empty();
            }
            if (runDao.lockRun(connection, runKey, forUpdate).isEmpty()) {
                return Optional.empty();
            }
            Optional<SuspensionBatch> open = suspensionDao.findOpen(connection, runKey, forUpdate);
            if (open.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(suspensionDao.cancelBatch(connection, open.get(), actor, timestamp));
        });
    }

    /** Scans expired pending suspension items ordered deterministically by composite {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.read(
                dataSource,
                "find due suspensions",
                connection -> suspensionDao.findDue(connection, now, limit, after));
    }

    /**
     * Scans pending items of {@code kind} inside {@code OPEN} batches via the
     * {@code idx_ja_suspension_item_kind_state} composite index without scanning {@code ja_session}.
     */
    @Override
    public List<DueSuspension> findOpenByKind(
            SuspensionKind kind, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(kind, "kind");
        return JdbcTransactions.read(
                dataSource,
                "find open suspensions by kind",
                connection -> suspensionDao.findOpenByKind(connection, kind, limit, after));
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        return JdbcTransactions.execute(dataSource, "enqueue run command", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            RunKey runKey = command.runKey();
            SessionSnapshot session = sessionDao.requireSession(connection, runKey.sessionKey(), forUpdate);
            StoredRun run = runDao.lockRun(connection, runKey, forUpdate)
                    .orElseThrow(() -> new SessionConflictException(
                            session.sessionId(), "Unknown run: " + runKey.runId()))
                    .run();
            Optional<RunCommand> existing =
                    commandDao.findByOperationKey(connection, runKey, command.operationKey());
            if (existing.isPresent()) {
                RunCommand prior = existing.get();
                if (prior.kind() == command.kind()
                        && Objects.equals(prior.payload(), command.payload())
                        && Objects.equals(prior.actor(), command.actor())
                        && Objects.equals(prior.reason(), command.reason())) {
                    return new RunCommandAck(prior, true, run.state());
                }
                throw new SessionConflictException(
                        session.sessionId(),
                        "Command operation key '" + command.operationKey()
                                + "' was already bound with a different command payload");
            }
            if ((command.kind() == RunCommandKind.STEER || command.kind() == RunCommandKind.FOLLOW_UP)
                    && (run.state().isTerminal()
                            || run.isCancelRequested()
                            || run.state() == RunState.SUSPENDED
                            || run.state() == RunState.OUTCOME_UNKNOWN)) {
                throw new SessionConflictException(
                        session.sessionId(),
                        "Cannot enqueue " + command.kind() + " command for run in state "
                                + run.effectiveState() + ": " + runKey.runId());
            }
            RunCommand stored = commandDao.insert(connection, command);
            return new RunCommandAck(stored, false, run.state());
        });
    }

    /** Lists unconsumed commands for {@code runKey} in deterministic creation order. */
    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource,
                "poll pending run commands",
                connection -> commandDao.pollPending(connection, runKey, kind, limit));
    }

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    @Override
    public void markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(commandIds, "commandIds");
        Objects.requireNonNull(now, "now");
        if (commandIds.isEmpty()) {
            return;
        }
        JdbcTransactions.execute(dataSource, "mark run commands consumed", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            SessionSnapshot session = sessionDao.requireSession(connection, runKey.sessionKey(), forUpdate);
            StoredRun run = runDao.lockRun(connection, runKey, forUpdate)
                    .orElseThrow(() -> new SessionConflictException(
                            session.sessionId(), "Unknown run: " + runKey.runId()))
                    .run();
            RunTransitionRules.verifyActiveFence(session, run, fence, now);
            commandDao.markConsumed(connection, runKey, commandIds, now);
            return null;
        });
    }

    /** Reads up to {@code limit} milestone journal events strictly after {@code afterCursor}. */
    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource,
                "read journal events",
                connection -> journalDao.readAfter(connection, runKey, afterCursor, limit));
    }

    /** Returns the highest committed journal cursor for {@code runKey}, or {@code 0L} when absent. */
    @Override
    public long highWatermark(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(
                dataSource,
                "read journal watermark",
                connection -> journalDao.highWatermark(connection, runKey));
    }

    /** Returns the latest persisted {@link StoredRun} snapshot for reconnect reconciliation. */
    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return findRun(runKey);
    }

    /** Lists all sessions within one tenant/user partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        return JdbcTransactions.read(
                dataSource,
                "list sessions",
                connection -> maintenanceDao.listSessions(connection, tenantId, userId, limit, offset));
    }

    /** Lists all sessions across every partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        return JdbcTransactions.read(
                dataSource,
                "list all sessions",
                connection -> maintenanceDao.listAllSessions(connection, limit, offset));
    }

    /** Marks an idle session as archived at {@code now}; rejects busy or unknown-outcome sessions. */
    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.execute(dataSource, "archive session", connection -> {
            boolean forUpdate = supportsForUpdate(connection);
            SessionSnapshot session = sessionDao.requireSession(connection, key, forUpdate);
            ensureIdleForMaintenance(connection, session);
            return sessionDao.archiveHeader(connection, session, now);
        });
    }

    /** Permanently deletes an idle or archived session and all dependent records. */
    @Override
    public void purge(SessionKey key) {
        delete(key);
    }

    /**
     * Safely purges up to {@code batchSize} archived sessions whose {@code archived_at_ms} is
     * strictly before {@code cutoff}.
     *
     * <p>Each page locks candidates in canonical {@link #SESSION_KEY_ORDER} inside its own bounded
     * transaction (eliminating cross-page AB-BA deadlocks with
     * {@link #admitChildRun(ChildRunAdmission)}), evaluates and deletes eligible rows in original
     * cursor order up to the remaining budget, advances the cursor strictly to the last inspected
     * entry, and deletes external blobs post-commit.
     */
    @Override
    public RetentionBatchResult purgeArchivedSessionsBefore(Instant cutoff, int batchSize) {
        Objects.requireNonNull(cutoff, "cutoff");
        if (batchSize < 0) {
            throw JaException.invalidArgument("batchSize cannot be negative");
        }
        if (batchSize == 0) {
            return RetentionBatchResult.EMPTY;
        }
        int inspected = 0;
        int purged = 0;
        int skipped = 0;
        JdbcMaintenanceDao.ArchivedSessionCursor cursor = null;
        while (purged < batchSize) {
            int remaining = batchSize - purged;
            int pageSize = Math.min(
                    Math.max(remaining, JdbcMaintenanceDao.MIN_RETENTION_PAGE_SIZE),
                    JdbcMaintenanceDao.MAX_RETENTION_PAGE_SIZE);
            JdbcMaintenanceDao.ArchivedSessionCursor pageCursor = cursor;
            List<JdbcMaintenanceDao.ArchivedSessionCursor> page = JdbcTransactions.read(
                    dataSource,
                    "scan archived sessions",
                    connection -> maintenanceDao.findArchivedSessionsPage(
                            connection, cutoff, pageCursor, pageSize));
            if (page.isEmpty()) {
                break;
            }
            List<SessionKey> lockOrder = new ArrayList<>(page.size());
            for (JdbcMaintenanceDao.ArchivedSessionCursor entry : page) {
                lockOrder.add(entry.sessionKey());
            }
            lockOrder.sort(SESSION_KEY_ORDER);
            JdbcMaintenanceDao.PurgeOutcome outcome = JdbcTransactions.execute(
                    dataSource,
                    "purge archived session batch",
                    connection -> maintenanceDao.purgeCandidatePage(
                            connection,
                            cutoff,
                            page,
                            lockOrder,
                            remaining,
                            supportsForUpdate(connection),
                            runDao,
                            suspensionDao,
                            intentDao));
            inspected += outcome.result().inspected();
            purged += outcome.result().purged();
            skipped += outcome.result().skipped();
            for (SessionKey purgedKey : outcome.purgedSessions()) {
                deleteSessionBlobsBestEffort(purgedKey);
            }
            JdbcMaintenanceDao.ArchivedSessionCursor lastInspected = outcome.lastInspected();
            if (lastInspected == null || (cursor != null && cursor.equals(lastInspected))) {
                break;
            }
            if (purged >= batchSize
                    || (outcome.result().inspected() == page.size() && page.size() < pageSize)) {
                break;
            }
            cursor = lastInspected;
        }
        return new RetentionBatchResult(inspected, purged, skipped);
    }

    /** Detects and caches the relational dialect once per store instance to avoid per-tx metadata RPCs. */
    private JdbcDialect dialect(Connection connection) throws SQLException {
        JdbcDialect dialect = cachedDialect;
        if (dialect == null) {
            dialect = JdbcDialect.detect(connection);
            cachedDialect = dialect;
        }
        return dialect;
    }

    /** Reports whether this store's dialect supports {@code SELECT ... FOR UPDATE} row locks. */
    private boolean supportsForUpdate(Connection connection) throws SQLException {
        return JdbcTransactions.supportsForUpdate(dialect(connection));
    }

    /** Deletes external blobs for a session strictly after its DB deletion has committed. */
    private void deleteSessionBlobsBestEffort(SessionKey key) {
        try {
            blobStore.deleteSession(key);
        } catch (RuntimeException cleanupError) {
            LOGGER.log(
                    System.Logger.Level.WARNING,
                    "Failed to delete external attachment blobs after session purge ("
                            + cleanupError.getClass().getSimpleName() + ")");
        }
    }

    private SessionSnapshot lockParentAndChild(
            Connection connection,
            SessionKey parentKey,
            SessionKey childKey,
            boolean forUpdate) throws SQLException {
        int order = SESSION_KEY_ORDER.compare(parentKey, childKey);
        if (order <= 0) {
            sessionDao.requireSession(connection, parentKey, forUpdate);
            return order == 0
                    ? null
                    : sessionDao.lock(connection, childKey, forUpdate).orElse(null);
        }
        SessionSnapshot child = sessionDao.lock(connection, childKey, forUpdate).orElse(null);
        sessionDao.requireSession(connection, parentKey, forUpdate);
        return child;
    }

    private void ensureNotBusyForHeaderMutation(Connection connection, SessionSnapshot session)
            throws SQLException {
        if (session.activeRunId() != null
                || suspensionDao.hasNonTerminalSuspension(connection, session.key())) {
            throw new SessionBusyException(session.sessionId());
        }
    }

    private void ensureIdleForMaintenance(Connection connection, SessionSnapshot session)
            throws SQLException {
        if (session.activeRunId() != null || runDao.hasNonTerminalRun(connection, session.key())) {
            throw new SessionBusyException(session.sessionId());
        }
    }
}
