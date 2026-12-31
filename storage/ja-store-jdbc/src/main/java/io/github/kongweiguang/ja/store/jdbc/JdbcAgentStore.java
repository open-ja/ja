/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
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
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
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
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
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
import java.sql.Connection;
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
 * and {@link JdbcRunCommitExecutor} never commit or roll back.
 *
 * @author kongweiguang
 */
public final class JdbcAgentStore implements AgentStore {
    private static final System.Logger LOGGER = System.getLogger(JdbcAgentStore.class.getName());
    private static final Comparator<SessionKey> SESSION_KEY_ORDER = Comparator
            .comparing(SessionKey::tenantId)
            .thenComparing(SessionKey::userId)
            .thenComparing(SessionKey::sessionId);
    private static final String SELECT_SESSION_EXISTS =
            "SELECT session_id FROM ja_session WHERE tenant_id = ? AND user_id = ? AND session_id = ?";
    private static final String SELECT_SESSION_EXISTS_FOR_UPDATE = SELECT_SESSION_EXISTS + " FOR UPDATE";
    private static final String SELECT_RUN_RENEW_SNAPSHOT =
            "SELECT run_state, owner_id, generation, lease_until_ms, cancellation_json "
                    + "FROM ja_run WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND run_id = ?";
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

    /** Creates a JDBC store using default Jackson codec, UTC clock, and ephemeral in-memory blob store. */
    public JdbcAgentStore(DataSource dataSource) {
        this(dataSource, new JacksonJsonCodec(), Clock.systemUTC(), new InMemoryAttachmentBlobStore());
    }

    /** Creates a JDBC store using default Jackson codec, UTC clock, and supplied {@link AttachmentBlobStore}. */
    public JdbcAgentStore(DataSource dataSource, AttachmentBlobStore blobStore) {
        this(dataSource, new JacksonJsonCodec(), Clock.systemUTC(), blobStore);
    }

    /** Creates a JDBC store using caller-configured codec, UTC clock, and ephemeral in-memory blob store. */
    public JdbcAgentStore(DataSource dataSource, JsonCodec jsonCodec) {
        this(dataSource, jsonCodec, Clock.systemUTC(), new InMemoryAttachmentBlobStore());
    }

    /** Creates a JDBC store using caller-supplied data source, codec, clock, and ephemeral blob store. */
    public JdbcAgentStore(DataSource dataSource, JsonCodec jsonCodec, Clock clock) {
        this(dataSource, jsonCodec, clock, new InMemoryAttachmentBlobStore());
    }

    /** Creates a JDBC store using caller-supplied data source, JSON codec, clock, and blob store. */
    public JdbcAgentStore(
            DataSource dataSource, JsonCodec jsonCodec, Clock clock, AttachmentBlobStore blobStore) {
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
                sessionDao, entryDao, attachmentDao, runDao,
                checkpointDao, intentDao, suspensionDao, journalDao);
    }

    @Override
    public SessionSnapshot create(SessionKey key, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        return JdbcTransactions.execute(dataSource, "create session",
                c -> sessionDao.create(c, key, title, metadata, nowMillis()));
    }

    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return JdbcTransactions.read(dataSource, "find session", c -> sessionDao.find(c, key));
    }

    @Override
    public SessionReadView readActive(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return JdbcTransactions.readSnapshot(dataSource, "read active session",
                c -> entryDao.readActive(c, sessionDao.requireSession(c, key, false)));
    }

    @Override
    public SessionTree readTree(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return JdbcTransactions.readSnapshot(dataSource, "read session tree", c -> {
            SessionSnapshot session = sessionDao.requireSession(c, key, false);
            return new SessionTree(session, entryDao.readTree(c, key));
        });
    }

    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(targetEntryId, "targetEntryId");
        return JdbcTransactions.execute(dataSource, "branch session", c -> {
            SessionSnapshot session = sessionDao.requireSession(c, key, supportsForUpdate(c));
            ensureNotBusyForHeaderMutation(c, session);
            RunTransitionRules.verifyVersion(session, expectedVersion);
            if (!entryDao.exists(c, key, targetEntryId)) {
                throw JaException.invalidArgument("Unknown target entry: " + targetEntryId);
            }
            return sessionDao.updateTip(c, session, targetEntryId, nowMillis());
        });
    }

    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        return JdbcTransactions.execute(dataSource, "update session metadata", c -> {
            SessionSnapshot session = sessionDao.requireSession(c, key, supportsForUpdate(c));
            ensureNotBusyForHeaderMutation(c, session);
            RunTransitionRules.verifyVersion(session, expectedVersion);
            return sessionDao.updateMetadata(c, session, title, metadata, nowMillis());
        });
    }

    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        return JdbcTransactions.read(dataSource, "find attachment",
                c -> attachmentDao.find(c, key, attachmentId));
    }

    @Override
    public void delete(SessionKey key) {
        Objects.requireNonNull(key, "key");
        boolean deleted = Boolean.TRUE.equals(JdbcTransactions.execute(dataSource, "delete session", c -> {
            Optional<SessionSnapshot> existing = sessionDao.lock(c, key, supportsForUpdate(c));
            if (existing.isEmpty()) {
                return false;
            }
            ensureIdleForMaintenance(c, existing.get());
            sessionDao.delete(c, key);
            return true;
        }));
        if (deleted) {
            deleteSessionBlobsBestEffort(key);
        }
    }

    @Override
    public SessionSnapshot createSeededSession(
            SessionKey childKey, String title, Map<String, String> metadata,
            InitialContextSeed seed, List<StoredAttachment> attachments) {
        Objects.requireNonNull(childKey, "childKey");
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(seed, "seed");
        Objects.requireNonNull(attachments, "attachments");
        seed.validateTargetSession(childKey);
        Instant now = nowMillis();
        JdbcEntryDao.SeededData seeded = JdbcEntryDao.buildSeededData(childKey, seed, attachments);
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "create seeded session", c -> {
                    SessionSnapshot initial = sessionDao.create(c, childKey, title, metadata, now);
                    entryDao.insertEntries(c, childKey, seeded.entries());
                    attachmentDao.validateAndInsert(c, childKey, seeded.entries(), seeded.attachments(), now);
                    SessionSnapshot updated = JdbcSessionDao.applyEntriesAndSlot(initial, seeded.entries(), null, now);
                    if (!updated.equals(initial)) {
                        sessionDao.updateHeader(c, updated);
                    }
                    return updated;
                }));
    }

    @Override
    public CommitResult start(StartRunCommand command) {
        Objects.requireNonNull(command, "command");
        OperationKeys.requireValidOperationKey(command.operationKey());
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "start run", c -> {
            SessionKey sessionKey = command.sessionKey();
            SessionSnapshot session = sessionDao.requireSession(c, sessionKey, supportsForUpdate(c));
            // Operation-key replay intentionally precedes slot, version, and tip checks.
            Optional<JdbcRunDao.OperationBinding> existingOp =
                    runDao.findOperation(c, sessionKey, command.operationKey());
            if (existingOp.isPresent()) {
                return commitExecutor.replayOperation(
                        c, session, command.operationKey(), command.requestFingerprint(), existingOp.get());
            }
            if (session.activeRunId() != null) {
                throw new SessionBusyException(session.sessionId());
            }
            RunTransitionRules.verifyVersion(session, command.expectedSessionVersion());
            RunTransitionRules.verifyTip(session, command.expectedTipEntryId());
            StoredRun incoming = command.run();
            if (runDao.findRun(c, incoming.key()).isPresent()) {
                throw new SessionConflictException(session.sessionId(), "Run already exists: " + incoming.runId());
            }
            if (session.archivedAt() != null) {
                throw JaException.executionRejected(
                        "Cannot start a run in archived session: " + session.sessionId());
            }
            List<SessionEntry> entries = entryDao.validateEntries(
                    c, session, command.expectedSessionVersion(), command.expectedTipEntryId(),
                    command.initialBatch().entries());
            Instant now = nowMillis();
            String firstEntryId = incoming.firstEntryId() != null
                    ? incoming.firstEntryId()
                    : (entries.isEmpty() ? null : entries.getFirst().id());
            StoredRun storedRun = JdbcRunDao.withStartBinding(incoming, command.fence(), firstEntryId, now);
            SessionSnapshot updatedSession = JdbcSessionDao.applyEntriesAndSlot(
                    session, entries, storedRun.runId(), now);
            sessionDao.updateHeader(c, updatedSession);
            return persistAdmittedRun(
                    c, sessionKey, updatedSession, entries, command.initialBatch(),
                    storedRun, command.operationKey(), command.requestFingerprint(),
                    command.checkpoint(), command.events(), now);
        }));
    }

    @Override
    public Optional<ExecutionFence> claim(RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        if (ownerId == null || ownerId.isBlank()) {
            throw JaException.invalidArgument("ownerId cannot be blank");
        }
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(leaseUntil, "leaseUntil");
        return JdbcTransactions.execute(dataSource, "claim run", c -> {
            JdbcDialect dialect = dialect(c);
            boolean forUpdate = JdbcTransactions.supportsForUpdate(dialect);
            boolean skipLocked = forUpdate && dialect.supportsSkipLocked();
            if (sessionDao.lock(c, runKey.sessionKey(), forUpdate, skipLocked).isEmpty()) {
                return Optional.empty();
            }
            Optional<JdbcRunDao.RunRecord> maybeRecord =
                    runDao.lockRunSkipLocked(c, runKey, forUpdate, skipLocked);
            if (maybeRecord.isEmpty()) {
                return Optional.empty();
            }
            JdbcRunDao.RunRecord record = maybeRecord.get();
            StoredRun run = record.run();
            if (!commitExecutor.isClaimable(c, run, now)) {
                return Optional.empty();
            }
            long nextGeneration = Math.addExact(record.rawGeneration(), 1L);
            ExecutionFence newFence = new ExecutionFence(ownerId, nextGeneration, leaseUntil);
            RunState nextState = switch (run.state()) {
                case ACCEPTED, SUSPENDED, PAUSED, RUNNING -> RunState.RUNNING;
                case CANCEL_REQUESTED -> RunState.CANCEL_REQUESTED;
                default -> throw JaException.internalError("Unexpected claimable run state: " + run.state(), null);
            };
            runDao.updateRun(c, JdbcRunDao.copyRun(
                    run, nextState, run.phase(), run.revision(), newFence,
                    run.firstEntryId(), run.finalEntryId(), run.accounting(),
                    run.errorCode(), run.errorMessage(), run.terminalResultJson(),
                    now.truncatedTo(ChronoUnit.MILLIS), run.completedAt()), nextGeneration);
            return Optional.of(newFence);
        });
    }

    /**
     * Renews an active lease via a lightweight column projection without hydrating full run JSON
     * CLOBs ({@code profile_json}, {@code accounting_json}, {@code terminal_result_json}).
     */
    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(newLeaseUntil, "newLeaseUntil");
        return JdbcTransactions.execute(dataSource, "renew run lease", c -> {
            boolean forUpdate = supportsForUpdate(c);
            boolean sessionExists = JdbcValues.exists(
                    c,
                    forUpdate ? SELECT_SESSION_EXISTS_FOR_UPDATE : SELECT_SESSION_EXISTS,
                    s -> JdbcValues.bindSessionKey(s, 1, runKey.sessionKey()));
            if (!sessionExists) {
                return RenewResult.fenceLost();
            }
            Instant now = nowMillis();
            Optional<RenewResult> evaluation = JdbcValues.queryOne(
                    c,
                    forUpdate ? SELECT_RUN_RENEW_SNAPSHOT_FOR_UPDATE : SELECT_RUN_RENEW_SNAPSHOT,
                    s -> JdbcValues.bindRunKey(s, 1, runKey),
                    rows -> evaluateRenewRow(runKey, fence, newLeaseUntil, now, rows));
            if (evaluation.isEmpty() || !evaluation.get().isOwned()) {
                return RenewResult.fenceLost();
            }
            RenewResult result = evaluation.get();
            return runDao.renew(c, runKey, fence, result.fence().leaseUntil(), now)
                    ? result
                    : RenewResult.fenceLost();
        });
    }

    @Override
    public CancelResult requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        return withLockedRun("request run cancel", request.runKey(), (c, session, record, forUpdate) -> {
            StoredRun run = record.run();
            Instant now = nowMillis();
            RunTransitionRules.CancelPlan plan = RunTransitionRules.planCancel(run, request, now);
            if (run.state().isTerminal()) {
                return plan.toResult(run.key());
            }
            CancellationIntent effective = plan.effectiveIntent();
            if (plan.closeOpenSuspension()) {
                suspensionDao.cancelAllOpen(c, run.key(), effective.actor(), now, forUpdate);
            }
            if (plan.targetState() == RunState.CANCELLED) {
                runDao.convergeCancelled(c, run.key(), effective, now);
                checkpointDao.delete(c, run.key());
                sessionDao.releaseActiveRunIfMatches(c, session, run.runId(), now);
                journalDao.appendCancelEvent(
                        c, run.key(), effective, RunTransitionRules.EVENT_RUN_CANCELLED, plan.targetState(), now);
            } else if (plan.newlyRequested()) {
                runDao.updateCancellationIntent(c, run.key(), effective, now);
                journalDao.appendCancelEvent(
                        c, run.key(), effective, RunTransitionRules.EVENT_RUN_CANCEL_REQUESTED, plan.targetState(), now);
            }
            return plan.toResult(run.key());
        });
    }

    @Override
    public Map<RunKey, RunStatus> findRunStatuses(Collection<RunKey> keys) {
        Objects.requireNonNull(keys, "keys");
        return keys.isEmpty()
                ? Map.of()
                : JdbcTransactions.read(dataSource, "find run statuses", c -> runDao.findRunStatuses(c, keys));
    }

    @Override
    public RunStateSummary summarizeRunStates() {
        return JdbcTransactions.readSnapshot(dataSource, "summarize run states", runDao::summarizeRunStates);
    }

    @Override
    public CommitResult commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        return attachmentDao.runWithCompensation(() ->
                withLockedRun("commit run transition", commit.runKey(),
                        (c, session, record, forUpdate) ->
                                commitExecutor.execute(c, session, record, commit, nowMillis(), forUpdate)));
    }

    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "find run", c -> runDao.findRun(c, runKey));
    }

    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(operationKey, "operationKey");
        String lookupKey = operationKey.startsWith(RunTransitionRules.RESOLUTION_OPERATION_PREFIX)
                ? JdbcRunCommitExecutor.hashedResolutionOperationKey(
                        operationKey.substring(RunTransitionRules.RESOLUTION_OPERATION_PREFIX.length()))
                : operationKey;
        return JdbcTransactions.read(dataSource, "find operation",
                c -> runDao.findOperation(c, sessionKey, lookupKey)
                        .map(op -> new StoredOperation(operationKey, op.requestFingerprint(), op.runId())));
    }

    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return JdbcTransactions.read(dataSource, "list runs", c -> runDao.listRuns(c, sessionKey));
    }

    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        Objects.requireNonNull(parentRun, "parentRun");
        return JdbcTransactions.read(dataSource, "find child runs", c -> runDao.findChildren(c, parentRun));
    }

    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "find checkpoint", c -> checkpointDao.find(c, runKey));
    }

    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcTransactions.read(dataSource, "find tool intents",
                c -> intentDao.findBatch(c, runKey, batchId));
    }

    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "find all tool intents",
                c -> intentDao.findAllForRun(c, runKey));
    }

    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.read(dataSource, "find recoverable runs",
                c -> runDao.findRecoverable(c, now, limit, after));
    }

    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        return attachmentDao.runWithCompensation(() ->
                JdbcTransactions.execute(dataSource, "admit child run", c -> {
            boolean forUpdate = supportsForUpdate(c);
            SessionKey childKey = admission.childKey();
            SessionSnapshot existingChild = lockParentAndChild(c, admission.parentKey(), childKey, forUpdate);
            if (existingChild != null) {
                Optional<JdbcRunDao.OperationBinding> op =
                        runDao.findOperation(c, childKey, admission.operationKey());
                if (op.isPresent() && op.get().requestFingerprint().equals(admission.requestFingerprint())) {
                    return Optional.of(commitExecutor.replayOperation(
                            c, existingChild, admission.operationKey(), admission.requestFingerprint(), op.get()));
                }
                throw new SessionConflictException(childKey.sessionId(), 0L, existingChild.version());
            }
            StoredRun parentRun = runDao.lockRun(c, admission.parentRun(), forUpdate)
                    .map(JdbcRunDao.RunRecord::run).orElse(null);
            RunTransitionRules.verifyParentForChildAdmission(parentRun, nowMillis());
            if (runDao.countActiveChildren(c, admission.parentRun()) >= admission.maxConcurrentChildren()) {
                return Optional.empty();
            }
            SessionSnapshot target = admission.snapshot();
            SessionSnapshot initialHeader = new SessionSnapshot(
                    childKey, 0L, null, null, target.title(), target.metadata(),
                    target.createdAt(), target.createdAt(), null);
            List<SessionEntry> validatedEntries = entryDao.validateEntries(
                    c, initialHeader, 0L, null, admission.initialBatch().entries());
            SessionSnapshot updatedHeader = JdbcSessionDao.applyEntriesAndSlot(
                    initialHeader, validatedEntries, admission.initialRun().runId(), target.updatedAt());
            if (!updatedHeader.equals(target)) {
                throw JaException.protocolError("Prepared child snapshot does not match its entry chain");
            }
            try {
                sessionDao.insert(c, target);
            } catch (SQLException error) {
                if (JdbcValues.isDuplicateKey(error)) {
                    throw new SessionConflictException(childKey.sessionId(), 0L, 0L);
                }
                throw error;
            }
            return Optional.of(persistAdmittedRun(
                    c, childKey, target, validatedEntries, admission.initialBatch(),
                    admission.initialRun(), admission.operationKey(), admission.requestFingerprint(),
                    admission.initialCheckpoint(), admission.events(), target.updatedAt()));
        }));
    }

    @Override
    public Optional<SuspensionBatch> findOpen(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "find open suspension",
                c -> suspensionDao.findOpen(c, runKey, false));
    }

    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return JdbcTransactions.read(dataSource, "find suspension batch",
                c -> suspensionDao.findBatch(c, runKey, batchId, false));
    }

    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.execute(dataSource, "submit suspension answer", c -> {
            boolean forUpdate = supportsForUpdate(c);
            sessionDao.requireSession(c, runKey.sessionKey(), forUpdate);
            runDao.lockRun(c, runKey, forUpdate)
                    .orElseThrow(() -> JaException.suspensionConflict("Unknown suspension run: " + runKey.runId()));
            return suspensionDao.submit(c, runKey, batchId, submission, now, forUpdate);
        });
    }

    @Override
    public Optional<SuspensionBatch> cancelOpen(RunKey runKey, String actor, String reason, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(now, "now");
        Instant timestamp = now.truncatedTo(ChronoUnit.MILLIS);
        return JdbcTransactions.execute(dataSource, "cancel open suspension", c -> {
            boolean forUpdate = supportsForUpdate(c);
            if (sessionDao.lock(c, runKey.sessionKey(), forUpdate).isEmpty()
                    || runDao.lockRun(c, runKey, forUpdate).isEmpty()) {
                return Optional.empty();
            }
            Optional<SuspensionBatch> open = suspensionDao.findOpen(c, runKey, forUpdate);
            if (open.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(suspensionDao.cancelBatch(c, open.get(), actor, timestamp));
        });
    }

    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.read(dataSource, "find due suspensions",
                c -> suspensionDao.findDue(c, now, limit, after));
    }

    @Override
    public List<DueSuspension> findOpenByKind(SuspensionKind kind, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(kind, "kind");
        return JdbcTransactions.read(dataSource, "find open suspensions by kind",
                c -> suspensionDao.findOpenByKind(c, kind, limit, after));
    }

    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        return withLockedRun("enqueue run command", command.runKey(), (c, session, record, forUpdate) -> {
            StoredRun run = record.run();
            Optional<RunCommand> existing = commandDao.findByOperationKey(c, command.runKey(), command.operationKey());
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
                    && (run.state().isTerminal() || run.isCancelRequested()
                            || run.state() == RunState.SUSPENDED || run.state() == RunState.OUTCOME_UNKNOWN)) {
                throw new SessionConflictException(
                        session.sessionId(),
                        "Cannot enqueue " + command.kind() + " command for run in state "
                                + run.effectiveState() + ": " + command.runKey().runId());
            }
            return new RunCommandAck(commandDao.insert(c, command), false, run.state());
        });
    }

    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "poll pending run commands",
                c -> commandDao.pollPending(c, runKey, kind, limit));
    }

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
        withLockedRun("mark run commands consumed", runKey, (c, session, record, forUpdate) -> {
            RunTransitionRules.verifyActiveFence(session, record.run(), fence, now);
            commandDao.markConsumed(c, runKey, commandIds, now);
            return null;
        });
    }

    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "read journal events",
                c -> journalDao.readAfter(c, runKey, afterCursor, limit));
    }

    @Override
    public long highWatermark(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return JdbcTransactions.read(dataSource, "read journal watermark",
                c -> journalDao.highWatermark(c, runKey));
    }

    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return findRun(runKey);
    }

    @Override
    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        return JdbcTransactions.read(dataSource, "list sessions",
                c -> maintenanceDao.listSessions(c, tenantId, userId, limit, offset));
    }

    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        return JdbcTransactions.read(dataSource, "list all sessions",
                c -> maintenanceDao.listAllSessions(c, limit, offset));
    }

    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(now, "now");
        return JdbcTransactions.execute(dataSource, "archive session", c -> {
            SessionSnapshot session = sessionDao.requireSession(c, key, supportsForUpdate(c));
            ensureIdleForMaintenance(c, session);
            return sessionDao.archiveHeader(c, session, now);
        });
    }

    @Override
    public void purge(SessionKey key) {
        delete(key);
    }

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
                    dataSource, "scan archived sessions",
                    c -> maintenanceDao.findArchivedSessionsPage(c, cutoff, pageCursor, pageSize));
            if (page.isEmpty()) {
                break;
            }
            List<SessionKey> lockOrder = new ArrayList<>(page.size());
            for (JdbcMaintenanceDao.ArchivedSessionCursor entry : page) {
                lockOrder.add(entry.sessionKey());
            }
            lockOrder.sort(SESSION_KEY_ORDER);
            JdbcMaintenanceDao.PurgeOutcome outcome = JdbcTransactions.execute(
                    dataSource, "purge archived session batch",
                    c -> maintenanceDao.purgeCandidatePage(
                            c, cutoff, page, lockOrder, remaining, supportsForUpdate(c),
                            runDao, suspensionDao, intentDao));
            inspected += outcome.result().inspected();
            purged += outcome.result().purged();
            skipped += outcome.result().skipped();
            outcome.purgedSessions().forEach(this::deleteSessionBlobsBestEffort);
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

    private <T> T withLockedRun(String action, RunKey runKey, LockedRunWork<T> work) {
        return JdbcTransactions.execute(dataSource, action, c -> {
            boolean forUpdate = supportsForUpdate(c);
            SessionSnapshot session = sessionDao.requireSession(c, runKey.sessionKey(), forUpdate);
            JdbcRunDao.RunRecord record = runDao.lockRun(c, runKey, forUpdate)
                    .orElseThrow(() -> new SessionConflictException(
                            session.sessionId(), "Unknown run: " + runKey.runId()));
            return work.run(c, session, record, forUpdate);
        });
    }

    private CommitResult persistAdmittedRun(
            Connection c, SessionKey sessionKey, SessionSnapshot updatedSession,
            List<SessionEntry> entries, EntryBatch batch, StoredRun run, String operationKey,
            String requestFingerprint, RunCheckpoint checkpoint, List<JournalEventDraft> events,
            Instant now) throws SQLException {
        entryDao.insertEntries(c, sessionKey, entries);
        attachmentDao.validateAndInsert(c, sessionKey, entries, batch.attachments(), now);
        runDao.insertRun(c, run);
        runDao.insertOperation(c, sessionKey, operationKey, requestFingerprint, run.runId(), now);
        checkpointDao.upsert(c, checkpoint, now);
        JdbcJournalDao.AppendResult journal = journalDao.append(c, run.key(), events, now);
        return new CommitResult(
                updatedSession, run, checkpoint, journal.highWatermark(), journal.appendedEvents(), false);
    }

    private RenewResult evaluateRenewRow(
            RunKey runKey, ExecutionFence fence, Instant newLeaseUntil, Instant now,
            ResultSet rows) throws SQLException {
        RunState state = RunState.valueOf(rows.getString("run_state"));
        long rawGeneration = rows.getLong("generation");
        ExecutionFence persisted = JdbcValues.readFence(rows, rawGeneration);
        if (state.isTerminal()
                || persisted == null
                || !persisted.matches(fence.ownerId(), fence.generation())
                || persisted.isExpiredAt(now)) {
            return RenewResult.fenceLost();
        }
        ExecutionFence renewed = new ExecutionFence(
                persisted.ownerId(), persisted.generation(), newLeaseUntil.truncatedTo(ChronoUnit.MILLIS));
        CancellationIntent cancellation = JdbcValues.readCancellation(rows, codec);
        boolean cancelRequested = cancellation != null || state == RunState.CANCEL_REQUESTED;
        if (cancelRequested && cancellation == null) {
            throw JaException.protocolError(
                    "Run '" + runKey.runId() + "' is in CANCEL_REQUESTED state without a durable CancellationIntent");
        }
        return cancelRequested ? RenewResult.cancelRequested(renewed, cancellation) : RenewResult.renewed(renewed);
    }

    private Instant nowMillis() {
        return JdbcTransactions.nowMillis(clock);
    }

    private JdbcDialect dialect(Connection connection) throws SQLException {
        JdbcDialect dialect = cachedDialect;
        if (dialect == null) {
            dialect = JdbcDialect.detect(connection);
            cachedDialect = dialect;
        }
        return dialect;
    }

    private boolean supportsForUpdate(Connection connection) throws SQLException {
        return JdbcTransactions.supportsForUpdate(dialect(connection));
    }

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
            Connection connection, SessionKey parentKey, SessionKey childKey, boolean forUpdate)
            throws SQLException {
        int order = SESSION_KEY_ORDER.compare(parentKey, childKey);
        if (order <= 0) {
            sessionDao.requireSession(connection, parentKey, forUpdate);
            return order == 0 ? null : sessionDao.lock(connection, childKey, forUpdate).orElse(null);
        }
        SessionSnapshot child = sessionDao.lock(connection, childKey, forUpdate).orElse(null);
        sessionDao.requireSession(connection, parentKey, forUpdate);
        return child;
    }

    private void ensureNotBusyForHeaderMutation(Connection connection, SessionSnapshot session)
            throws SQLException {
        if (session.activeRunId() != null || suspensionDao.hasNonTerminalSuspension(connection, session.key())) {
            throw new SessionBusyException(session.sessionId());
        }
    }

    private void ensureIdleForMaintenance(Connection connection, SessionSnapshot session)
            throws SQLException {
        if (session.activeRunId() != null || runDao.hasNonTerminalRun(connection, session.key())) {
            throw new SessionBusyException(session.sessionId());
        }
    }

    @FunctionalInterface
    private interface LockedRunWork<T> {
        T run(Connection connection, SessionSnapshot session, JdbcRunDao.RunRecord record, boolean forUpdate)
                throws SQLException;
    }
}
