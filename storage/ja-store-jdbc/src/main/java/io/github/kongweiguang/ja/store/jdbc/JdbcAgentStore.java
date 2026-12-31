/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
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
import io.github.kongweiguang.ja.agent.store.wal.StateMachineAgentStore;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import java.time.Clock;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * Clean-slate Ja 1.0 JDBC {@link AgentStore} delegating all state-machine transitions to
 * {@link StateMachineAgentStore} over the 5-table ACID WAL repository
 * ({@link JdbcSessionWalRepository}).
 *
 * <p>Preserves all public constructors used by Spring Boot and Solon auto-configurations.
 * Constructors accepting an explicit {@link AttachmentBlobStore} enforce non-null offload with
 * rollback compensation; constructors omitting a blob store persist attachment payloads inline in
 * {@code ja_session_attachment.payload_bytes}.
 *
 * @author kongweiguang
 */
public final class JdbcAgentStore implements AgentStore {
    private final StateMachineAgentStore delegate;

    /** Creates a JDBC store using default Jackson codec, database-authoritative UTC clock, and inline BLOB attachments. */
    public JdbcAgentStore(DataSource dataSource) {
        this(
                dataSource,
                new JacksonJsonCodec(),
                null,
                null,
                false,
                JdbcTransactions.DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS);
    }

    /** Creates a JDBC store using default Jackson codec, database-authoritative UTC clock, and required external blob store. */
    public JdbcAgentStore(DataSource dataSource, AttachmentBlobStore blobStore) {
        this(
                dataSource,
                new JacksonJsonCodec(),
                null,
                blobStore,
                true,
                JdbcTransactions.DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS);
    }

    /** Creates a JDBC store using caller-configured codec, database-authoritative UTC clock, and inline BLOB attachments. */
    public JdbcAgentStore(DataSource dataSource, JsonCodec jsonCodec) {
        this(
                dataSource,
                jsonCodec,
                null,
                null,
                false,
                JdbcTransactions.DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS);
    }

    /** Creates a JDBC store using caller-supplied data source, codec, clock, and inline BLOB attachments. */
    public JdbcAgentStore(DataSource dataSource, JsonCodec jsonCodec, Clock clock) {
        this(
                dataSource,
                jsonCodec,
                Objects.requireNonNull(clock, "clock"),
                null,
                false,
                JdbcTransactions.DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS);
    }

    /** Creates a JDBC store using caller-supplied data source, JSON codec, clock, and required blob store. */
    public JdbcAgentStore(
            DataSource dataSource, JsonCodec jsonCodec, Clock clock, AttachmentBlobStore blobStore) {
        this(
                dataSource,
                jsonCodec,
                Objects.requireNonNull(clock, "clock"),
                blobStore,
                true,
                JdbcTransactions.DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT_MS);
    }

    /** Package-private constructor allowing integration tests to configure a custom idle-tx timeout. */
    JdbcAgentStore(
            DataSource dataSource,
            JsonCodec jsonCodec,
            Clock clock,
            AttachmentBlobStore blobStore,
            long idleTransactionTimeoutMs) {
        this(dataSource, jsonCodec, clock, blobStore, blobStore != null, idleTransactionTimeoutMs);
    }

    private JdbcAgentStore(
            DataSource dataSource,
            JsonCodec jsonCodec,
            Clock clock,
            AttachmentBlobStore blobStore,
            boolean requireBlobStore,
            long idleTransactionTimeoutMs) {
        DataSource requiredDataSource = Objects.requireNonNull(dataSource, "dataSource");
        JsonCodec requiredCodec = Objects.requireNonNull(jsonCodec, "jsonCodec");
        AttachmentBlobStore effectiveBlobStore = requireBlobStore
                ? Objects.requireNonNull(blobStore, "blobStore")
                : blobStore;
        this.delegate = new StateMachineAgentStore(new JdbcSessionWalRepository(
                requiredDataSource, requiredCodec, clock, effectiveBlobStore, idleTransactionTimeoutMs));
    }

    @Override
    public SessionSnapshot create(SessionKey key, String title, Map<String, String> metadata) {
        return delegate.create(key, title, metadata);
    }

    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        return delegate.find(key);
    }

    @Override
    public SessionReadView readActive(SessionKey key) {
        return delegate.readActive(key);
    }

    @Override
    public SessionTree readTree(SessionKey key) {
        return delegate.readTree(key);
    }

    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        return delegate.branch(key, expectedVersion, targetEntryId);
    }

    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        return delegate.updateMetadata(key, expectedVersion, title, metadata);
    }

    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        return delegate.findAttachment(key, attachmentId);
    }

    @Override
    public void delete(SessionKey key) {
        delegate.delete(key);
    }

    @Override
    public SessionSnapshot createSeededSession(
            SessionKey childKey,
            String title,
            Map<String, String> metadata,
            InitialContextSeed seed,
            List<StoredAttachment> attachments) {
        return delegate.createSeededSession(childKey, title, metadata, seed, attachments);
    }

    @Override
    public CommitResult start(StartRunCommand command) {
        return delegate.start(command);
    }

    @Override
    public Optional<ExecutionFence> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        return delegate.claim(runKey, ownerId, now, leaseUntil);
    }

    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        return delegate.renew(runKey, fence, newLeaseUntil);
    }

    @Override
    public CancelResult requestCancel(CancelRequest request) {
        return delegate.requestCancel(request);
    }

    @Override
    public Map<RunKey, RunStatus> findRunStatuses(Collection<RunKey> keys) {
        return delegate.findRunStatuses(keys);
    }

    @Override
    public RunStateSummary summarizeRunStates() {
        return delegate.summarizeRunStates();
    }

    @Override
    public CommitResult commit(RunCommit commit) {
        return delegate.commit(commit);
    }

    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        return delegate.findRun(runKey);
    }

    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        return delegate.findOperation(sessionKey, operationKey);
    }

    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        return delegate.listRuns(sessionKey);
    }

    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        return delegate.findChildren(parentRun);
    }

    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        return delegate.findCheckpoint(runKey);
    }

    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        return delegate.findIntents(runKey, batchId);
    }

    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        return delegate.findAllIntents(runKey);
    }

    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        return delegate.findRecoverable(now, limit, after);
    }

    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        return delegate.admitChildRun(admission);
    }

    @Override
    public Optional<SuspensionBatch> findOpen(RunKey runKey) {
        return delegate.findOpen(runKey);
    }

    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        return delegate.findBatch(runKey, batchId);
    }

    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        return delegate.submit(runKey, batchId, submission, now);
    }

    @Override
    public Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        return delegate.cancelOpen(runKey, actor, reason, now);
    }

    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        return delegate.findDue(now, limit, after);
    }

    @Override
    public List<DueSuspension> findOpenByKind(
            SuspensionKind kind, int limit, DueSuspensionCursor after) {
        return delegate.findOpenByKind(kind, limit, after);
    }

    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        return delegate.enqueueCommand(command);
    }

    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        return delegate.pollPendingCommands(runKey, kind, limit);
    }

    @Override
    public void markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        delegate.markCommandsConsumed(runKey, fence, commandIds, now);
    }

    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        return delegate.readAfter(runKey, afterCursor, limit);
    }

    @Override
    public long highWatermark(RunKey runKey) {
        return delegate.highWatermark(runKey);
    }

    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return delegate.snapshot(runKey);
    }

    @Override
    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        return delegate.listSessions(tenantId, userId, limit, offset);
    }

    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        return delegate.listAllSessions(limit, offset);
    }

    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        return delegate.archive(key, now);
    }

    @Override
    public void purge(SessionKey key) {
        delegate.purge(key);
    }

    @Override
    public RetentionBatchResult purgeArchivedSessionsBefore(Instant cutoff, int batchSize) {
        return delegate.purgeArchivedSessionsBefore(cutoff, batchSize);
    }
}
