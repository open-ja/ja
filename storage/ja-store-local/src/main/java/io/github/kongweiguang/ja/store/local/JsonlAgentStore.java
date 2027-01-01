/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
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
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Durable one-file-per-session JSONL {@link AgentStore} with SHA-256 tenant partitioning,
 * cross-process {@link java.nio.channels.FileLock} serialization, atomic temp-file replacement,
 * and truncated-tail recovery.
 *
 * <p>Delegates all Ja 1.0 state-machine transitions, fencing rules, idempotency checks, cursor
 * ordering, and retention safeguards to {@link StateMachineAgentStore} backed by
 * {@link JsonlSessionWalRepository}.
 *
 * @author kongweiguang
 */
public final class JsonlAgentStore implements AgentStore {
    private final StateMachineAgentStore delegate;

    /**
     * Controls whether WAL appends, temp files, and directory metadata are forced to stable storage.
     *
     * <p>{@link #STRICT_FSYNC} preserves full crash durability on every operation.
     * {@link #BUFFERED_FLUSH} relies on the OS page cache while keeping cross-process file locks,
     * atomic rename publication, {@code .bak} attachment rollback, and {@code O_APPEND} ordering.
     */
    public enum DurabilityMode {
        /** Forces written bytes and parent directory metadata to physical storage via {@code fsync}. */
        STRICT_FSYNC,
        /** Writes through the OS page cache without per-operation physical {@code fsync} calls. */
        BUFFERED_FLUSH
    }

    /**
     * Controls whether locking and cache validation coordinate across OS processes or stay within
     * one owning JVM process.
     *
     * <p>{@link #CROSS_PROCESS} uses OS {@link java.nio.channels.FileLock} stripes and validates
     * cached logs against file attributes and a racy-mtime tail check on reads.
     * {@link #IN_PROCESS} acquires only the JVM 64-stripe {@link java.util.concurrent.locks.ReentrantLock}
     * pool and treats the in-memory log cache as authoritative within the process, removing per-call
     * lock-file and stat syscalls for single-process deployments.
     */
    public enum LockMode {
        /** Serializes across threads and OS processes and revalidates cached file attributes. */
        CROSS_PROCESS,
        /** Serializes only inside the current JVM and trusts the in-memory log cache on hits. */
        IN_PROCESS
    }

    /** Creates a store rooted at the supplied path string, creating the directory if absent. */
    public JsonlAgentStore(String directory) {
        this(Path.of(directory));
    }

    /** Creates a store rooted at the supplied directory, creating it if absent. */
    public JsonlAgentStore(Path directory) {
        this(
                directory,
                LocalAtomicFiles::forceDirectoryBestEffort,
                Clock.systemUTC(),
                false,
                DurabilityMode.STRICT_FSYNC,
                LockMode.CROSS_PROCESS,
                null,
                null);
    }

    /**
     * Creates a store rooted at {@code directory} using {@code clock} for timestamps and lease
     * expiry checks so it stays aligned with the owning {@code AgentRuntime} clock.
     */
    public JsonlAgentStore(Path directory, Clock clock) {
        this(
                directory,
                LocalAtomicFiles::forceDirectoryBestEffort,
                clock,
                false,
                DurabilityMode.STRICT_FSYNC,
                LockMode.CROSS_PROCESS,
                null,
                null);
    }

    /**
     * Creates a store rooted at {@code directory} with an explicit {@code clock} and
     * {@link DurabilityMode}, defaulting to {@link LockMode#CROSS_PROCESS}.
     *
     * @param directory session storage directory
     * @param clock clock for timestamps and lease expiry checks
     * @param durabilityMode fsync durability mode for WAL appends and atomic rewrites
     */
    public JsonlAgentStore(Path directory, Clock clock, DurabilityMode durabilityMode) {
        this(directory, clock, durabilityMode, LockMode.CROSS_PROCESS);
    }

    /**
     * Creates a store rooted at {@code directory} with explicit {@code clock},
     * {@link DurabilityMode}, and {@link LockMode}.
     *
     * @param directory session storage directory
     * @param clock clock for timestamps and lease expiry checks
     * @param durabilityMode fsync durability mode for WAL appends and atomic rewrites
     * @param lockMode locking and cache validation scope
     */
    public JsonlAgentStore(
            Path directory, Clock clock, DurabilityMode durabilityMode, LockMode lockMode) {
        this(directory, clock, durabilityMode, lockMode, null, null);
    }

    /** Creates a store wired with a sibling-artifact cleanup callback invoked on session delete/purge. */
    JsonlAgentStore(
            Path directory,
            Clock clock,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            java.util.function.Consumer<SessionKey> onSessionDeleted) {
        this(directory, clock, durabilityMode, lockMode, null, onSessionDeleted);
    }

    /** Creates a store with an injectable post-append durability hook for fault testing. */
    JsonlAgentStore(
            Path directory,
            Clock clock,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            PostAppendSyncer postAppendSyncer) {
        this(directory, clock, durabilityMode, lockMode, postAppendSyncer, null);
    }

    /** Creates a store with an injectable post-append durability hook and deletion callback. */
    JsonlAgentStore(
            Path directory,
            Clock clock,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            PostAppendSyncer postAppendSyncer,
            java.util.function.Consumer<SessionKey> onSessionDeleted) {
        this(
                directory,
                Objects.requireNonNull(durabilityMode, "durabilityMode") == DurabilityMode.BUFFERED_FLUSH
                        ? JsonlAgentStore::skipDirectorySync
                        : LocalAtomicFiles::forceDirectoryBestEffort,
                clock,
                false,
                durabilityMode,
                lockMode,
                postAppendSyncer,
                onSessionDeleted);
    }

    /** Creates a store with an injectable directory syncer for durability fault testing. */
    JsonlAgentStore(Path directory, DirectorySyncer directorySyncer) {
        this(
                directory,
                directorySyncer,
                Clock.systemUTC(),
                true,
                DurabilityMode.STRICT_FSYNC,
                LockMode.CROSS_PROCESS,
                null,
                null);
    }

    /** Creates a store with injectable directory syncer and clock for deterministic testing. */
    JsonlAgentStore(Path directory, DirectorySyncer directorySyncer, Clock clock) {
        this(
                directory,
                directorySyncer,
                clock,
                true,
                DurabilityMode.STRICT_FSYNC,
                LockMode.CROSS_PROCESS,
                null,
                null);
    }

    private JsonlAgentStore(
            Path directory,
            DirectorySyncer directorySyncer,
            Clock clock,
            boolean useAtomicRewrite,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            PostAppendSyncer postAppendSyncer,
            java.util.function.Consumer<SessionKey> onSessionDeleted) {
        this.delegate = new StateMachineAgentStore(new JsonlSessionWalRepository(
                directory,
                directorySyncer,
                clock,
                useAtomicRewrite,
                durabilityMode,
                lockMode,
                postAppendSyncer,
                onSessionDeleted));
    }

    /** No-op directory syncer used when {@link DurabilityMode#BUFFERED_FLUSH} is configured. */
    private static void skipDirectorySync(Path directory) {
        return;
    }

    /** Filesystem directory-sync boundary isolated for durability testing. */
    @FunctionalInterface
    interface DirectorySyncer {
        /** Forces directory metadata to stable storage. */
        void force(Path directory) throws IOException;
    }

    /** Post-append durability hook isolated for fault-injection testing. */
    @FunctionalInterface
    interface PostAppendSyncer {
        /** Invoked after all bytes of an appended JSONL line have been written to {@code channel}. */
        void afterFullLineWrite(Path path, FileChannel channel) throws IOException;
    }

    /** Creates and atomically persists a version-zero session header. */
    @Override
    public SessionSnapshot create(SessionKey key, String title, Map<String, String> metadata) {
        return delegate.create(key, title, metadata);
    }

    /** Finds and replays one session header after verifying its stored identity. */
    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        return delegate.find(key);
    }

    /** Reads the session header and effective active path in one consistent replay snapshot. */
    @Override
    public SessionReadView readActive(SessionKey key) {
        return delegate.readActive(key);
    }

    /** Loads the complete session tree including inactive branches. */
    @Override
    public SessionTree readTree(SessionKey key) {
        return delegate.readTree(key);
    }

    /** Moves only the active tip pointer and persists the header update. */
    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        return delegate.branch(key, expectedVersion, targetEntryId);
    }

    /** Updates session title and metadata and persists the header update. */
    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        return delegate.updateMetadata(key, expectedVersion, title, metadata);
    }

    /** Reads one attachment payload from the session-private binary directory. */
    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        return delegate.findAttachment(key, attachmentId);
    }

    /** Deletes an idle session file, attachment directory, and orphan temp files. */
    @Override
    public void delete(SessionKey key) {
        delegate.delete(key);
    }

    /** Atomically creates a seeded child session with frozen messages and attachments. */
    @Override
    public SessionSnapshot createSeededSession(
            SessionKey childKey,
            String title,
            Map<String, String> metadata,
            InitialContextSeed seed,
            List<StoredAttachment> attachments) {
        return delegate.createSeededSession(childKey, title, metadata, seed, attachments);
    }

    /** Atomically starts a new run or replays an already-bound idempotent operation. */
    @Override
    public CommitResult start(StartRunCommand command) {
        return delegate.start(command);
    }

    /** Attempts to claim execution ownership and persists the incremented fencing generation. */
    @Override
    public Optional<ExecutionFence> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        return delegate.claim(runKey, ownerId, now, leaseUntil);
    }

    /** Renews an active execution lease strictly matching owner and generation. */
    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        return delegate.renew(runKey, fence, newLeaseUntil);
    }

    /** Durably records a monotonic cancellation intent without stealing a live execution lease. */
    @Override
    public CancelResult requestCancel(CancelRequest request) {
        return delegate.requestCancel(request);
    }

    /** Batch-loads lightweight run status projections, grouping lookups by session. */
    @Override
    public Map<RunKey, RunStatus> findRunStatuses(Collection<RunKey> keys) {
        return delegate.findRunStatuses(keys);
    }

    /** Summarizes effective run state counts and per-currency estimated costs. */
    @Override
    public RunStateSummary summarizeRunStates() {
        return delegate.summarizeRunStates();
    }

    /** Executes and durably appends one atomic {@link RunCommit} transaction line. */
    @Override
    public CommitResult commit(RunCommit commit) {
        return delegate.commit(commit);
    }

    /** Finds one durable run record by full tenant-scoped run identity. */
    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        return delegate.findRun(runKey);
    }

    /** Looks up a persisted start-operation binding scoped to {@code sessionKey}. */
    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        return delegate.findOperation(sessionKey, operationKey);
    }

    /** Lists durable runs belonging to one session in deterministic creation order. */
    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        return delegate.listRuns(sessionKey);
    }

    /** Lists child runs spawned by {@code parentRun} in deterministic creation order. */
    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        return delegate.findChildren(parentRun);
    }

    /** Finds the latest durable checkpoint for {@code runKey}, if any. */
    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        return delegate.findCheckpoint(runKey);
    }

    /** Lists frozen tool intents for one batch in original call order. */
    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        return delegate.findIntents(runKey, batchId);
    }

    /** Lists all tool intents persisted for {@code runKey}. */
    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        return delegate.findAllIntents(runKey);
    }

    /** Scans recoverable runs ordered deterministically by composite {@link RecoveryCursor}. */
    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        return delegate.findRecoverable(now, limit, after);
    }

    /** Atomically checks active-child capacity and admits a child run. */
    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        return delegate.admitChildRun(admission);
    }

    /** Finds the run's currently open ({@code OPEN} or {@code READY}) suspension batch, if any. */
    @Override
    public Optional<SuspensionBatch> findOpen(RunKey runKey) {
        return delegate.findOpen(runKey);
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        return delegate.findBatch(runKey, batchId);
    }

    /** Atomically records one submission or expiry against {@code batchId}. */
    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        return delegate.submit(runKey, batchId, submission, now);
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch. */
    @Override
    public Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        return delegate.cancelOpen(runKey, actor, reason, now);
    }

    /** Scans expired pending suspension items ordered by {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        return delegate.findDue(now, limit, after);
    }

    /** Scans pending items of {@code kind} inside {@code OPEN} batches. */
    @Override
    public List<DueSuspension> findOpenByKind(
            SuspensionKind kind, int limit, DueSuspensionCursor after) {
        return delegate.findOpenByKind(kind, limit, after);
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        return delegate.enqueueCommand(command);
    }

    /** Lists unconsumed commands for {@code runKey} in deterministic creation order. */
    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        return delegate.pollPendingCommands(runKey, kind, limit);
    }

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    @Override
    public void markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        delegate.markCommandsConsumed(runKey, fence, commandIds, now);
    }

    /** Reads up to {@code limit} milestone journal events strictly after {@code afterCursor}. */
    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        return delegate.readAfter(runKey, afterCursor, limit);
    }

    /** Returns the highest committed journal cursor for {@code runKey}, or {@code 0L} when absent. */
    @Override
    public long highWatermark(RunKey runKey) {
        return delegate.highWatermark(runKey);
    }

    /** Returns the latest persisted {@link StoredRun} snapshot for reconnect reconciliation. */
    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return delegate.snapshot(runKey);
    }

    /** Lists sessions within one tenant/user partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        return delegate.listSessions(tenantId, userId, limit, offset);
    }

    /** Lists all sessions across every partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        return delegate.listAllSessions(limit, offset);
    }

    /** Marks an idle session archived at {@code now} and persists the header update. */
    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        return delegate.archive(key, now);
    }

    /** Permanently deletes an idle or archived session and all dependent files. */
    @Override
    public void purge(SessionKey key) {
        delegate.purge(key);
    }

    /** Safely purges up to {@code batchSize} sessions archived strictly before {@code cutoff}. */
    @Override
    public RetentionBatchResult purgeArchivedSessionsBefore(Instant cutoff, int batchSize) {
        return delegate.purgeArchivedSessionsBefore(cutoff, batchSize);
    }
}
