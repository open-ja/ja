/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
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
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.store.memory.SessionState;
import io.github.kongweiguang.ja.agent.store.memory.SessionStoreJson;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Durable one-file-per-session JSONL {@link AgentStore} with SHA-256 tenant partitioning,
 * cross-process {@link java.nio.channels.FileLock} serialization, atomic temp-file replacement,
 * and truncated-tail recovery.
 *
 * <p>Every state transition replays into and validates through {@link SessionState} so observable
 * semantics match {@link io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore}.
 * Attachment binaries live in per-session sibling directories written before log publication and
 * rolled back only when failure precedes rename.
 *
 * @author kongweiguang
 */
public final class JsonlAgentStore implements AgentStore {
    private static final String FILE_SUFFIX = ".jsonl";
    private static final String LOCKS_DIRECTORY_NAME = ".locks";
    private static final String CHILD_ADMISSION_LOCK_FILE = "child-admission.lock";
    private static final String ATTACHMENT_SUFFIX = ".attachments";
    private static final String ATTACHMENT_FILE_SUFFIX = ".bin";
    private static final long MAX_ATTACHMENT_READ_BYTES = 25L * 1024L * 1024L;
    private static final long RACY_MTIME_WINDOW_MS = 50L;
    private static final int MAX_TAIL_CHECK_BYTES = 64 * 1024;
    private static final Logger LOGGER = LoggerFactory.getLogger(JsonlAgentStore.class);
    private static final ReentrantLock CHILD_ADMISSION_LOCK = new ReentrantLock();
    private static final Comparator<SessionSnapshot> SESSION_ORDER = Comparator
            .comparing(SessionSnapshot::updatedAt)
            .reversed()
            .thenComparing(snapshot -> snapshot.key().tenantId())
            .thenComparing(snapshot -> snapshot.key().userId())
            .thenComparing(SessionSnapshot::sessionId);
    private static final Comparator<SessionSnapshot> ARCHIVED_ORDER = Comparator
            .comparing(SessionSnapshot::archivedAt)
            .thenComparing(snapshot -> snapshot.key().tenantId())
            .thenComparing(snapshot -> snapshot.key().userId())
            .thenComparing(SessionSnapshot::sessionId);

    private final Path directory;
    private final Path locksDirectory;
    private final DirectorySyncer directorySyncer;
    private final Clock clock;
    private final boolean useAtomicRewrite;
    private final DurabilityMode durabilityMode;
    private final LockMode lockMode;
    private final PostAppendSyncer postAppendSyncer;
    private final ConcurrentHashMap<Path, CachedLog> logCache = new ConcurrentHashMap<>();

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
     * {@link #IN_PROCESS} acquires only the JVM 64-stripe {@link ReentrantLock} pool and treats
     * {@code logCache} as authoritative within the process, removing per-call lock-file and stat
     * syscalls for single-process deployments.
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
        this(directory, clock, durabilityMode, lockMode, null);
    }

    /** Creates a store with an injectable post-append durability hook for fault testing. */
    JsonlAgentStore(
            Path directory,
            Clock clock,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            PostAppendSyncer postAppendSyncer) {
        this(
                directory,
                Objects.requireNonNull(durabilityMode, "durabilityMode") == DurabilityMode.BUFFERED_FLUSH
                        ? JsonlAgentStore::skipDirectorySync
                        : LocalAtomicFiles::forceDirectoryBestEffort,
                clock,
                false,
                durabilityMode,
                lockMode,
                postAppendSyncer);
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
                null);
    }

    private JsonlAgentStore(
            Path directory,
            DirectorySyncer directorySyncer,
            Clock clock,
            boolean useAtomicRewrite,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            PostAppendSyncer postAppendSyncer) {
        Objects.requireNonNull(directory, "directory");
        this.directorySyncer = Objects.requireNonNull(directorySyncer, "directorySyncer");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.useAtomicRewrite = useAtomicRewrite;
        this.durabilityMode = Objects.requireNonNull(durabilityMode, "durabilityMode");
        this.lockMode = Objects.requireNonNull(lockMode, "lockMode");
        this.postAppendSyncer = postAppendSyncer;
        try {
            this.directory = LocalAtomicFiles.ensureDirectory(directory);
            this.locksDirectory = LocalAtomicFiles.ensureDirectory(
                    this.directory.resolve(LOCKS_DIRECTORY_NAME));
            cleanupExistingSessionTemps();
        } catch (IOException error) {
            throw new SessionStorageException(
                    "Cannot create session directory: " + directory, error);
        }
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
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        Path path = fileFor(key);
        return withLock(path, () -> {
            ensureNewSessionAbsent(path, key);
            SessionState state = SessionState.create(key, title, metadata, clock);
            writeLog(path, state, List.of(SessionStoreJson.sessionLine(state.snapshot())));
            return state.snapshot();
        });
    }

    /** Finds and replays one session header after verifying its stored identity. */
    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        return readSessionOrDefault(key, Optional.empty(), state -> Optional.of(state.snapshot()));
    }

    /** Reads the session header and effective active path in one consistent replay snapshot. */
    @Override
    public SessionReadView readActive(SessionKey key) {
        Path path = fileFor(key);
        return withLock(path, () -> readRequiredLog(path, key).state().readActive());
    }

    /** Loads the complete session tree including inactive branches. */
    @Override
    public SessionTree readTree(SessionKey key) {
        Path path = fileFor(key);
        return withLock(path, () -> readRequiredLog(path, key).state().readTree());
    }

    /** Moves only the active tip pointer and persists the header update. */
    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        Path path = fileFor(key);
        return withLock(path, () -> {
            Log log = readLogForMutation(path, key);
            SessionSnapshot before = log.state().snapshot();
            SessionSnapshot after = log.state().branch(expectedVersion, targetEntryId);
            if (!before.equals(after)) {
                appendOrRewrite(path, log, SessionStoreJson.snapshotLine(after));
            }
            return after;
        });
    }

    /** Updates session title and metadata and persists the header update. */
    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        Path path = fileFor(key);
        return withLock(path, () -> {
            Log log = readLogForMutation(path, key);
            SessionSnapshot after = log.state().updateMetadata(expectedVersion, title, metadata);
            appendOrRewrite(path, log, SessionStoreJson.snapshotLine(after));
            return after;
        });
    }

    /** Reads one attachment payload from the session-private binary directory. */
    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Path path = fileFor(key);
        requireSafeAttachmentId(attachmentId);
        return withLock(path, () -> {
            SessionState state = readLog(path).state();
            if (state == null) {
                return Optional.empty();
            }
            verifyHeaderKey(state, key, path);
            Optional<AttachmentRef> refOpt = state.findAttachmentRef(attachmentId);
            if (refOpt.isEmpty()) {
                return Optional.empty();
            }
            AttachmentRef expected = refOpt.get();
            Path file = attachmentFile(path, attachmentId);
            try {
                if (!Files.isRegularFile(file)) {
                    throw new SessionStorageException(
                            "Missing attachment payload '" + attachmentId + "' for session file: " + path,
                            null);
                }
                long boundedLimit = Math.min(expected.sizeBytes(), MAX_ATTACHMENT_READ_BYTES);
                int readLimit = Math.toIntExact(boundedLimit + 1L);
                byte[] bytes;
                try (InputStream input = Files.newInputStream(file)) {
                    bytes = input.readNBytes(readLimit);
                }
                if (bytes.length > boundedLimit) {
                    throw JaException.invalidAttachment(
                            "Attachment payload '" + attachmentId + "' exceeds its read limit");
                }
                return Optional.of(new StoredAttachment(expected, bytes));
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot read attachment payload '" + attachmentId + "' for session file: " + path,
                        error);
            }
        });
    }

    /** Deletes an idle session file, attachment directory, and orphan temp files. */
    @Override
    public void delete(SessionKey key) {
        Path path = fileFor(key);
        withLock(path, () -> {
            try {
                if (Files.exists(path)) {
                    SessionState state = readLog(path).state();
                    if (state != null) {
                        verifyHeaderKey(state, key, path);
                        state.ensureIdleForMaintenance();
                    }
                    Files.deleteIfExists(path);
                }
                removeSessionArtifacts(path);
                return null;
            } catch (IOException error) {
                logCache.remove(path);
                throw new SessionStorageException("Cannot delete session file: " + path, error);
            }
        });
    }

    /** Atomically creates a seeded child session with frozen messages and attachments. */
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
        Path path = fileFor(childKey);
        return withLock(path, () -> {
            ensureNewSessionAbsent(path, childKey);
            SessionState.SeededBuildResult seeded = SessionState.seeded(
                    childKey, title, metadata, seed, attachments, clock);
            SessionSnapshot finalSnapshot = seeded.state().snapshot();
            SessionSnapshot header = initialHeader(finalSnapshot);
            List<AttachmentRef> refs = refsOf(seeded.attachments());
            publishWithAttachments(path, seeded.attachments(), () -> {
                JsonObject.Builder entriesLine = JsonObject.builder()
                        .put("kind", "entries")
                        .put("snapshot", StoreRecordCodec.sessionSnapshotToJson(finalSnapshot))
                        .put("entries", toEntryArray(seeded.entries()));
                if (!refs.isEmpty()) {
                    entriesLine.put("attachments", toRefArray(refs));
                }
                writeLog(path, seeded.state(), List.of(
                        SessionStoreJson.sessionLine(header),
                        SessionStoreJson.toJson(entriesLine.build())));
            });
            return finalSnapshot;
        });
    }

    /** Atomically starts a new run or replays an already-bound idempotent operation. */
    @Override
    public CommitResult start(StartRunCommand command) {
        Objects.requireNonNull(command, "command");
        Path path = fileFor(command.sessionKey());
        return withLock(path, () -> {
            Log log = readLogForMutation(path, command.sessionKey());
            SessionState.StartDelta delta = log.state().start(command);
            if (delta.result().idempotentReplay()) {
                return delta.result();
            }
            String line = SessionStoreJson.runStartLine(
                    delta.result().session(),
                    delta.entries(),
                    delta.attachmentRefs(),
                    command.operationKey(),
                    command.requestFingerprint(),
                    delta.result().run(),
                    delta.result().checkpoint(),
                    delta.journalEvents());
            publishWithAttachments(
                    path, command.initialBatch().attachments(), () -> appendOrRewrite(path, log, line));
            return delta.result();
        });
    }

    /** Attempts to claim execution ownership and persists the incremented fencing generation. */
    @Override
    public Optional<ExecutionFence> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        Path path = fileFor(runKey.sessionKey());
        return withLock(path, () -> {
            Log log = readOptionalLogForMutation(path, runKey.sessionKey());
            if (log.state() == null) {
                return Optional.empty();
            }
            Optional<StoredRun> claimed = log.state().claim(runKey, ownerId, now, leaseUntil);
            if (claimed.isEmpty()) {
                return Optional.empty();
            }
            appendOrRewrite(path, log, SessionStoreJson.runLeaseLine("run-claim", claimed.get()));
            return Optional.of(claimed.get().fence());
        });
    }

    /**
     * Renews an active execution lease strictly matching owner and generation, returning
     * {@link RenewResult#cancelRequested} while extending {@code leaseUntil} under cancellation.
     */
    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        Path path = fileFor(runKey.sessionKey());
        return withLock(path, () -> {
            Log log = readOptionalLogForMutation(path, runKey.sessionKey());
            if (log.state() == null) {
                return RenewResult.fenceLost();
            }
            SessionState.RenewOutcome outcome = log.state().renew(runKey, fence, newLeaseUntil);
            if (!outcome.result().isOwned()) {
                return RenewResult.fenceLost();
            }
            appendOrRewrite(path, log, SessionStoreJson.runRenewLine(outcome.updatedRun()));
            return outcome.result();
        });
    }

    /**
     * Durably records a monotonic cancellation intent in one atomic {@code run-cancel} JSONL line
     * without mutating ownership or revision for live non-terminal leases.
     */
    @Override
    public CancelResult requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        Path path = fileFor(request.runKey().sessionKey());
        return withChildAdmissionLock(() -> withLock(path, () -> {
            Log log = readLogForMutation(path, request.runKey().sessionKey());
            SessionState.CancelDelta delta = log.state().requestCancel(request);
            if (delta.persisted()) {
                String line = SessionStoreJson.runCancelLine(
                        delta.snapshot(),
                        delta.run(),
                        delta.clearCheckpoint(),
                        delta.suspensions(),
                        delta.journalEvents());
                appendOrRewrite(path, log, line);
            }
            return delta.result();
        }));
    }

    /**
     * Batch-loads lightweight run status projections, grouping lookups by session so each JSONL
     * file is locked and replayed at most once.
     */
    @Override
    public Map<RunKey, RunStatus> findRunStatuses(Collection<RunKey> keys) {
        Objects.requireNonNull(keys, "keys");
        if (keys.isEmpty()) {
            return Map.of();
        }
        Map<SessionKey, List<RunKey>> bySession = new LinkedHashMap<>();
        for (RunKey key : keys) {
            Objects.requireNonNull(key, "runKey");
            bySession.computeIfAbsent(key.sessionKey(), ignored -> new ArrayList<>()).add(key);
        }
        Map<RunKey, RunStatus> statuses = new LinkedHashMap<>();
        for (Map.Entry<SessionKey, List<RunKey>> entry : bySession.entrySet()) {
            readSessionOrDefault(entry.getKey(), null, state -> {
                for (RunKey runKey : entry.getValue()) {
                    state.findRun(runKey.runId())
                            .ifPresent(run -> statuses.put(runKey, RunStatus.of(run)));
                }
                return null;
            });
        }
        return Map.copyOf(statuses);
    }

    /**
     * Summarizes effective run state counts and per-currency estimated costs in a single pass
     * over persisted session logs, avoiding repeated O(N^2) paged full replays.
     */
    @Override
    public RunStateSummary summarizeRunStates() {
        int[] counts = new int[3];
        Map<String, BigDecimal> costByCurrency = new TreeMap<>();
        forEachSession(state -> {
            for (StoredRun run : state.runs()) {
                RunState effective = run.effectiveState();
                if (effective == RunState.SUSPENDED || effective == RunState.PAUSED) {
                    counts[1]++;
                } else if (effective == RunState.OUTCOME_UNKNOWN) {
                    counts[2]++;
                } else if (!effective.isTerminal()) {
                    counts[0]++;
                }
                MoneyAmount estimated = run.accounting().estimatedCost();
                if (estimated != null && estimated.amount() != null) {
                    String currency = estimated.currency() == null || estimated.currency().isBlank()
                            ? "USD"
                            : estimated.currency().strip().toUpperCase(Locale.ROOT);
                    costByCurrency.merge(currency, estimated.amount(), BigDecimal::add);
                }
            }
        });
        return new RunStateSummary(counts[0], counts[1], counts[2], costByCurrency);
    }

    /** Executes and durably appends one atomic {@link RunCommit} transaction line. */
    @Override
    public CommitResult commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        Path path = fileFor(commit.runKey().sessionKey());
        return withLock(path, () -> {
            Log log = readLogForMutation(path, commit.runKey().sessionKey());
            SessionState.CommitDelta delta = log.state().commit(commit);
            if (delta.result().idempotentReplay()) {
                return delta.result();
            }
            // Embed consumed durable commands directly inside the single run-commit JSONL line
            // so crash tail truncation can never split a commit from its command consumption.
            String line = SessionStoreJson.runCommitLine(
                    delta.result().session(),
                    delta.entries(),
                    delta.attachmentRefs(),
                    delta.result().run(),
                    delta.result().checkpoint(),
                    delta.clearCheckpoint(),
                    delta.intents(),
                    delta.suspensions(),
                    delta.journalEvents(),
                    delta.resolutionOperationKey(),
                    delta.resolutionFingerprint(),
                    delta.consumedCommandIds(),
                    delta.result().run().updatedAt());
            publishWithAttachments(path, attachmentsOf(commit), () -> appendOrRewrite(path, log, line));
            return delta.result();
        });
    }

    /** Finds one durable run record by full tenant-scoped run identity. */
    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrDefault(runKey.sessionKey(), Optional.empty(),
                state -> state.findRun(runKey.runId()));
    }

    /** Looks up a persisted start-operation binding scoped to {@code sessionKey}. */
    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        Objects.requireNonNull(operationKey, "operationKey");
        return readSessionOrDefault(sessionKey, Optional.empty(),
                state -> state.findOperation(operationKey)
                        .map(op -> new StoredOperation(
                                operationKey, op.requestFingerprint(), op.runId())));
    }

    /** Lists durable runs belonging to one session in deterministic creation order. */
    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        return readSessionOrDefault(sessionKey, List.of(), SessionState::listRuns);
    }

    /** Lists child runs spawned by {@code parentRun} in deterministic creation order. */
    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        Objects.requireNonNull(parentRun, "parentRun");
        SessionKey parentKey = parentRun.sessionKey();
        List<StoredRun> matches = new ArrayList<>();
        forEachSession(state -> {
            if (!matchesTenantUser(state, parentKey)) {
                return;
            }
            for (StoredRun run : state.runs()) {
                if (parentKey.sessionId().equals(run.parentSessionId())
                        && parentRun.runId().equals(run.parentRunId())) {
                    matches.add(run);
                }
            }
        });
        matches.sort(Comparator.comparing(StoredRun::createdAt).thenComparing(StoredRun::runId));
        return List.copyOf(matches);
    }

    /** Finds the latest durable checkpoint for {@code runKey}, if any. */
    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrDefault(runKey.sessionKey(), Optional.empty(),
                state -> state.findCheckpoint(runKey.runId()));
    }

    /** Lists frozen tool intents for one batch in original call order. */
    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return readSessionOrDefault(runKey.sessionKey(), List.of(),
                state -> state.findIntents(runKey.runId(), batchId));
    }

    /** Lists all tool intents persisted for {@code runKey}. */
    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrDefault(runKey.sessionKey(), List.of(),
                state -> state.findAllIntents(runKey.runId()));
    }

    /** Scans recoverable runs ordered deterministically by composite {@link RecoveryCursor}. */
    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        return scanSorted(limit, state -> state.findRecoverable(now, after),
                Comparator.comparing(RecoveryCursor::of));
    }

    /**
     * Atomically admits a child run under the dedicated cross-process admission lock, keeping lock
     * order strictly {@code child-admission.lock -> stripe-XX.lock}.
     */
    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        return withChildAdmissionLock(() -> {
            SessionKey childKey = admission.childKey();
            Path childPath = fileFor(childKey);
            if (Files.exists(childPath)) {
                SessionState existing = withLock(childPath, () -> readLog(childPath).state());
                if (existing != null) {
                    Optional<SessionState.OperationBinding> binding =
                            existing.findOperation(admission.operationKey());
                    if (binding.isPresent()
                            && binding.get().requestFingerprint().equals(admission.requestFingerprint())) {
                        return Optional.of(existing.replayResult(binding.get().runId()));
                    }
                    throw new SessionConflictException(
                            childKey.sessionId(), 0L, existing.snapshot().version());
                }
                throw new SessionConflictException(childKey.sessionId(), 0L, 0L);
            }
            StoredRun parentRun = readSessionOrDefault(admission.parentKey(), null,
                    state -> state.findRun(admission.parentRunId()).orElse(null));
            RunTransitionRules.verifyParentForChildAdmission(parentRun, clock.instant());
            if (countActiveChildren(admission.parentKey(), admission.parentRunId())
                    >= admission.maxConcurrentChildren()) {
                return Optional.empty();
            }
            SessionState.ChildBuildResult built = SessionState.fromChildAdmission(admission, clock);
            SessionSnapshot finalSnapshot = built.state().snapshot();
            SessionSnapshot header = initialHeader(finalSnapshot);
            List<AttachmentRef> refs = refsOf(admission.initialBatch().attachments());
            return withLock(childPath, () -> {
                publishWithAttachments(childPath, admission.initialBatch().attachments(), () -> {
                    String startLine = SessionStoreJson.runStartLine(
                            finalSnapshot,
                            built.entries(),
                            refs,
                            admission.operationKey(),
                            admission.requestFingerprint(),
                            admission.initialRun(),
                            admission.initialCheckpoint(),
                            built.journalEvents());
                    writeLog(childPath, built.state(),
                            List.of(SessionStoreJson.sessionLine(header), startLine));
                });
                return Optional.of(new CommitResult(
                        finalSnapshot,
                        admission.initialRun(),
                        admission.initialCheckpoint(),
                        built.state().highWatermark(admission.initialRun().runId()),
                        built.journalEvents(),
                        false));
            });
        });
    }

    /** Finds the run's currently open ({@code OPEN} or {@code READY}) suspension batch, if any. */
    @Override
    public Optional<SuspensionBatch> findOpen(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrDefault(runKey.sessionKey(), Optional.empty(),
                state -> state.findOpenSuspension(runKey.runId()));
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return readSessionOrDefault(runKey.sessionKey(), Optional.empty(),
                state -> state.findBatch(runKey.runId(), batchId));
    }

    /** Atomically records one submission or expiry against {@code batchId}. */
    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Path path = fileFor(runKey.sessionKey());
        return withLock(path, () -> {
            Log log = readLogForMutation(path, runKey.sessionKey());
            SuspensionSubmitResult result = log.state().submit(runKey, batchId, submission, now);
            if (!result.idempotentReplay()) {
                appendOrRewrite(path, log, SessionStoreJson.suspensionSubmitLine(result.batch()));
            }
            return result;
        });
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch and appends a durable record. */
    @Override
    public Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(now, "now");
        Path path = fileFor(runKey.sessionKey());
        return withLock(path, () -> {
            Log log = readOptionalLogForMutation(path, runKey.sessionKey());
            if (log.state() == null) {
                return Optional.empty();
            }
            Optional<SuspensionBatch> cancelled = log.state().cancelOpen(runKey, actor, reason, now);
            if (cancelled.isPresent()) {
                appendOrRewrite(path, log, SessionStoreJson.suspensionCancelLine(cancelled.get()));
            }
            return cancelled;
        });
    }

    /** Scans expired pending suspension items ordered deterministically by {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(now, "now");
        return scanSorted(limit, state -> state.findDue(now, after),
                Comparator.comparing(DueSuspensionCursor::of));
    }

    /**
     * Scans pending items of {@code kind} inside {@code OPEN} batches across session logs ordered
     * by {@link DueSuspensionCursor}.
     */
    @Override
    public List<DueSuspension> findOpenByKind(
            SuspensionKind kind, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(kind, "kind");
        return scanSorted(limit, state -> state.findOpenByKind(kind, after),
                Comparator.comparing(DueSuspensionCursor::of));
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        Path path = fileFor(command.runKey().sessionKey());
        return withLock(path, () -> {
            Log log = readLogForMutation(path, command.runKey().sessionKey());
            RunCommandAck ack = log.state().enqueueCommand(command);
            if (!ack.duplicate()) {
                appendOrRewrite(path, log, SessionStoreJson.runCommandLine(ack.command()));
            }
            return ack;
        });
    }

    /** Lists unconsumed commands for {@code runKey} in deterministic creation order. */
    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrElseGet(
                runKey.sessionKey(),
                () -> {
                    if (limit < 0) {
                        throw JaException.invalidArgument("limit cannot be negative");
                    }
                    return List.of();
                },
                state -> state.pollPendingCommands(runKey, kind, limit));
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
        Path path = fileFor(runKey.sessionKey());
        withLock(path, () -> {
            Log log = readLogForMutation(path, runKey.sessionKey());
            List<RunCommand> updated = log.state().markCommandsConsumed(runKey, fence, commandIds, now);
            if (!updated.isEmpty()) {
                List<String> updatedIds = updated.stream().map(RunCommand::commandId).toList();
                appendOrRewrite(
                        path,
                        log,
                        SessionStoreJson.runCommandsConsumedLine(
                                runKey.runId(), updatedIds, updated.getFirst().consumedAt()));
            }
            return null;
        });
    }

    /** Reads up to {@code limit} milestone journal events strictly after {@code afterCursor}. */
    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrElseGet(
                runKey.sessionKey(),
                () -> {
                    if (afterCursor < 0L || limit < 0) {
                        throw JaException.invalidArgument("afterCursor and limit cannot be negative");
                    }
                    return List.of();
                },
                state -> state.readJournalAfter(runKey.runId(), afterCursor, limit));
    }

    /** Returns the highest committed journal cursor for {@code runKey}, or {@code 0L} when absent. */
    @Override
    public long highWatermark(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return readSessionOrDefault(runKey.sessionKey(), 0L,
                state -> state.highWatermark(runKey.runId()));
    }

    /** Returns the latest persisted {@link StoredRun} snapshot for reconnect reconciliation. */
    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return findRun(runKey);
    }

    /** Lists sessions within one tenant/user partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        String normalizedTenant = normalize(tenantId, SessionKey.DEFAULT_TENANT);
        String normalizedUser = normalize(userId, SessionKey.DEFAULT_USER);
        return listSessionsMatching(limit, offset, item ->
                item.key().tenantId().equals(normalizedTenant)
                        && item.key().userId().equals(normalizedUser));
    }

    /** Lists all sessions across every partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        return listSessionsMatching(limit, offset, ignored -> true);
    }

    /** Marks an idle session archived at {@code now} and persists the header update. */
    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        Path path = fileFor(key);
        return withLock(path, () -> {
            Log log = readLogForMutation(path, key);
            SessionSnapshot before = log.state().snapshot();
            SessionSnapshot after = log.state().archive(now);
            if (!before.equals(after)) {
                appendOrRewrite(path, log, SessionStoreJson.snapshotLine(after));
            }
            return after;
        });
    }

    /** Permanently deletes an idle or archived session and all dependent files. */
    @Override
    public void purge(SessionKey key) {
        delete(key);
    }

    /**
     * Safely purges up to {@code batchSize} sessions archived strictly before {@code cutoff},
     * skipping sessions with non-terminal runs, open suspensions, {@code OUTCOME_UNKNOWN} intents,
     * or non-terminal/unarchived child references under {@code .child-admission -> sessionFile}.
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
        List<SessionSnapshot> candidates = new ArrayList<>();
        Set<SessionKey> protectedParents = new HashSet<>();
        forEachSession(state -> {
            SessionSnapshot snap = state.snapshot();
            if (snap.archivedAt() != null && snap.archivedAt().isBefore(cutoff)) {
                candidates.add(snap);
            }
            state.collectProtectedParentKeys(protectedParents, cutoff);
        });
        if (candidates.isEmpty()) {
            return RetentionBatchResult.EMPTY;
        }
        candidates.sort(ARCHIVED_ORDER);
        int inspected = 0;
        int purged = 0;
        int skipped = 0;
        for (SessionSnapshot candidate : candidates) {
            if (purged >= batchSize) {
                break;
            }
            inspected++;
            SessionKey candidateKey = candidate.key();
            if (protectedParents.contains(candidateKey)) {
                skipped++;
                continue;
            }
            boolean removed = withChildAdmissionLock(() -> {
                if (hasProtectedChild(candidateKey, cutoff)) {
                    return false;
                }
                Path path = fileFor(candidateKey);
                return withLock(path, () -> {
                    try {
                        if (!Files.exists(path)) {
                            return false;
                        }
                        SessionState state = readLog(path).state();
                        if (state == null) {
                            return false;
                        }
                        verifyHeaderKey(state, candidateKey, path);
                        if (!state.isEligibleForRetentionPurge(cutoff)) {
                            return false;
                        }
                        Files.deleteIfExists(path);
                        removeSessionArtifacts(path);
                        return true;
                    } catch (IOException error) {
                        logCache.remove(path);
                        throw new SessionStorageException("Cannot purge session file: " + path, error);
                    }
                });
            });
            if (removed) {
                purged++;
            } else {
                skipped++;
            }
        }
        return new RetentionBatchResult(inspected, purged, skipped);
    }

    private <T> T readSessionOrDefault(
            SessionKey key, T defaultValue, Function<SessionState, T> reader) {
        return readSessionOrElseGet(key, () -> defaultValue, reader);
    }

    private <T> T readSessionOrElseGet(
            SessionKey key, Supplier<T> whenAbsent, Function<SessionState, T> reader) {
        Objects.requireNonNull(key, "key");
        Path path = fileFor(key);
        return withLock(path, () -> {
            SessionState state = readLog(path).state();
            if (state == null) {
                return whenAbsent.get();
            }
            verifyHeaderKey(state, key, path);
            return reader.apply(state);
        });
    }

    private void forEachSession(Consumer<SessionState> consumer) {
        for (Path path : sessionFiles()) {
            withLock(path, () -> {
                SessionState state = readVerifiedState(path);
                if (state != null) {
                    consumer.accept(state);
                }
                return null;
            });
        }
    }

    private <T> List<T> scanSorted(
            int limit, Function<SessionState, List<T>> collector, Comparator<T> comparator) {
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<T> items = new ArrayList<>();
        forEachSession(state -> items.addAll(collector.apply(state)));
        items.sort(comparator);
        return items.size() > limit ? List.copyOf(items.subList(0, limit)) : List.copyOf(items);
    }

    private List<SessionSnapshot> listSessionsMatching(
            int limit, int offset, Predicate<SessionSnapshot> filter) {
        if (limit < 0 || offset < 0) {
            throw JaException.invalidArgument("limit and offset cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<SessionSnapshot> matches = new ArrayList<>();
        forEachSession(state -> {
            SessionSnapshot item = state.snapshot();
            if (filter.test(item)) {
                matches.add(item);
            }
        });
        return matches.stream().sorted(SESSION_ORDER).skip(offset).limit(limit).toList();
    }

    private boolean hasProtectedChild(SessionKey parentKey, Instant cutoff) {
        Set<SessionKey> protectedParents = new HashSet<>();
        for (Path path : sessionFiles()) {
            boolean found = withLock(path, () -> {
                SessionState state = readVerifiedState(path);
                if (state == null || !matchesTenantUser(state, parentKey)) {
                    return false;
                }
                state.collectProtectedParentKeys(protectedParents, cutoff);
                return protectedParents.contains(parentKey);
            });
            if (found) {
                return true;
            }
        }
        return false;
    }

    private int countActiveChildren(SessionKey parentKey, String parentRunId) {
        int[] count = {0};
        forEachSession(state -> {
            if (!matchesTenantUser(state, parentKey)) {
                return;
            }
            for (StoredRun run : state.runs()) {
                if (parentKey.sessionId().equals(run.parentSessionId())
                        && parentRunId.equals(run.parentRunId())
                        && ChildRunAdmission.isAdmissionActive(run.state())) {
                    count[0]++;
                }
            }
        });
        return count[0];
    }

    private static boolean matchesTenantUser(SessionState state, SessionKey key) {
        SessionKey snapshotKey = state.snapshot().key();
        return snapshotKey.tenantId().equals(key.tenantId())
                && snapshotKey.userId().equals(key.userId());
    }

    private void ensureNewSessionAbsent(Path path, SessionKey key) {
        if (!Files.exists(path)) {
            return;
        }
        SessionState existing = readLog(path).state();
        if (existing != null && !existing.snapshot().key().equals(key)) {
            throw identityMismatch(path, key, existing.snapshot().key());
        }
        long actualVersion = existing == null ? 0L : existing.snapshot().version();
        throw new SessionConflictException(key.sessionId(), 0L, actualVersion);
    }

    private static SessionSnapshot initialHeader(SessionSnapshot finalSnapshot) {
        return new SessionSnapshot(
                finalSnapshot.key(),
                0L,
                null,
                null,
                finalSnapshot.title(),
                finalSnapshot.metadata(),
                finalSnapshot.createdAt(),
                finalSnapshot.createdAt(),
                null);
    }

    private void removeSessionArtifacts(Path path) {
        logCache.remove(path);
        deleteDirectoryRecursively(attachmentDirectory(path));
        cleanupOrphanedLogTemps(path);
    }

    /**
     * Replays all non-blank log lines into a {@link SessionState}, reusing the in-memory cache
     * whenever authoritative in {@link LockMode#IN_PROCESS} or whenever {@code (fileSize,
     * lastModifiedTime, fileKey)} (plus a tail-bytes check within the racy-mtime window) still
     * matches in {@link LockMode#CROSS_PROCESS}.
     *
     * <p>A trailing line failing JSON syntax parsing after a valid header is treated as a
     * truncated crash tail and marked {@code requiresRewrite} so the next mutation heals the
     * file via full atomic rewrite. Corrupt headers, mid-file corruption, and invalid domain
     * transitions always fail fast with {@link SessionStorageException}.
     */
    private Log readLog(Path path) {
        if (lockMode == LockMode.IN_PROCESS) {
            CachedLog hit = logCache.get(path);
            if (hit != null) {
                return new Log(hit.state, hit.lines, hit.requiresRewrite);
            }
        }
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(path, BasicFileAttributes.class);
        } catch (NoSuchFileException missing) {
            logCache.remove(path);
            return Log.empty();
        } catch (IOException error) {
            logCache.remove(path);
            throw new SessionStorageException("Cannot stat session file: " + path, error);
        }
        CachedLog hit = logCache.get(path);
        if (hit != null
                && hit.fileSize == attrs.size()
                && hit.lastModifiedTime.equals(attrs.lastModifiedTime())
                && Objects.equals(hit.fileKey, attrs.fileKey())
                && (!isRacyMtime(attrs.lastModifiedTime())
                        || tailMatches(path, attrs.size(), hit.tail))) {
            return new Log(hit.state, hit.lines, hit.requiresRewrite);
        }
        try {
            byte[] raw = Files.readAllBytes(path);
            boolean missingTrailingNewline = raw.length > 0 && raw[raw.length - 1] != '\n';
            List<String> nonBlank = readNonBlankLines(new String(raw, StandardCharsets.UTF_8));
            List<String> validLines = new ArrayList<>(nonBlank.size());
            SessionState state = null;
            boolean tailCorrupted = false;
            for (int index = 0; index < nonBlank.size(); index++) {
                String line = nonBlank.get(index);
                JsonObject object;
                try {
                    object = SessionStoreJson.parseLine(line);
                } catch (JaException parseError) {
                    if (index == nonBlank.size() - 1 && state != null) {
                        LOGGER.warn("Truncating corrupt trailing JSONL line {} in {}", index + 1, path);
                        tailCorrupted = true;
                        break;
                    }
                    throw parseError;
                }
                state = replayLine(state, object, path, clock);
                validLines.add(line);
            }
            boolean requiresRewrite = tailCorrupted || missingTrailingNewline;
            if (state != null) {
                logCache.put(
                        path,
                        new CachedLog(
                                state,
                                validLines,
                                attrs.size(),
                                attrs.lastModifiedTime(),
                                attrs.fileKey(),
                                tailOf(raw),
                                requiresRewrite));
            } else {
                logCache.remove(path);
            }
            return new Log(state, validLines, requiresRewrite);
        } catch (IOException error) {
            logCache.remove(path);
            throw new SessionStorageException("Cannot read session file: " + path, error);
        } catch (RuntimeException error) {
            logCache.remove(path);
            if (error instanceof SessionStorageException storageException) {
                throw storageException;
            }
            throw new SessionStorageException("Cannot replay session file: " + path, error);
        }
    }

    /** Returns whether {@code lastModifiedTime} falls inside the NTFS coarse-timestamp window. */
    private static boolean isRacyMtime(FileTime lastModifiedTime) {
        return Math.abs(System.currentTimeMillis() - lastModifiedTime.toMillis())
                < RACY_MTIME_WINDOW_MS;
    }

    /** Captures the trailing non-blank line bytes (including line terminators) for racy-mtime checks. */
    private static TailSnapshot tailOf(byte[] raw) {
        int end = raw.length;
        while (end > 0 && (raw[end - 1] == '\n' || raw[end - 1] == '\r')) {
            end--;
        }
        int start = end;
        while (start > 0 && raw[start - 1] != '\n' && raw[start - 1] != '\r') {
            start--;
        }
        int length = raw.length - start;
        if (length == 0 || length > MAX_TAIL_CHECK_BYTES) {
            return TailSnapshot.UNKNOWN;
        }
        return new TailSnapshot(new String(raw, start, length, StandardCharsets.UTF_8), length);
    }

    /** Reads and compares only the tail line bytes when a cached file hits the racy-mtime window. */
    private static boolean tailMatches(Path path, long fileSize, TailSnapshot expected) {
        if (expected == null || expected.text() == null || expected.byteLength() <= 0) {
            return false;
        }
        if (fileSize < expected.byteLength()) {
            return false;
        }
        long offset = fileSize - expected.byteLength();
        ByteBuffer buffer = ByteBuffer.allocate(expected.byteLength());
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            channel.position(offset);
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer);
                if (read < 0) {
                    return false;
                }
            }
        } catch (IOException error) {
            return false;
        }
        String actual = new String(buffer.array(), StandardCharsets.UTF_8);
        return expected.text().equals(actual);
    }

    private static List<String> readNonBlankLines(String text) {
        List<String> nonBlank = new ArrayList<>();
        int length = text.length();
        int start = 0;
        for (int index = 0; index < length; index++) {
            char ch = text.charAt(index);
            if (ch == '\n' || ch == '\r') {
                if (index > start) {
                    addIfNotBlank(nonBlank, text, start, index);
                }
                if (ch == '\r' && index + 1 < length && text.charAt(index + 1) == '\n') {
                    index++;
                }
                start = index + 1;
            }
        }
        if (start < length) {
            addIfNotBlank(nonBlank, text, start, length);
        }
        return nonBlank;
    }

    private static void addIfNotBlank(List<String> target, String text, int start, int end) {
        for (int index = start; index < end; index++) {
            if (!Character.isWhitespace(text.charAt(index))) {
                target.add(text.substring(start, end));
                return;
            }
        }
    }

    private static SessionState replayLine(
            SessionState state, JsonObject object, Path path, Clock clock) {
        String kind = SessionStoreJson.requiredString(object, "kind");
        if ("session".equals(kind)) {
            if (state != null) {
                throw JaException.protocolError("Duplicate session header in " + path);
            }
            return new SessionState(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")), clock);
        }
        SessionState current = requireReplayState(state, path);
        switch (kind) {
            case "snapshot" ->
                    current.replaySnapshot(StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")));
            case "entries" -> current.replayEntries(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                    SessionStoreJson.optionalEntries(object),
                    SessionStoreJson.optionalAttachments(object));
            case "run-start" -> current.replayRunStart(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                    SessionStoreJson.optionalEntries(object),
                    SessionStoreJson.optionalAttachments(object),
                    SessionStoreJson.requiredString(object, "operationKey"),
                    SessionStoreJson.requiredString(object, "requestFingerprint"),
                    StoreRecordCodec.runFromJson(object.get("run")),
                    StoreRecordCodec.runCheckpointFromJson(object.get("checkpoint")),
                    SessionStoreJson.optionalJournalEvents(object));
            case "run-claim" -> current.replayRunLease(StoreRecordCodec.runFromJson(object.get("run")));
            case "run-renew" -> replayRunRenew(current, object, path);
            case "run-commit" -> replayRunCommit(current, object);
            case "suspension-submit", "suspension-cancel" ->
                    current.replaySuspensionSubmit(StoreRecordCodec.suspensionBatchFromJson(object.get("suspension")));
            case "run-cancel" -> current.replayRunCancel(
                    StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                    StoreRecordCodec.runFromJson(object.get("run")),
                    SessionStoreJson.optionalBoolean(object, "clearCheckpoint"),
                    SessionStoreJson.optionalSuspensions(object),
                    SessionStoreJson.optionalJournalEvents(object));
            case "run-command" -> current.replayRunCommand(SessionStoreJson.decodeRunCommand(object));
            case "run-command-consumed" -> current.replayCommandsConsumed(
                    SessionStoreJson.requiredString(object, "runId"),
                    SessionStoreJson.requiredStringList(object, "commandIds"),
                    Instant.ofEpochMilli(SessionStoreJson.requiredLong(object, "consumedAtMs")));
            default -> throw JaException.protocolError("Unknown JSONL record kind: " + kind);
        }
        return current;
    }

    private static void replayRunRenew(SessionState current, JsonObject object, Path path) {
        JsonValue fullRun = object.get("run");
        if (fullRun != null && !(fullRun instanceof JsonNull)) {
            current.replayRunLease(StoreRecordCodec.runFromJson(fullRun));
            return;
        }
        String runId = SessionStoreJson.requiredString(object, "runId");
        StoredRun existing = current.findRun(runId)
                .orElseThrow(() -> JaException.protocolError(
                        "Unknown run '" + runId + "' in run-renew record of " + path));
        JsonValue fenceValue = object.get("fence");
        ExecutionFence fence = (fenceValue == null || fenceValue instanceof JsonNull)
                ? null
                : StoreRecordCodec.executionFenceFromJson(fenceValue);
        Instant updatedAt = Instant.parse(SessionStoreJson.requiredString(object, "updatedAt"));
        current.replayRunLease(new StoredRun(
                existing.key(), existing.state(), existing.phase(), existing.revision(), fence,
                existing.firstEntryId(), existing.finalEntryId(), existing.profile(),
                existing.accounting(), existing.outputContractId(),
                existing.outputContractFingerprint(), existing.parentSessionId(),
                existing.parentRunId(), existing.subrunDepth(), existing.errorCode(),
                existing.errorMessage(), existing.terminalResultJson(), existing.createdAt(),
                updatedAt, existing.completedAt(), existing.cancellation()));
    }

    private static void replayRunCommit(SessionState current, JsonObject object) {
        JsonValue checkpointValue = object.get("checkpoint");
        RunCheckpoint checkpoint = (checkpointValue == null || checkpointValue instanceof JsonNull)
                ? null
                : StoreRecordCodec.runCheckpointFromJson(checkpointValue);
        StoredRun loggedRun = StoreRecordCodec.runFromJson(object.get("run"));
        current.replayRunCommit(
                StoreRecordCodec.sessionSnapshotFromJson(object.get("snapshot")),
                SessionStoreJson.optionalEntries(object),
                SessionStoreJson.optionalAttachments(object),
                loggedRun,
                checkpoint,
                SessionStoreJson.optionalBoolean(object, "clearCheckpoint"),
                SessionStoreJson.optionalIntents(object),
                SessionStoreJson.optionalSuspensions(object),
                SessionStoreJson.optionalJournalEvents(object),
                SessionStoreJson.optionalString(object, "resolutionOperationKey"),
                SessionStoreJson.optionalString(object, "resolutionFingerprint"));
        List<String> consumedCommandIds = SessionStoreJson.optionalStringList(object, "consumedCommandIds");
        if (!consumedCommandIds.isEmpty()) {
            long consumedAtMs = SessionStoreJson.requiredLong(object, "consumedAtMs");
            current.replayCommandsConsumed(
                    loggedRun.runId(), consumedCommandIds, Instant.ofEpochMilli(consumedAtMs));
        }
    }

    private SessionState readVerifiedState(Path path) {
        SessionState state = readLog(path).state();
        if (state == null) {
            return null;
        }
        if (!fileFor(state.snapshot().key()).equals(path)) {
            throw new SessionStorageException(
                    "Session file name does not match stored header identity: " + path, null);
        }
        return state;
    }

    private static List<StoredAttachment> attachmentsOf(RunCommit commit) {
        EntryBatch batch = switch (commit) {
            case RunCommit.CommitModelResponse c -> c.entries();
            case RunCommit.PrepareToolBatch c -> c.entries();
            case RunCommit.CommitToolBatch c -> c.toolResultsBatch();
            case RunCommit.CommitCompaction c -> c.compactionEntry();
            case RunCommit.FinishRun c -> c.finalBatch();
            case RunCommit.AdvancePhase ignored -> null;
            case RunCommit.RecordToolIntentRunning ignored -> null;
            case RunCommit.CommitToolIntentResult ignored -> null;
            case RunCommit.ResolveUnknownOutcome ignored -> null;
            case RunCommit.PauseRun ignored -> null;
            case RunCommit.ReplaceSuspension ignored -> null;
            default -> null;
        };
        return batch == null ? List.of() : batch.attachments();
    }

    private static JsonArray toEntryArray(List<SessionEntry> entries) {
        return JsonArray.of(entries.stream()
                .map(entry -> (JsonValue) StoreRecordCodec.sessionEntryToJson(entry))
                .toList());
    }

    private static JsonArray toRefArray(List<AttachmentRef> refs) {
        return JsonArray.of(refs.stream()
                .map(ref -> (JsonValue) StoreRecordCodec.attachmentRefToJson(ref))
                .toList());
    }

    private static SessionState requireReplayState(SessionState state, Path path) {
        if (state == null) {
            throw JaException.protocolError("Missing session header in " + path);
        }
        return state;
    }

    private Log readRequiredLog(Path path, SessionKey key) {
        Log log = readLog(path);
        if (log.state() == null) {
            throw new SessionNotFoundException(key.sessionId());
        }
        verifyHeaderKey(log.state(), key, path);
        return log;
    }

    /**
     * Loads a required session log and evicts its cache entry before in-place state mutation so
     * any subsequent validation, persistence, or fatal error can never expose phantom state.
     */
    private Log readLogForMutation(Path path, SessionKey key) {
        Log log = readRequiredLog(path, key);
        logCache.remove(path);
        return log;
    }

    /**
     * Loads an optional session log and evicts its cache entry before in-place state mutation so
     * any subsequent validation, persistence, or fatal error can never expose phantom state.
     */
    private Log readOptionalLogForMutation(Path path, SessionKey key) {
        Log log = readLog(path);
        if (log.state() == null) {
            return log;
        }
        verifyHeaderKey(log.state(), key, path);
        logCache.remove(path);
        return log;
    }

    private static void verifyHeaderKey(SessionState state, SessionKey key, Path path) {
        SessionKey stored = state.snapshot().key();
        if (!stored.equals(key)) {
            throw identityMismatch(path, key, stored);
        }
    }

    private static SessionStorageException identityMismatch(
            Path path, SessionKey expected, SessionKey actual) {
        return new SessionStorageException(
                "Session header identity mismatch in " + path + " (expected "
                        + expected.tenantId() + "/" + expected.userId() + "/" + expected.sessionId()
                        + " but stored " + actual.tenantId() + "/" + actual.userId() + "/"
                        + actual.sessionId() + ")",
                null);
    }

    private static List<AttachmentRef> refsOf(List<StoredAttachment> attachments) {
        return attachments == null || attachments.isEmpty()
                ? List.of()
                : attachments.stream().map(StoredAttachment::reference).toList();
    }

    private void cleanupExistingSessionTemps() {
        try {
            for (Path path : sessionFiles()) {
                withLock(path, () -> {
                    cleanupOrphanedLogTemps(path);
                    cleanupAttachmentTemps(attachmentDirectory(path));
                    return null;
                });
            }
        } catch (RuntimeException error) {
            LOGGER.warn("Failed to clean orphaned temp files under {}", directory, error);
        }
    }

    private static String requireSafeAttachmentId(String attachmentId) {
        if (attachmentId == null || attachmentId.isBlank()) {
            throw JaException.invalidArgument("attachmentId cannot be null or blank");
        }
        if (attachmentId.length() > 256) {
            throw JaException.invalidArgument("attachmentId exceeds maximum length of 256");
        }
        if (attachmentId.equals(".") || attachmentId.equals("..") || attachmentId.contains("..")) {
            throw JaException.invalidArgument("attachmentId contains an unsafe path segment");
        }
        for (int index = 0; index < attachmentId.length(); index++) {
            char character = attachmentId.charAt(index);
            if (character == '/' || character == '\\' || character == '\u0000'
                    || Character.isISOControl(character)) {
                throw JaException.invalidArgument("attachmentId contains an unsafe character");
            }
        }
        return attachmentId;
    }

    /** Writes attachments before log publication, restoring {@code .bak} copies if publish fails pre-rename. */
    private void publishWithAttachments(
            Path path, List<StoredAttachment> attachments, Runnable logPublisher) {
        AttachmentWrite written;
        try {
            written = writeAttachments(path, attachments);
        } catch (RuntimeException error) {
            logCache.remove(path);
            throw error;
        }
        try {
            logPublisher.run();
            cleanupAttachmentBackups(written);
        } catch (RuntimeException error) {
            logCache.remove(path);
            rollbackAttachments(written, error);
            throw error;
        }
    }

    private AttachmentWrite writeAttachments(Path sessionPath, List<StoredAttachment> attachments) {
        if (attachments == null || attachments.isEmpty()) {
            return AttachmentWrite.none();
        }
        for (StoredAttachment attachment : attachments) {
            requireSafeAttachmentId(attachment.reference().attachmentId());
        }
        Path attachmentDir = attachmentDirectory(sessionPath);
        boolean directoryExisted = Files.exists(attachmentDir);
        List<Path> createdFiles = new ArrayList<>();
        Map<Path, Path> overwrittenBackups = new LinkedHashMap<>();
        try {
            if (!directoryExisted) {
                Files.createDirectories(attachmentDir);
            } else if (!Files.isDirectory(attachmentDir)) {
                throw new SessionStorageException(
                        "Attachment path is not a directory: " + attachmentDir, null);
            }
            cleanupAttachmentTemps(attachmentDir);
            for (StoredAttachment attachment : attachments) {
                String attachmentId = requireSafeAttachmentId(attachment.reference().attachmentId());
                Path target = attachmentFile(sessionPath, attachmentId);
                boolean existed = Files.exists(target);
                if (existed && !overwrittenBackups.containsKey(target)) {
                    Path backup = Files.createTempFile(attachmentDir, "att-", ".bak");
                    Files.copy(target, backup, StandardCopyOption.REPLACE_EXISTING);
                    overwrittenBackups.put(target, backup);
                }
                Path temporary = null;
                try {
                    temporary = Files.createTempFile(attachmentDir, "att-", ".tmp");
                    writeBytes(temporary, attachment.content());
                    moveAtomically(temporary, target);
                } finally {
                    LocalAtomicFiles.deleteQuietly(temporary, "temporary attachment file");
                }
                if (!existed) {
                    createdFiles.add(target);
                }
            }
            return new AttachmentWrite(
                    attachmentDir, !directoryExisted, List.copyOf(createdFiles), Map.copyOf(overwrittenBackups));
        } catch (IOException error) {
            rollbackAttachments(
                    new AttachmentWrite(
                            attachmentDir, !directoryExisted, List.copyOf(createdFiles), Map.copyOf(overwrittenBackups)),
                    error);
            throw new SessionStorageException(
                    "Cannot write attachment payload for session file: " + sessionPath, error);
        } catch (RuntimeException error) {
            rollbackAttachments(
                    new AttachmentWrite(
                            attachmentDir, !directoryExisted, List.copyOf(createdFiles), Map.copyOf(overwrittenBackups)),
                    error);
            throw error;
        }
    }

    /** Removes backup copies after the JSONL log rename publishes the new attachment state. */
    private static void cleanupAttachmentBackups(AttachmentWrite written) {
        if (written == null || written.overwrittenBackups().isEmpty()) {
            return;
        }
        for (Path backup : written.overwrittenBackups().values()) {
            LocalAtomicFiles.deleteQuietly(backup, "attachment backup file");
        }
    }

    /** Removes newly written attachments and restores overwritten backups when failure precedes log rename. */
    private void rollbackAttachments(AttachmentWrite written, Exception failure) {
        if (written == null || written.directory() == null || LocalAtomicFiles.causedByPostRenameFailure(failure)) {
            cleanupAttachmentBackups(written);
            return;
        }
        for (Map.Entry<Path, Path> entry : written.overwrittenBackups().entrySet()) {
            try {
                moveAtomically(entry.getValue(), entry.getKey());
            } catch (IOException restoreError) {
                LOGGER.warn("Failed to restore overwritten attachment file {}", entry.getKey(), restoreError);
                LocalAtomicFiles.deleteQuietly(entry.getValue(), "failed attachment backup restore");
            }
        }
        for (Path file : written.createdFiles()) {
            LocalAtomicFiles.deleteQuietly(file, "rollback attachment file");
        }
        if (written.directoryCreated()) {
            LocalAtomicFiles.deleteQuietly(written.directory(), "rollback attachment directory");
        }
    }

    private static void cleanupAttachmentTemps(Path attachmentDir) {
        LocalAtomicFiles.cleanupMatchingFiles(
                attachmentDir, name -> name.endsWith(".tmp"), "orphan attachment temp");
    }

    private void cleanupOrphanedLogTemps(Path sessionPath) {
        String prefix = requiredFileName(sessionPath);
        LocalAtomicFiles.cleanupMatchingFiles(
                directory, name -> name.startsWith(prefix) && name.endsWith(".tmp"), "orphan session temp file");
    }

    private Path attachmentDirectory(Path sessionPath) {
        String fileName = requiredFileName(sessionPath);
        String base = fileName.endsWith(FILE_SUFFIX)
                ? fileName.substring(0, fileName.length() - FILE_SUFFIX.length())
                : fileName;
        Path result = directory.resolve(base + ATTACHMENT_SUFFIX).normalize();
        if (!result.startsWith(directory)) {
            throw new SessionStorageException("Unsafe attachment directory resolution", null);
        }
        return result;
    }

    private Path attachmentFile(Path sessionPath, String attachmentId) {
        Path attachmentDir = attachmentDirectory(sessionPath);
        Path result = attachmentDir.resolve(
                LocalPathHasher.sha256Hex(attachmentId) + ATTACHMENT_FILE_SUFFIX).normalize();
        if (!result.startsWith(attachmentDir)) {
            throw new SessionStorageException("Unsafe attachment file resolution", null);
        }
        return result;
    }

    private void deleteDirectoryRecursively(Path target) {
        try {
            LocalAtomicFiles.deleteRecursively(directory, target);
        } catch (IOException error) {
            throw new SessionStorageException("Cannot delete attachment directory: " + target, error);
        }
    }

    /**
     * Appends a single JSONL record directly via {@link FileChannel} on the common hot path, or
     * falls back to a full atomic rewrite when a custom {@link DirectorySyncer} was injected for
     * fault testing or when {@code log} needs tail/newline repair.
     */
    private void appendOrRewrite(Path path, Log log, String line) {
        if (useAtomicRewrite || log.requiresRewrite()) {
            List<String> updated = new ArrayList<>(log.lines().size() + 1);
            updated.addAll(log.lines());
            updated.add(line);
            writeLog(path, log.state(), updated);
            return;
        }
        appendLine(path, line, log.state(), log.lines());
    }

    private void appendLine(Path path, String line, SessionState state, List<String> lines) {
        byte[] bytes = (line + '\n').getBytes(StandardCharsets.UTF_8);
        boolean fullLineWritten = false;
        long preSize = -1L;
        long postSize = -1L;
        try {
            try (FileChannel channel = FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND)) {
                preSize = channel.size();
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                try {
                    while (buffer.hasRemaining()) {
                        channel.write(buffer);
                    }
                    fullLineWritten = true;
                } catch (IOException writeError) {
                    truncateBestEffort(channel, preSize, path);
                    throw writeError;
                }
                if (durabilityMode == DurabilityMode.STRICT_FSYNC) {
                    channel.force(false);
                }
                if (postAppendSyncer != null) {
                    postAppendSyncer.afterFullLineWrite(path, channel);
                }
                postSize = preSize + bytes.length;
            }
            TailSnapshot tail = tailOf(bytes);
            if (lockMode == LockMode.IN_PROCESS) {
                lines.add(line);
                logCache.put(
                        path,
                        new CachedLog(state, lines, postSize, null, null, tail, false));
                return;
            }
            BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
            lines.add(line);
            logCache.put(
                    path,
                    new CachedLog(
                            state,
                            lines,
                            attrs.size(),
                            attrs.lastModifiedTime(),
                            attrs.fileKey(),
                            tail,
                            false));
        } catch (IOException error) {
            logCache.remove(path);
            IOException wrapped = fullLineWritten
                    ? new LocalAtomicFiles.PostRenameDurabilityException(path, error)
                    : error;
            throw new SessionStorageException("Cannot append session file: " + path, wrapped);
        } catch (RuntimeException error) {
            logCache.remove(path);
            throw error;
        }
    }

    /** Truncates a partially written append back to {@code preSize} so no torn JSONL tail remains. */
    private static void truncateBestEffort(FileChannel channel, long preSize, Path path) {
        if (preSize < 0L) {
            return;
        }
        try {
            channel.truncate(preSize);
        } catch (IOException truncateError) {
            LOGGER.warn(
                    "Failed to truncate partial JSONL append in {} back to {} bytes",
                    path,
                    preSize,
                    truncateError);
        }
    }

    private void writeLog(Path path, SessionState state, List<String> lines) {
        cleanupAttachmentTemps(attachmentDirectory(path));
        Path temporary = null;
        boolean renamed = false;
        try {
            byte[] encoded = encodeLines(lines);
            temporary = Files.createTempFile(directory, requiredFileName(path), ".tmp");
            writeBytes(temporary, encoded);
            moveAtomically(temporary, path);
            renamed = true;
            if (state != null) {
                List<String> cachedLines = lines instanceof ArrayList<String> mutable
                        ? mutable
                        : new ArrayList<>(lines);
                TailSnapshot tail = tailOf(encoded);
                if (lockMode == LockMode.IN_PROCESS) {
                    logCache.put(
                            path,
                            new CachedLog(state, cachedLines, encoded.length, null, null, tail, false));
                } else {
                    BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
                    logCache.put(
                            path,
                            new CachedLog(
                                    state,
                                    cachedLines,
                                    attrs.size(),
                                    attrs.lastModifiedTime(),
                                    attrs.fileKey(),
                                    tail,
                                    false));
                }
            } else {
                logCache.remove(path);
            }
        } catch (IOException error) {
            logCache.remove(path);
            IOException wrapped = renamed && !(error instanceof LocalAtomicFiles.PostRenameDurabilityException)
                    ? new LocalAtomicFiles.PostRenameDurabilityException(path, error)
                    : error;
            throw new SessionStorageException("Cannot write session file: " + path, wrapped);
        } catch (RuntimeException error) {
            logCache.remove(path);
            throw error;
        } finally {
            LocalAtomicFiles.deleteQuietly(temporary, "temporary session file");
        }
    }

    /** Writes bytes durably under {@link DurabilityMode#STRICT_FSYNC} or via OS page cache otherwise. */
    private void writeBytes(Path target, byte[] content) throws IOException {
        if (durabilityMode == DurabilityMode.STRICT_FSYNC) {
            LocalAtomicFiles.writeBytesDurably(target, content);
            return;
        }
        try (FileChannel channel = FileChannel.open(
                target, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(content);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }
    }

    private void moveAtomically(Path temporary, Path path) throws IOException {
        if (path.getParent() == null) {
            throw new SessionStorageException("Target path must include a parent directory", null);
        }
        try {
            LocalAtomicFiles.moveAtomicallyStrict(temporary, path, directorySyncer::force);
        } catch (AtomicMoveNotSupportedException error) {
            throw new SessionStorageException("Atomic move is not supported for " + path, error);
        }
    }

    private static byte[] encodeLines(List<String> lines) {
        StringBuilder encoded = new StringBuilder();
        for (String line : lines) {
            encoded.append(line).append('\n');
        }
        return encoded.toString().getBytes(StandardCharsets.UTF_8);
    }

    private List<Path> sessionFiles() {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> requiredFileName(path).endsWith(FILE_SUFFIX))
                    .sorted()
                    .toList();
        } catch (IOException error) {
            throw new SessionStorageException("Cannot list session directory: " + directory, error);
        }
    }

    /** Maps the full null-separated tenant/user/session identity to a SHA-256 filename. */
    private Path fileFor(SessionKey key) {
        Objects.requireNonNull(key, "key");
        String identity = key.tenantId() + "\u0000" + key.userId() + "\u0000" + key.sessionId();
        return directory.resolve(LocalPathHasher.sha256Hex(identity) + FILE_SUFFIX).normalize();
    }

    private <T> T withLock(Path path, Supplier<T> action) {
        String lockKey = requiredFileName(path);
        if (lockMode == LockMode.IN_PROCESS) {
            return LocalAtomicFiles.withStripeLock(lockKey, action);
        }
        return LocalAtomicFiles.withStripeFileLock(
                locksDirectory,
                lockKey,
                error -> new SessionStorageException("Cannot lock session file: " + path, error),
                action);
    }

    /**
     * Serializes cross-session child admission, cancel, and retention checks under a dedicated
     * lock disjoint from the session stripe pool so nested {@code child-admission -> stripe}
     * acquisition can never trigger {@code OverlappingFileLockException}.
     */
    private <T> T withChildAdmissionLock(Supplier<T> action) {
        if (lockMode == LockMode.IN_PROCESS) {
            CHILD_ADMISSION_LOCK.lock();
            try {
                return action.get();
            } finally {
                CHILD_ADMISSION_LOCK.unlock();
            }
        }
        Path lockPath = locksDirectory.resolve(CHILD_ADMISSION_LOCK_FILE);
        return LocalAtomicFiles.withFileLock(
                CHILD_ADMISSION_LOCK,
                lockPath,
                error -> new SessionStorageException("Cannot acquire child admission lock: " + lockPath, error),
                action);
    }

    private static String requiredFileName(Path path) {
        Objects.requireNonNull(path, "path");
        return Objects.requireNonNull(path.getFileName(), "Path must include a file name").toString();
    }

    private static String normalize(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }

    private record Log(SessionState state, List<String> lines, boolean requiresRewrite) {
        private static Log empty() {
            return new Log(null, new ArrayList<>(), false);
        }
    }

    private record TailSnapshot(String text, int byteLength) {
        private static final TailSnapshot UNKNOWN = new TailSnapshot(null, 0);
    }

    private record CachedLog(
            SessionState state,
            List<String> lines,
            long fileSize,
            FileTime lastModifiedTime,
            Object fileKey,
            TailSnapshot tail,
            boolean requiresRewrite) {
    }

    private record AttachmentWrite(
            Path directory,
            boolean directoryCreated,
            List<Path> createdFiles,
            Map<Path, Path> overwrittenBackups) {
        private static AttachmentWrite none() {
            return new AttachmentWrite(null, false, List.of(), Map.of());
        }
    }
}
