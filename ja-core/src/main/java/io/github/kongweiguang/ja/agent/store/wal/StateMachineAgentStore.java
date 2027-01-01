/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.wal;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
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
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Single shared {@link AgentStore} implementation driving {@link SessionState} and
 * {@link SessionStoreJson} over any {@link SessionWalRepository}.
 *
 * <p>Eliminates duplicated state-machine, idempotency, cursor-pagination, child-admission, and
 * retention-purge logic across memory, JSONL, JDBC, and future storage adapters.
 *
 * @author kongweiguang
 */
public final class StateMachineAgentStore implements AgentStore {
    private static final Comparator<SessionIndexEntry> ARCHIVED_INDEX_ORDER = Comparator
            .comparing(SessionIndexEntry::archivedAt)
            .thenComparing(entry -> entry.key().tenantId())
            .thenComparing(entry -> entry.key().userId())
            .thenComparing(entry -> entry.key().sessionId());

    private static final long ACTIVE_WAL_COMPACTION_THRESHOLD = 64L;
    private static final long IDLE_WAL_COMPACTION_THRESHOLD = 16L;

    private final SessionWalRepository repository;
    private final boolean persistsWalLines;

    /** Creates a unified state-machine store backed by {@code repository}. */
    public StateMachineAgentStore(SessionWalRepository repository) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.persistsWalLines = repository.persistsWalLines();
    }

    /** Creates an empty version-zero session header or rejects a duplicate identity. */
    @Override
    public SessionSnapshot create(SessionKey key, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        return repository.withSessionLock(key, handle -> {
            Optional<SessionState> existing = handle.loadForRead();
            if (existing.isPresent()) {
                throw new SessionConflictException(
                        key.sessionId(), 0L, existing.get().snapshot().version());
            }
            if (handle.exists()) {
                throw new SessionConflictException(key.sessionId(), 0L, 0L);
            }
            SessionState created = SessionState.create(key, title, metadata, repository.clock());
            handle.create(
                    created,
                    persistsWalLines ? SessionStoreJson.sessionLine(created.snapshot()) : null,
                    List.of());
            return created.snapshot();
        });
    }

    /** Finds a session header by its full tenant-scoped identity without replaying WAL lines. */
    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return repository.findSessionSnapshot(key);
    }

    /** Reads the session header and effective active path in one consistent snapshot. */
    @Override
    public SessionReadView readActive(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return repository.withSessionLockReadOnly(key, handle -> requireState(handle).readActive());
    }

    /** Loads the complete session tree including inactive branches. */
    @Override
    public SessionTree readTree(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return repository.withSessionLockReadOnly(key, handle -> requireState(handle).readTree());
    }

    /** Moves only the active tip pointer without copying history. */
    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        Objects.requireNonNull(key, "key");
        return repository.withSessionLock(key, handle -> {
            SessionState state = requireStateForMutation(handle);
            SessionSnapshot before = state.snapshot();
            SessionSnapshot after = state.branch(expectedVersion, targetEntryId);
            if (!before.equals(after)) {
                appendOrRewrite(
                        handle,
                        state,
                        persistsWalLines ? SessionStoreJson.snapshotLine(after) : null,
                        List.of());
            }
            return after;
        });
    }

    /** Updates session title and metadata using optimistic-lock compare-and-set. */
    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        return repository.withSessionLock(key, handle -> {
            SessionState state = requireStateForMutation(handle);
            SessionSnapshot after = state.updateMetadata(expectedVersion, title, metadata);
            appendOrRewrite(
                    handle,
                    state,
                    persistsWalLines ? SessionStoreJson.snapshotLine(after) : null,
                    List.of());
            return after;
        });
    }

    /** Finds one stored attachment payload scoped by session and attachment identity. */
    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        return repository.findAttachment(key, attachmentId);
    }

    /** Deletes an idle session while rejecting active, suspended, or unknown-outcome sessions. */
    @Override
    public void delete(SessionKey key) {
        Objects.requireNonNull(key, "key");
        repository.withSessionLock(key, handle -> {
            handle.loadForRead().ifPresent(SessionState::ensureIdleForMaintenance);
            handle.delete();
            return null;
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
        return repository.withSessionLock(childKey, handle -> {
            Optional<SessionState> existing = handle.loadForRead();
            if (existing.isPresent()) {
                throw new SessionConflictException(
                        childKey.sessionId(), 0L, existing.get().snapshot().version());
            }
            if (handle.exists()) {
                throw new SessionConflictException(childKey.sessionId(), 0L, 0L);
            }
            SessionState.SeededBuildResult seeded = SessionState.seeded(
                    childKey, title, metadata, seed, attachments, repository.clock());
            SessionSnapshot finalSnapshot = seeded.state().snapshot();
            SessionSnapshot header = initialHeader(finalSnapshot);
            List<AttachmentRef> refs = refsOf(seeded.attachments());
            List<String> lines = persistsWalLines
                    ? List.of(
                            SessionStoreJson.sessionLine(header),
                            SessionStoreJson.entriesLine(finalSnapshot, seeded.entries(), refs))
                    : List.of();
            handle.rewrite(seeded.state(), lines, seeded.attachments());
            return finalSnapshot;
        });
    }

    /** Atomically starts a new run or replays an already-bound idempotent operation. */
    @Override
    public CommitResult start(StartRunCommand command) {
        Objects.requireNonNull(command, "command");
        String parentSessionId = command.run().parentSessionId();
        if (parentSessionId != null) {
            SessionKey sessionKey = command.sessionKey();
            SessionKey parentKey = new SessionKey(
                    sessionKey.tenantId(), sessionKey.userId(), parentSessionId);
            return repository.withAdmissionGuard(parentKey, () -> startLocked(command));
        }
        return startLocked(command);
    }

    private CommitResult startLocked(StartRunCommand command) {
        return repository.withSessionLock(command.sessionKey(), handle -> {
            SessionState state = requireStateForMutation(handle);
            SessionState.StartDelta delta = state.start(command);
            if (delta.result().idempotentReplay()) {
                return delta.result();
            }
            String line = persistsWalLines
                    ? SessionStoreJson.runStartLine(
                            delta.result().session(),
                            delta.entries(),
                            delta.attachmentRefs(),
                            command.operationKey(),
                            command.requestFingerprint(),
                            delta.result().run(),
                            delta.result().checkpoint(),
                            delta.journalEvents())
                    : null;
            appendOrRewrite(handle, state, line, command.initialBatch().attachments());
            repository.onRunAdded(delta.result().run());
            return delta.result();
        });
    }

    /** Attempts to claim execution ownership of a recoverable run with a new fencing generation. */
    @Override
    public Optional<ExecutionFence> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        // Use non-blocking SKIP LOCKED semantics so contended recovery workers skip immediately.
        return repository.tryWithSessionLock(runKey.sessionKey(), handle -> {
            Optional<SessionState> opt = handle.loadForMutation();
            if (opt.isEmpty()) {
                return null;
            }
            SessionState state = opt.get();
            StoredRun before = state.findRun(runKey.runId()).orElse(null);
            Optional<StoredRun> claimed = state.claim(runKey, ownerId, now, leaseUntil);
            if (claimed.isEmpty()) {
                return null;
            }
            StoredRun after = claimed.get();
            appendOrRewrite(
                    handle,
                    state,
                    persistsWalLines ? SessionStoreJson.runLeaseLine("run-claim", after) : null,
                    List.of());
            repository.onRunChanged(before, after);
            return after.fence();
        });
    }

    /** Renews an active execution lease strictly matching owner and generation. */
    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLock(runKey.sessionKey(), handle -> {
            Optional<SessionState> opt = handle.loadForMutation();
            if (opt.isEmpty()) {
                return RenewResult.fenceLost();
            }
            SessionState state = opt.get();
            SessionState.RenewOutcome outcome = state.renew(runKey, fence, newLeaseUntil);
            if (!outcome.result().isOwned()) {
                return RenewResult.fenceLost();
            }
            appendOrRewrite(
                    handle,
                    state,
                    persistsWalLines ? SessionStoreJson.runRenewLine(outcome.updatedRun()) : null,
                    List.of());
            return outcome.result();
        });
    }

    /** Durably records a monotonic cancellation intent without stealing a live execution lease. */
    @Override
    public CancelResult requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        SessionKey key = request.runKey().sessionKey();
        return repository.withAdmissionGuard(key, () -> repository.withSessionLock(key, handle -> {
            SessionState state = requireStateForMutation(handle);
            StoredRun before = state.findRun(request.runKey().runId()).orElse(null);
            SessionState.CancelDelta delta = state.requestCancel(request);
            if (delta.persisted()) {
                String line = persistsWalLines
                        ? SessionStoreJson.runCancelLine(
                                delta.snapshot(),
                                delta.run(),
                                delta.clearCheckpoint(),
                                delta.suspensions(),
                                delta.journalEvents())
                        : null;
                appendOrRewrite(handle, state, line, List.of());
                repository.onRunChanged(before, delta.run());
            }
            return delta.result();
        }));
    }

    /** Batch-loads lightweight run status projections, grouping lookups by session. */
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
            repository.withSessionLockReadOnly(entry.getKey(), handle -> {
                handle.loadForRead().ifPresent(state -> {
                    for (RunKey runKey : entry.getValue()) {
                        state.findRun(runKey.runId())
                                .ifPresent(run -> statuses.put(runKey, RunStatus.of(run)));
                    }
                });
                return null;
            });
        }
        return Map.copyOf(statuses);
    }

    /** Executes one atomic {@link RunCommit} transaction under its execution fence. */
    @Override
    public CommitResult commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        RunKey runKey = commit.runKey();
        return repository.withSessionLock(runKey.sessionKey(), handle -> {
            SessionState state = requireStateForMutation(handle);
            StoredRun before = state.findRun(runKey.runId()).orElse(null);
            SessionState.CommitDelta delta = state.commit(commit);
            if (delta.result().idempotentReplay()) {
                return delta.result();
            }
            String line = persistsWalLines
                    ? SessionStoreJson.runCommitLine(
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
                            delta.result().run().updatedAt())
                    : null;
            appendOrRewrite(handle, state, line, attachmentsOf(commit));
            repository.onRunChanged(before, delta.result().run());
            return delta.result();
        });
    }

    /** Finds one durable run record by full tenant-scoped run identity. */
    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead().flatMap(state -> state.findRun(runKey.runId())));
    }

    /** Looks up a persisted start-operation binding scoped to {@code sessionKey}. */
    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(operationKey, "operationKey");
        return repository.withSessionLockReadOnly(
                sessionKey,
                handle -> handle.loadForRead()
                        .flatMap(state -> state.findOperation(operationKey))
                        .map(op -> new StoredOperation(
                                operationKey, op.requestFingerprint(), op.runId())));
    }

    /** Lists durable runs belonging to one session in deterministic creation order. */
    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return repository.withSessionLockReadOnly(
                sessionKey,
                handle -> handle.loadForRead().map(SessionState::listRuns).orElse(List.of()));
    }

    /** Lists child runs spawned by {@code parentRun} in deterministic creation order. */
    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        Objects.requireNonNull(parentRun, "parentRun");
        SessionKey parentKey = parentRun.sessionKey();
        List<StoredRun> matches = new ArrayList<>();
        for (SessionIndexEntry entry : repository.listChildCandidateSessionIndex(
                parentKey.tenantId(), parentKey.userId())) {
            if (!entry.parentSessionIds().contains(parentKey.sessionId())) {
                continue;
            }
            repository.withSessionLockReadOnly(entry.key(), handle -> {
                handle.loadForRead().ifPresent(state -> {
                    for (StoredRun run : state.runs()) {
                        if (parentKey.sessionId().equals(run.parentSessionId())
                                && parentRun.runId().equals(run.parentRunId())) {
                            matches.add(run);
                        }
                    }
                });
                return null;
            });
        }
        matches.sort(Comparator.comparing(StoredRun::createdAt).thenComparing(StoredRun::runId));
        return List.copyOf(matches);
    }

    /** Finds the latest durable checkpoint for {@code runKey}, if any. */
    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead().flatMap(state -> state.findCheckpoint(runKey.runId())));
    }

    /** Lists frozen tool intents for one batch in original call order. */
    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead()
                        .map(state -> state.findIntents(runKey.runId(), batchId))
                        .orElse(List.of()));
    }

    /** Lists all tool intents persisted for {@code runKey}. */
    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead()
                        .map(state -> state.findAllIntents(runKey.runId()))
                        .orElse(List.of()));
    }

    /** Scans recoverable runs ordered deterministically by composite {@link RecoveryCursor}. */
    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        return scanSorted(
                limit,
                repository.listPendingWorkSessionIndex(),
                SessionIndexEntry::hasPendingWork,
                state -> state.findRecoverable(now, after),
                Comparator.comparing(RecoveryCursor::of));
    }

    /** Atomically checks active-child capacity and publishes the prepared child aggregate. */
    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        return repository.withChildAdmissionLock(
                admission.parentKey(),
                admission.childKey(),
                (parentHandle, childHandle) -> {
                    SessionKey childKey = admission.childKey();
                    Optional<SessionState> existingChildOpt = childHandle.loadForRead();
                    if (existingChildOpt.isPresent()) {
                        SessionState existingChild = existingChildOpt.get();
                        Optional<SessionState.OperationBinding> binding =
                                existingChild.findOperation(admission.operationKey());
                        if (binding.isPresent()
                                && binding.get().requestFingerprint()
                                        .equals(admission.requestFingerprint())) {
                            return Optional.of(existingChild.replayResult(binding.get().runId()));
                        }
                        throw new SessionConflictException(
                                childKey.sessionId(), 0L, existingChild.snapshot().version());
                    }
                    if (childHandle.exists()) {
                        throw new SessionConflictException(childKey.sessionId(), 0L, 0L);
                    }
                    StoredRun parentRun = parentHandle.loadForRead()
                            .flatMap(state -> state.findRun(admission.parentRunId()))
                            .orElse(null);
                    RunTransitionRules.verifyParentForChildAdmission(
                            parentRun, repository.clock().instant());
                    if (countActiveChildren(admission.parentKey(), admission.parentRunId())
                            >= admission.maxConcurrentChildren()) {
                        return Optional.empty();
                    }
                    SessionState.ChildBuildResult built =
                            SessionState.fromChildAdmission(admission, repository.clock());
                    SessionSnapshot finalSnapshot = built.state().snapshot();
                    SessionSnapshot header = initialHeader(finalSnapshot);
                    List<AttachmentRef> refs = refsOf(admission.initialBatch().attachments());
                    List<String> lines = persistsWalLines
                            ? List.of(
                                    SessionStoreJson.sessionLine(header),
                                    SessionStoreJson.runStartLine(
                                            finalSnapshot,
                                            built.entries(),
                                            refs,
                                            admission.operationKey(),
                                            admission.requestFingerprint(),
                                            admission.initialRun(),
                                            admission.initialCheckpoint(),
                                            built.journalEvents()))
                            : List.of();
                    childHandle.rewrite(
                            built.state(),
                            lines,
                            admission.initialBatch().attachments());
                    repository.onRunAdded(admission.initialRun());
                    return Optional.of(new CommitResult(
                            finalSnapshot,
                            admission.initialRun(),
                            admission.initialCheckpoint(),
                            built.state().highWatermark(admission.initialRun().runId()),
                            built.journalEvents(),
                            false));
                });
    }

    /** Finds the run's currently open ({@code OPEN} or {@code READY}) suspension batch, if any. */
    @Override
    public Optional<SuspensionBatch> findOpen(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead()
                        .flatMap(state -> state.findOpenSuspension(runKey.runId())));
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead()
                        .flatMap(state -> state.findBatch(runKey.runId(), batchId)));
    }

    /** Atomically records one submission or expiry against {@code batchId}. */
    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLock(runKey.sessionKey(), handle -> {
            SessionState state = requireStateForMutation(handle);
            SuspensionSubmitResult result = state.submit(runKey, batchId, submission, now);
            if (!result.idempotentReplay()) {
                appendOrRewrite(
                        handle,
                        state,
                        persistsWalLines ? SessionStoreJson.suspensionSubmitLine(result.batch()) : null,
                        List.of());
            }
            return result;
        });
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch for {@code runKey}. */
    @Override
    public Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(now, "now");
        return repository.withSessionLock(runKey.sessionKey(), handle -> {
            Optional<SessionState> opt = handle.loadForMutation();
            if (opt.isEmpty()) {
                return Optional.empty();
            }
            SessionState state = opt.get();
            Optional<SuspensionBatch> cancelled = state.cancelOpen(runKey, actor, reason, now);
            cancelled.ifPresent(batch -> appendOrRewrite(
                    handle,
                    state,
                    persistsWalLines ? SessionStoreJson.suspensionCancelLine(batch) : null,
                    List.of()));
            return cancelled;
        });
    }

    /** Scans expired pending suspension items ordered deterministically by {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(now, "now");
        return scanSorted(
                limit,
                repository.listOpenSuspensionSessionIndex(),
                SessionIndexEntry::hasOpenSuspension,
                state -> state.findDue(now, after),
                Comparator.comparing(DueSuspensionCursor::of));
    }

    /** Scans pending items of {@code kind} inside {@code OPEN} batches ordered by {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findOpenByKind(
            SuspensionKind kind, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(kind, "kind");
        return scanSorted(
                limit,
                repository.listOpenSuspensionSessionIndex(),
                SessionIndexEntry::hasOpenSuspension,
                state -> state.findOpenByKind(kind, after),
                Comparator.comparing(DueSuspensionCursor::of));
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        return repository.withSessionLock(command.runKey().sessionKey(), handle -> {
            SessionState state = requireStateForMutation(handle);
            RunCommandAck ack = state.enqueueCommand(command);
            if (!ack.duplicate()) {
                appendOrRewrite(
                        handle,
                        state,
                        persistsWalLines ? SessionStoreJson.runCommandLine(ack.command()) : null,
                        List.of());
            }
            return ack;
        });
    }

    /** Lists unconsumed commands for {@code runKey} in deterministic creation order. */
    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(runKey.sessionKey(), handle -> {
            Optional<SessionState> opt = handle.loadForRead();
            if (opt.isEmpty()) {
                if (limit < 0) {
                    throw JaException.invalidArgument("limit cannot be negative");
                }
                return List.of();
            }
            return opt.get().pollPendingCommands(runKey, kind, limit);
        });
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
        repository.withSessionLock(runKey.sessionKey(), handle -> {
            SessionState state = requireStateForMutation(handle);
            List<RunCommand> updated = state.markCommandsConsumed(runKey, fence, commandIds, now);
            if (!updated.isEmpty()) {
                List<String> updatedIds = updated.stream().map(RunCommand::commandId).toList();
                appendOrRewrite(
                        handle,
                        state,
                        persistsWalLines
                                ? SessionStoreJson.runCommandsConsumedLine(
                                        runKey.runId(), updatedIds, updated.getFirst().consumedAt())
                                : null,
                        List.of());
            }
            return null;
        });
    }

    /** Reads up to {@code limit} milestone journal events strictly after {@code afterCursor}. */
    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(runKey.sessionKey(), handle -> {
            Optional<SessionState> opt = handle.loadForRead();
            if (opt.isEmpty()) {
                if (afterCursor < 0L || limit < 0) {
                    throw JaException.invalidArgument("afterCursor and limit cannot be negative");
                }
                return List.of();
            }
            return opt.get().readJournalAfter(runKey.runId(), afterCursor, limit);
        });
    }

    /** Returns the highest committed journal cursor for {@code runKey}, or {@code 0L} when absent. */
    @Override
    public long highWatermark(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        return repository.withSessionLockReadOnly(
                runKey.sessionKey(),
                handle -> handle.loadForRead()
                        .map(state -> state.highWatermark(runKey.runId()))
                        .orElse(0L));
    }

    /** Returns the latest persisted {@link StoredRun} snapshot for reconnect reconciliation. */
    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return findRun(runKey);
    }

    /** Lists sessions within one tenant/user partition using bounded index pagination. */
    @Override
    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        if (limit < 0 || offset < 0) {
            throw JaException.invalidArgument("limit and offset cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        String normalizedTenant = normalize(tenantId, SessionKey.DEFAULT_TENANT);
        String normalizedUser = normalize(userId, SessionKey.DEFAULT_USER);
        return repository.listSessionSnapshots(normalizedTenant, normalizedUser, limit, offset);
    }

    /** Lists all sessions across every partition using bounded index pagination. */
    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        if (limit < 0 || offset < 0) {
            throw JaException.invalidArgument("limit and offset cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        return repository.listAllSessionSnapshots(limit, offset);
    }

    /** Marks an idle session as archived at {@code now}. */
    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        Objects.requireNonNull(key, "key");
        return repository.withSessionLock(key, handle -> {
            SessionState state = requireStateForMutation(handle);
            SessionSnapshot before = state.snapshot();
            SessionSnapshot after = state.archive(now);
            if (!before.equals(after)) {
                appendOrRewrite(
                        handle,
                        state,
                        persistsWalLines ? SessionStoreJson.snapshotLine(after) : null,
                        List.of());
            }
            return after;
        });
    }

    /** Permanently deletes an idle or archived session and all dependent records. */
    @Override
    public void purge(SessionKey key) {
        delete(key);
    }

    /**
     * Safely purges up to {@code batchSize} sessions archived strictly before {@code cutoff},
     * skipping sessions with non-terminal runs, open suspensions, {@code OUTCOME_UNKNOWN} intents,
     * or non-terminal/unarchived child references.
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
        Object scanSnapshot = repository.captureAdmissionSnapshot();
        List<SessionIndexEntry> candidates = new ArrayList<>(
                repository.listArchivedSessionIndexBefore(cutoff));
        if (candidates.isEmpty()) {
            return RetentionBatchResult.EMPTY;
        }
        Set<SessionKey> protectedParents = new HashSet<>();
        Map<String, List<SessionIndexEntry>> childrenByPartition = new LinkedHashMap<>();
        for (SessionIndexEntry candidate : candidates) {
            String partition = candidate.key().tenantId() + "\u0000" + candidate.key().userId();
            childrenByPartition.computeIfAbsent(partition, ignored ->
                    repository.listChildCandidateSessionIndex(
                            candidate.key().tenantId(), candidate.key().userId()));
        }
        for (List<SessionIndexEntry> partitionChildren : childrenByPartition.values()) {
            for (SessionIndexEntry entry : partitionChildren) {
                boolean archivedBeforeCutoff =
                        entry.archivedAt() != null && entry.archivedAt().isBefore(cutoff);
                if (!archivedBeforeCutoff) {
                    for (String parentId : entry.parentSessionIds()) {
                        protectedParents.add(new SessionKey(
                                entry.key().tenantId(), entry.key().userId(), parentId));
                    }
                } else if (entry.hasNonTerminalRun()) {
                    repository.withSessionLockReadOnly(entry.key(), handle -> {
                        handle.loadForRead().ifPresent(
                                state -> state.collectProtectedParentKeys(protectedParents, cutoff));
                        return null;
                    });
                }
            }
        }
        candidates.sort(ARCHIVED_INDEX_ORDER);
        int inspected = 0;
        int purged = 0;
        int skipped = 0;
        for (SessionIndexEntry candidate : candidates) {
            if (purged >= batchSize) {
                break;
            }
            inspected++;
            SessionKey candidateKey = candidate.key();
            if (protectedParents.contains(candidateKey)) {
                skipped++;
                continue;
            }
            boolean removed = repository.withRetentionPurgeGuard(candidateKey, scanSnapshot, mustRecheck -> {
                if (mustRecheck && hasProtectedChild(candidateKey, cutoff)) {
                    return false;
                }
                return repository.withSessionLock(candidateKey, handle -> {
                    Optional<SessionState> opt = handle.loadForRead();
                    if (opt.isEmpty() || !opt.get().isEligibleForRetentionPurge(cutoff)) {
                        return false;
                    }
                    handle.delete();
                    return true;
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

    /**
     * Returns the backend's fast {@link RunStateSummary} when available, or sums
     * {@link SessionWalRepository#listSessionIndex()} in a single pass without replaying WALs.
     */
    @Override
    public RunStateSummary summarizeRunStates() {
        Optional<RunStateSummary> fast = repository.fastRunStateSummary();
        if (fast.isPresent()) {
            return fast.get();
        }
        int active = 0;
        int waiting = 0;
        int unknown = 0;
        Map<String, BigDecimal> costByCurrency = new TreeMap<>();
        for (SessionIndexEntry entry : repository.listSessionIndex()) {
            active += entry.activeRuns();
            waiting += entry.waitingRuns();
            unknown += entry.unknownOutcomeRuns();
            for (Map.Entry<String, BigDecimal> cost : entry.estimatedCostByCurrency().entrySet()) {
                costByCurrency.merge(cost.getKey(), cost.getValue(), BigDecimal::add);
            }
        }
        return new RunStateSummary(active, waiting, unknown, costByCurrency);
    }

    private <T> List<T> scanSorted(
            int limit,
            List<SessionIndexEntry> entries,
            Predicate<SessionIndexEntry> indexFilter,
            Function<SessionState, List<T>> collector,
            Comparator<T> comparator) {
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0 || entries.isEmpty()) {
            return List.of();
        }
        List<T> items = new ArrayList<>();
        for (SessionIndexEntry entry : entries) {
            if (!indexFilter.test(entry)) {
                continue;
            }
            repository.withSessionLockReadOnly(entry.key(), handle -> {
                handle.loadForRead().ifPresent(state -> items.addAll(collector.apply(state)));
                return null;
            });
        }
        items.sort(comparator);
        return items.size() > limit ? List.copyOf(items.subList(0, limit)) : List.copyOf(items);
    }

    private boolean hasProtectedChild(SessionKey parentKey, Instant cutoff) {
        Set<SessionKey> protectedParents = new HashSet<>();
        for (SessionIndexEntry entry : repository.listChildCandidateSessionIndex(
                parentKey.tenantId(), parentKey.userId())) {
            if (!entry.parentSessionIds().contains(parentKey.sessionId())) {
                continue;
            }
            if (entry.archivedAt() == null || !entry.archivedAt().isBefore(cutoff)) {
                return true;
            }
            if (entry.hasNonTerminalRun()) {
                boolean found = repository.withSessionLockReadOnly(entry.key(), handle -> {
                    Optional<SessionState> opt = handle.loadForRead();
                    if (opt.isEmpty()) {
                        return false;
                    }
                    opt.get().collectProtectedParentKeys(protectedParents, cutoff);
                    return protectedParents.contains(parentKey);
                });
                if (found) {
                    return true;
                }
            }
        }
        return false;
    }

    private int countActiveChildren(SessionKey parentKey, String parentRunId) {
        int[] count = {0};
        for (SessionIndexEntry entry : repository.listChildCandidateSessionIndex(
                parentKey.tenantId(), parentKey.userId())) {
            if (!entry.parentSessionIds().contains(parentKey.sessionId())
                    || !entry.hasNonTerminalRun()) {
                continue;
            }
            repository.withSessionLockReadOnly(entry.key(), handle -> {
                handle.loadForRead().ifPresent(state -> {
                    for (StoredRun run : state.runs()) {
                        if (parentKey.sessionId().equals(run.parentSessionId())
                                && parentRunId.equals(run.parentRunId())
                                && ChildRunAdmission.isAdmissionActive(run.state())) {
                            count[0]++;
                        }
                    }
                });
                return null;
            });
        }
        return count[0];
    }

    private void appendOrRewrite(
            SessionWalRepository.SessionHandle handle,
            SessionState state,
            String line,
            List<StoredAttachment> attachments) {
        if (!persistsWalLines) {
            handle.append(state, List.of(), attachments);
            return;
        }
        long existingCount = handle.persistedWalLineCount();
        boolean compact = existingCount >= ACTIVE_WAL_COMPACTION_THRESHOLD
                || (existingCount >= IDLE_WAL_COMPACTION_THRESHOLD
                        && !SessionIndexEntry.fromState(state).hasNonTerminalRun());
        if (compact) {
            // Physically fold WAL lines into one canonical checkpoint so lease heartbeats and
            // completed turns never grow replay cost unboundedly.
            handle.rewrite(state, List.of(SessionStoreJson.stateCheckpointLine(state)), attachments);
            return;
        }
        if (handle.requiresRewrite()) {
            List<String> existing = handle.existingLines();
            List<String> updated = new ArrayList<>(existing.size() + 1);
            updated.addAll(existing);
            updated.add(line);
            handle.rewrite(state, updated, attachments);
        } else {
            handle.append(state, List.of(line), attachments);
        }
    }

    private static SessionState requireState(SessionWalRepository.SessionHandle handle) {
        return handle.loadForRead()
                .orElseThrow(() -> new SessionNotFoundException(handle.key().sessionId()));
    }

    private static SessionState requireStateForMutation(SessionWalRepository.SessionHandle handle) {
        return handle.loadForMutation()
                .orElseThrow(() -> new SessionNotFoundException(handle.key().sessionId()));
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

    private static List<AttachmentRef> refsOf(List<StoredAttachment> attachments) {
        return attachments == null || attachments.isEmpty()
                ? List.of()
                : attachments.stream().map(StoredAttachment::reference).toList();
    }

    private static String normalize(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }
}
