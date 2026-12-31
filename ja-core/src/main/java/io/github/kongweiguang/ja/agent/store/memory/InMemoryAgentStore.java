/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RetentionBatchResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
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
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Thread-safe in-memory {@link AgentStore} implementing all five Ja 1.0 persistence ports.
 *
 * <p>Each session delegates mutations to its monitor-guarded {@link SessionState}. Cross-session
 * {@link #admitChildRun(ChildRunAdmission)} acquires striped locks in ascending index order so
 * concurrent parent/child admissions serialize cleanly without risking deadlocks or leaking locks
 * for deleted sessions.
 *
 * @author kongweiguang
 */
public final class InMemoryAgentStore implements AgentStore {
    private static final int LOCK_STRIPES = 64;
    private static final RunState[] RUN_STATES = RunState.values();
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

    private final Clock clock;
    private final ConcurrentHashMap<SessionKey, SessionState> sessions = new ConcurrentHashMap<>();
    private final Object[] admissionLocks = createLocks();
    private final AtomicLongArray admissionEpochs = new AtomicLongArray(LOCK_STRIPES);
    private final Object summaryLock = new Object();
    private final int[] runStateCounts = new int[RUN_STATES.length];
    private final Map<String, BigDecimal> costByCurrency = new TreeMap<>();
    private final Map<String, Integer> costCountByCurrency = new HashMap<>();
    private final Map<String, TreeMap<Integer, Integer>> costScaleCountsByCurrency = new HashMap<>();

    /** Creates an empty in-memory agent store using the UTC system clock. */
    public InMemoryAgentStore() {
        this(Clock.systemUTC());
    }

    /**
     * Creates an empty in-memory agent store using {@code clock} for timestamps and lease expiry.
     *
     * <p>Passing the same clock configured on {@code AgentRuntime} keeps fence/lease checks
     * consistent under deterministic test clocks (for example {@code ManualClock} or
     * {@code Clock.fixed(...)}).
     */
    public InMemoryAgentStore(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Creates an empty session tree or rejects a duplicate identity. */
    @Override
    public SessionSnapshot create(SessionKey key, String title, Map<String, String> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        SessionState created = SessionState.create(key, title, metadata, clock);
        sessions.compute(key, (ignored, existing) -> {
            if (existing != null) {
                throw new SessionConflictException(key.sessionId(), 0L, existing.snapshot().version());
            }
            return created;
        });
        return created.snapshot();
    }

    /** Finds a session header by its full tenant-scoped identity. */
    @Override
    public Optional<SessionSnapshot> find(SessionKey key) {
        Objects.requireNonNull(key, "key");
        return Optional.ofNullable(sessions.get(key)).map(SessionState::snapshot);
    }

    /** Reads the session header and effective active path in one consistent snapshot. */
    @Override
    public SessionReadView readActive(SessionKey key) {
        return requireState(key).readActive();
    }

    /** Loads the complete session tree including inactive branches. */
    @Override
    public SessionTree readTree(SessionKey key) {
        return requireState(key).readTree();
    }

    /** Moves only the active tip pointer without copying history. */
    @Override
    public SessionSnapshot branch(SessionKey key, long expectedVersion, String targetEntryId) {
        return mutate(key, state -> state.branch(expectedVersion, targetEntryId));
    }

    /** Updates session title and metadata using optimistic-lock compare-and-set. */
    @Override
    public SessionSnapshot updateMetadata(
            SessionKey key, long expectedVersion, String title, Map<String, String> metadata) {
        return mutate(key, state -> state.updateMetadata(expectedVersion, title, metadata));
    }

    /** Finds one stored attachment payload scoped by session and attachment identity. */
    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(attachmentId, "attachmentId");
        SessionState state = sessions.get(key);
        return state == null ? Optional.empty() : state.findAttachment(attachmentId);
    }

    /** Deletes an idle session while rejecting active, suspended, or unknown-outcome sessions. */
    @Override
    public void delete(SessionKey key) {
        Objects.requireNonNull(key, "key");
        sessions.compute(key, (ignored, state) -> {
            if (state == null) {
                return null;
            }
            synchronized (state) {
                state.ensureIdleForMaintenance();
                recordSessionRemoved(state);
            }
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
        SessionState existingBefore = sessions.get(childKey);
        if (existingBefore != null) {
            throw new SessionConflictException(
                    childKey.sessionId(), 0L, existingBefore.snapshot().version());
        }
        SessionState.SeededBuildResult seeded = SessionState.seeded(
                childKey, title, metadata, seed, attachments, clock);
        sessions.compute(childKey, (ignored, existing) -> {
            if (existing != null) {
                throw new SessionConflictException(
                        childKey.sessionId(), 0L, existing.snapshot().version());
            }
            return seeded.state();
        });
        return seeded.state().snapshot();
    }

    /** Atomically starts a new run or replays an already-bound idempotent operation. */
    @Override
    public CommitResult start(StartRunCommand command) {
        Objects.requireNonNull(command, "command");
        String parentSessionId = command.run().parentSessionId();
        if (parentSessionId != null) {
            // Serialize runs referencing a parent with retention purges on the parent's stripe so
            // admissionEpochs captures every newly introduced parent-child edge.
            SessionKey sessionKey = command.sessionKey();
            SessionKey parentKey = new SessionKey(
                    sessionKey.tenantId(), sessionKey.userId(), parentSessionId);
            int stripe = stripeFor(parentKey);
            synchronized (admissionLocks[stripe]) {
                CommitResult result = startInSession(sessionKey, command);
                if (!result.idempotentReplay()) {
                    admissionEpochs.incrementAndGet(stripe);
                }
                return result;
            }
        }
        return startInSession(command.sessionKey(), command);
    }

    /** Executes start under the session bin lock and monitor so summary counts stay atomic with delete/purge. */
    private CommitResult startInSession(SessionKey sessionKey, StartRunCommand command) {
        CommitResult[] resultHolder = new CommitResult[1];
        SessionState found = sessions.computeIfPresent(sessionKey, (ignored, state) -> {
            synchronized (state) {
                CommitResult result = state.start(command).result();
                if (!result.idempotentReplay()) {
                    recordRunAdded(result.run());
                }
                resultHolder[0] = result;
                return state;
            }
        });
        if (found == null) {
            throw new SessionNotFoundException(sessionKey.sessionId());
        }
        return resultHolder[0];
    }

    /** Attempts to claim execution ownership of a recoverable run with a new fencing generation. */
    @Override
    public Optional<ExecutionFence> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        ExecutionFence[] fenceHolder = new ExecutionFence[1];
        sessions.computeIfPresent(runKey.sessionKey(), (ignored, state) -> {
            synchronized (state) {
                StoredRun before = state.findRun(runKey.runId()).orElse(null);
                Optional<StoredRun> claimed = state.claim(runKey, ownerId, now, leaseUntil);
                if (claimed.isPresent()) {
                    StoredRun after = claimed.get();
                    recordRunTransition(before, after);
                    fenceHolder[0] = after.fence();
                }
                return state;
            }
        });
        return Optional.ofNullable(fenceHolder[0]);
    }

    /**
     * Renews an active execution lease only when {@code fence} matches owner and generation,
     * returning {@link RenewResult#cancelRequested} while keeping the lease alive under cancellation.
     */
    @Override
    public RenewResult renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null
                ? RenewResult.fenceLost()
                : state.renew(runKey, fence, newLeaseUntil).result();
    }

    /** Durably records a monotonic cancellation intent without stealing a live execution lease. */
    @Override
    public CancelResult requestCancel(CancelRequest request) {
        Objects.requireNonNull(request, "request");
        RunKey runKey = request.runKey();
        SessionKey key = runKey.sessionKey();
        synchronized (admissionLocks[stripeFor(key)]) {
            CancelResult[] resultHolder = new CancelResult[1];
            SessionState found = sessions.computeIfPresent(key, (ignored, state) -> {
                synchronized (state) {
                    StoredRun before = state.findRun(runKey.runId()).orElse(null);
                    SessionState.CancelDelta delta = state.requestCancel(request);
                    if (delta.persisted()) {
                        recordRunTransition(before, delta.run());
                    }
                    resultHolder[0] = delta.result();
                    return state;
                }
            });
            if (found == null) {
                throw new SessionNotFoundException(key.sessionId());
            }
            return resultHolder[0];
        }
    }

    /** Batch-loads lightweight run status projections, omitting unknown run keys. */
    @Override
    public Map<RunKey, RunStatus> findRunStatuses(Collection<RunKey> keys) {
        Objects.requireNonNull(keys, "keys");
        if (keys.isEmpty()) {
            return Map.of();
        }
        Map<RunKey, RunStatus> statuses = new LinkedHashMap<>();
        for (RunKey key : keys) {
            Objects.requireNonNull(key, "runKey");
            SessionState state = sessions.get(key.sessionKey());
            if (state != null) {
                state.findRun(key.runId()).ifPresent(run -> statuses.put(key, RunStatus.of(run)));
            }
        }
        return Map.copyOf(statuses);
    }

    /** Executes one atomic {@link RunCommit} transaction under its execution fence. */
    @Override
    public CommitResult commit(RunCommit commit) {
        Objects.requireNonNull(commit, "commit");
        SessionKey sessionKey = commit.runKey().sessionKey();
        String runId = commit.runKey().runId();
        CommitResult[] resultHolder = new CommitResult[1];
        SessionState found = sessions.computeIfPresent(sessionKey, (ignored, state) -> {
            synchronized (state) {
                StoredRun before = state.findRun(runId).orElse(null);
                CommitResult result = state.commit(commit).result();
                if (!result.idempotentReplay()) {
                    recordRunTransition(before, result.run());
                }
                resultHolder[0] = result;
                return state;
            }
        });
        if (found == null) {
            throw new SessionNotFoundException(sessionKey.sessionId());
        }
        return resultHolder[0];
    }

    /** Finds one durable run record by full tenant-scoped run identity. */
    @Override
    public Optional<StoredRun> findRun(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? Optional.empty() : state.findRun(runKey.runId());
    }

    /** Looks up a persisted start-operation binding scoped to {@code sessionKey}. */
    @Override
    public Optional<StoredOperation> findOperation(SessionKey sessionKey, String operationKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(operationKey, "operationKey");
        SessionState state = sessions.get(sessionKey);
        if (state == null) {
            return Optional.empty();
        }
        return state.findOperation(operationKey)
                .map(op -> new StoredOperation(operationKey, op.requestFingerprint(), op.runId()));
    }

    /** Lists durable runs belonging to one session in deterministic creation order. */
    @Override
    public List<StoredRun> listRuns(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        SessionState state = sessions.get(sessionKey);
        return state == null ? List.of() : state.listRuns();
    }

    /** Lists child runs spawned by {@code parentRun} in deterministic creation order. */
    @Override
    public List<StoredRun> findChildren(RunKey parentRun) {
        Objects.requireNonNull(parentRun, "parentRun");
        SessionKey parentKey = parentRun.sessionKey();
        List<StoredRun> matches = new ArrayList<>();
        for (SessionState state : sessions.values()) {
            SessionSnapshot snapshot = state.snapshot();
            if (!snapshot.key().tenantId().equals(parentKey.tenantId())
                    || !snapshot.key().userId().equals(parentKey.userId())) {
                continue;
            }
            for (StoredRun run : state.runs()) {
                if (parentKey.sessionId().equals(run.parentSessionId())
                        && parentRun.runId().equals(run.parentRunId())) {
                    matches.add(run);
                }
            }
        }
        matches.sort(Comparator.comparing(StoredRun::createdAt).thenComparing(StoredRun::runId));
        return List.copyOf(matches);
    }

    /** Finds the latest durable checkpoint for {@code runKey}, if any. */
    @Override
    public Optional<RunCheckpoint> findCheckpoint(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? Optional.empty() : state.findCheckpoint(runKey.runId());
    }

    /** Lists frozen tool intents for one batch in original call order. */
    @Override
    public List<ToolIntent> findIntents(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? List.of() : state.findIntents(runKey.runId(), batchId);
    }

    /** Lists all tool intents persisted for {@code runKey}. */
    @Override
    public List<ToolIntent> findAllIntents(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? List.of() : state.findAllIntents(runKey.runId());
    }

    /** Scans recoverable runs ordered deterministically by composite {@link RecoveryCursor}. */
    @Override
    public List<StoredRun> findRecoverable(Instant now, int limit, RecoveryCursor after) {
        Objects.requireNonNull(now, "now");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<StoredRun> candidates = new ArrayList<>();
        for (SessionState state : sessions.values()) {
            candidates.addAll(state.findRecoverable(now, after));
        }
        candidates.sort(Comparator.comparing(RecoveryCursor::of));
        if (candidates.size() > limit) {
            return List.copyOf(candidates.subList(0, limit));
        }
        return List.copyOf(candidates);
    }

    /**
     * Atomically checks durable active-child capacity under deterministic parent/child lock order
     * and publishes the prepared child aggregate.
     */
    @Override
    public Optional<CommitResult> admitChildRun(ChildRunAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        return withOrderedLocks(admission.parentKey(), admission.childKey(), () -> {
            SessionKey childKey = admission.childKey();
            SessionState existingChild = sessions.get(childKey);
            if (existingChild != null) {
                Optional<SessionState.OperationBinding> binding =
                        existingChild.findOperation(admission.operationKey());
                if (binding.isPresent()
                        && binding.get().requestFingerprint().equals(admission.requestFingerprint())) {
                    return Optional.of(existingChild.replayResult(binding.get().runId()));
                }
                throw new SessionConflictException(
                        childKey.sessionId(), 0L, existingChild.snapshot().version());
            }
            SessionState parentState = sessions.get(admission.parentKey());
            StoredRun parentRun = parentState == null
                    ? null
                    : parentState.findRun(admission.parentRunId()).orElse(null);
            RunTransitionRules.verifyParentForChildAdmission(parentRun, clock.instant());
            int active = countActiveChildren(admission.parentKey(), admission.parentRunId());
            if (active >= admission.maxConcurrentChildren()) {
                return Optional.empty();
            }
            SessionState.ChildBuildResult built = SessionState.fromChildAdmission(admission, clock);
            sessions.compute(childKey, (ignored, existing) -> {
                if (existing != null) {
                    throw new SessionConflictException(
                            childKey.sessionId(), 0L, existing.snapshot().version());
                }
                recordRunAdded(admission.initialRun());
                return built.state();
            });
            admissionEpochs.incrementAndGet(stripeFor(admission.parentKey()));
            return Optional.of(new CommitResult(
                    built.state().snapshot(),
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
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? Optional.empty() : state.findOpenSuspension(runKey.runId());
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    @Override
    public Optional<SuspensionBatch> findBatch(RunKey runKey, String batchId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? Optional.empty() : state.findBatch(runKey.runId(), batchId);
    }

    /** Atomically records one submission or expiry against {@code batchId}. */
    @Override
    public SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        return mutate(
                runKey.sessionKey(),
                state -> state.submit(runKey, batchId, submission, now));
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch for {@code runKey}. */
    @Override
    public Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(now, "now");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? Optional.empty() : state.cancelOpen(runKey, actor, reason, now);
    }

    /** Scans expired pending suspension items ordered deterministically by {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findDue(Instant now, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(now, "now");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<DueSuspension> due = new ArrayList<>();
        for (SessionState state : sessions.values()) {
            due.addAll(state.findDue(now, after));
        }
        due.sort(Comparator.comparing(DueSuspensionCursor::of));
        if (due.size() > limit) {
            return List.copyOf(due.subList(0, limit));
        }
        return List.copyOf(due);
    }

    /** Scans pending items of {@code kind} inside {@code OPEN} batches ordered by {@link DueSuspensionCursor}. */
    @Override
    public List<DueSuspension> findOpenByKind(
            SuspensionKind kind, int limit, DueSuspensionCursor after) {
        Objects.requireNonNull(kind, "kind");
        if (limit < 0) {
            throw JaException.invalidArgument("limit cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        List<DueSuspension> matches = new ArrayList<>();
        for (SessionState state : sessions.values()) {
            matches.addAll(state.findOpenByKind(kind, after));
        }
        matches.sort(Comparator.comparing(DueSuspensionCursor::of));
        if (matches.size() > limit) {
            return List.copyOf(matches.subList(0, limit));
        }
        return List.copyOf(matches);
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    @Override
    public RunCommandAck enqueueCommand(RunCommand command) {
        Objects.requireNonNull(command, "command");
        return mutate(command.runKey().sessionKey(), state -> state.enqueueCommand(command));
    }

    /** Lists unconsumed commands for {@code runKey} in deterministic creation order. */
    @Override
    public List<RunCommand> pollPendingCommands(RunKey runKey, RunCommandKind kind, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        if (state == null) {
            if (limit < 0) {
                throw JaException.invalidArgument("limit cannot be negative");
            }
            return List.of();
        }
        return state.pollPendingCommands(runKey, kind, limit);
    }

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    @Override
    public void markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(commandIds, "commandIds");
        if (commandIds.isEmpty()) {
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(now, "now");
            return;
        }
        mutate(runKey.sessionKey(), state -> {
            state.markCommandsConsumed(runKey, fence, commandIds, now);
            return null;
        });
    }

    /** Reads up to {@code limit} milestone journal events strictly after {@code afterCursor}. */
    @Override
    public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        if (state == null) {
            if (afterCursor < 0L || limit < 0) {
                throw JaException.invalidArgument("afterCursor and limit cannot be negative");
            }
            return List.of();
        }
        return state.readJournalAfter(runKey.runId(), afterCursor, limit);
    }

    /** Returns the highest committed journal cursor for {@code runKey}, or {@code 0L} when absent. */
    @Override
    public long highWatermark(RunKey runKey) {
        Objects.requireNonNull(runKey, "runKey");
        SessionState state = sessions.get(runKey.sessionKey());
        return state == null ? 0L : state.highWatermark(runKey.runId());
    }

    /** Returns the latest persisted {@link StoredRun} snapshot for reconnect reconciliation. */
    @Override
    public Optional<StoredRun> snapshot(RunKey runKey) {
        return findRun(runKey);
    }

    /** Lists sessions within one tenant/user partition using bounded pagination. */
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
        return sessions.values().stream()
                .map(SessionState::snapshot)
                .filter(item -> item.key().tenantId().equals(normalizedTenant))
                .filter(item -> item.key().userId().equals(normalizedUser))
                .sorted(SESSION_ORDER)
                .skip(offset)
                .limit(limit)
                .toList();
    }

    /** Lists all sessions across every partition using bounded pagination. */
    @Override
    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        if (limit < 0 || offset < 0) {
            throw JaException.invalidArgument("limit and offset cannot be negative");
        }
        if (limit == 0) {
            return List.of();
        }
        return sessions.values().stream()
                .map(SessionState::snapshot)
                .sorted(SESSION_ORDER)
                .skip(offset)
                .limit(limit)
                .toList();
    }

    /** Marks an idle session as archived at {@code now}. */
    @Override
    public SessionSnapshot archive(SessionKey key, Instant now) {
        return mutate(key, state -> state.archive(now));
    }

    /** Permanently deletes an idle or archived session and all dependent records. */
    @Override
    public void purge(SessionKey key) {
        delete(key);
    }

    /**
     * Summarizes active, waiting, and unknown-outcome run counts along with per-currency
     * estimated costs in O(1) time from incrementally maintained counters and currency totals.
     */
    @Override
    public RunStateSummary summarizeRunStates() {
        int active = 0;
        int waiting = 0;
        int unknown = 0;
        Map<String, BigDecimal> costSnapshot;
        synchronized (summaryLock) {
            for (int i = 0; i < RUN_STATES.length; i++) {
                int count = runStateCounts[i];
                if (count == 0) {
                    continue;
                }
                RunState state = RUN_STATES[i];
                if (state == RunState.SUSPENDED || state == RunState.PAUSED) {
                    waiting += count;
                } else if (state == RunState.OUTCOME_UNKNOWN) {
                    unknown += count;
                } else if (!state.isTerminal()) {
                    active += count;
                }
            }
            costSnapshot = costByCurrency.isEmpty() ? Map.of() : new TreeMap<>(costByCurrency);
        }
        return new RunStateSummary(active, waiting, unknown, costSnapshot);
    }

    /** Records a newly inserted run under {@code summaryLock}. */
    private void recordRunAdded(StoredRun run) {
        synchronized (summaryLock) {
            runStateCounts[run.effectiveState().ordinal()]++;
            addCostLocked(run.accounting().estimatedCost());
        }
    }

    /** Applies an effective-state and/or estimated-cost delta, skipping the lock when neither changed. */
    private void recordRunTransition(StoredRun before, StoredRun after) {
        if (after == null || before == after) {
            return;
        }
        if (before == null) {
            recordRunAdded(after);
            return;
        }
        RunState oldState = before.effectiveState();
        RunState newState = after.effectiveState();
        MoneyAmount oldCost = before.accounting().estimatedCost();
        MoneyAmount newCost = after.accounting().estimatedCost();
        boolean stateChanged = oldState != newState;
        boolean costChanged = !Objects.equals(oldCost, newCost);
        if (!stateChanged && !costChanged) {
            return;
        }
        synchronized (summaryLock) {
            if (stateChanged) {
                runStateCounts[oldState.ordinal()]--;
                runStateCounts[newState.ordinal()]++;
            }
            if (costChanged) {
                removeCostLocked(oldCost);
                addCostLocked(newCost);
            }
        }
    }

    /** Subtracts every run belonging to a deleted or purged session from the incremental summary index. */
    private void recordSessionRemoved(SessionState state) {
        List<StoredRun> removedRuns = state.runs();
        if (removedRuns.isEmpty()) {
            return;
        }
        synchronized (summaryLock) {
            for (int i = 0, size = removedRuns.size(); i < size; i++) {
                StoredRun run = removedRuns.get(i);
                runStateCounts[run.effectiveState().ordinal()]--;
                removeCostLocked(run.accounting().estimatedCost());
            }
        }
    }

    /** Adds one run's estimated cost and tracks contributor count and active decimal scales. */
    private void addCostLocked(MoneyAmount estimated) {
        if (estimated == null || estimated.amount() == null) {
            return;
        }
        String currency = normalizeCurrency(estimated);
        BigDecimal amount = estimated.amount();
        costByCurrency.merge(currency, amount, BigDecimal::add);
        costCountByCurrency.merge(currency, 1, Integer::sum);
        costScaleCountsByCurrency
                .computeIfAbsent(currency, ignored -> new TreeMap<>())
                .merge(amount.scale(), 1, Integer::sum);
    }

    /**
     * Subtracts one run's estimated cost and rescales the remaining sum to the maximum scale of
     * active contributors so incremental totals match a fresh {@link BigDecimal#add} scan.
     */
    private void removeCostLocked(MoneyAmount estimated) {
        if (estimated == null || estimated.amount() == null) {
            return;
        }
        String currency = normalizeCurrency(estimated);
        Integer prevCount = costCountByCurrency.get(currency);
        if (prevCount == null || prevCount <= 1) {
            costCountByCurrency.remove(currency);
            costByCurrency.remove(currency);
            costScaleCountsByCurrency.remove(currency);
            return;
        }
        BigDecimal amount = estimated.amount();
        costCountByCurrency.put(currency, prevCount - 1);
        BigDecimal nextTotal = costByCurrency.get(currency).subtract(amount);
        TreeMap<Integer, Integer> scaleCounts = costScaleCountsByCurrency.get(currency);
        if (scaleCounts != null) {
            int removedScale = amount.scale();
            Integer scaleCount = scaleCounts.get(removedScale);
            if (scaleCount != null) {
                if (scaleCount <= 1) {
                    scaleCounts.remove(removedScale);
                } else {
                    scaleCounts.put(removedScale, scaleCount - 1);
                }
            }
            if (!scaleCounts.isEmpty()) {
                int maxScale = scaleCounts.lastKey();
                if (nextTotal.scale() != maxScale) {
                    // Exact because every remaining addend has scale <= maxScale.
                    nextTotal = nextTotal.setScale(maxScale, RoundingMode.UNNECESSARY);
                }
            }
        }
        costByCurrency.put(currency, nextTotal);
    }

    private static String normalizeCurrency(MoneyAmount estimated) {
        String raw = estimated.currency();
        return raw == null || raw.isBlank() ? "USD" : raw.strip().toUpperCase(Locale.ROOT);
    }

    /**
     * Safely purges up to {@code batchSize} sessions archived strictly before {@code cutoff},
     * skipping sessions with non-terminal runs, open suspensions, {@code OUTCOME_UNKNOWN} intents,
     * or non-terminal/unarchived child references.
     *
     * <p>Snapshots per-stripe {@code admissionEpochs} before the single O(S) pass so the lock
     * re-check skips rescanning all sessions unless a concurrent child-referencing insertion
     * raced on that parent's stripe.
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
        long[] scanEpochs = new long[LOCK_STRIPES];
        for (int index = 0; index < LOCK_STRIPES; index++) {
            scanEpochs[index] = admissionEpochs.get(index);
        }
        List<SessionSnapshot> candidates = new ArrayList<>();
        Set<SessionKey> protectedParents = new HashSet<>();
        for (SessionState state : sessions.values()) {
            SessionSnapshot snap = state.snapshot();
            if (snap.archivedAt() != null && snap.archivedAt().isBefore(cutoff)) {
                candidates.add(snap);
            }
            state.collectProtectedParentKeys(protectedParents, cutoff);
        }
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
            boolean removed;
            int stripe = stripeFor(candidateKey);
            synchronized (admissionLocks[stripe]) {
                // Only re-scan when a new child-referencing run committed on this stripe after the
                // initial snapshot pass; otherwise the O(S) pass already observed every edge.
                boolean childAddedSinceScan = admissionEpochs.get(stripe) != scanEpochs[stripe];
                if (childAddedSinceScan && hasProtectedChild(candidateKey, cutoff)) {
                    removed = false;
                } else {
                    boolean[] deleted = {false};
                    sessions.compute(candidateKey, (ignored, state) -> {
                        if (state != null) {
                            synchronized (state) {
                                if (state.isEligibleForRetentionPurge(cutoff)) {
                                    recordSessionRemoved(state);
                                    deleted[0] = true;
                                    return null;
                                }
                            }
                        }
                        return state;
                    });
                    removed = deleted[0];
                }
            }
            if (removed) {
                purged++;
            } else {
                skipped++;
            }
        }
        return new RetentionBatchResult(inspected, purged, skipped);
    }

    private boolean hasProtectedChild(SessionKey parentKey, Instant cutoff) {
        Set<SessionKey> protectedParents = new HashSet<>();
        for (SessionState state : sessions.values()) {
            SessionSnapshot snap = state.snapshot();
            if (!snap.key().tenantId().equals(parentKey.tenantId())
                    || !snap.key().userId().equals(parentKey.userId())) {
                continue;
            }
            state.collectProtectedParentKeys(protectedParents, cutoff);
            if (protectedParents.contains(parentKey)) {
                return true;
            }
        }
        return false;
    }

    private int countActiveChildren(SessionKey parentKey, String parentRunId) {
        int count = 0;
        for (SessionState state : sessions.values()) {
            SessionSnapshot snapshot = state.snapshot();
            if (!snapshot.key().tenantId().equals(parentKey.tenantId())
                    || !snapshot.key().userId().equals(parentKey.userId())) {
                continue;
            }
            for (StoredRun run : state.runs()) {
                if (parentKey.sessionId().equals(run.parentSessionId())
                        && parentRunId.equals(run.parentRunId())
                        && ChildRunAdmission.isAdmissionActive(run.state())) {
                    count++;
                }
            }
        }
        return count;
    }

    private <T> T mutate(SessionKey key, Function<SessionState, T> action) {
        return action.apply(requireState(key));
    }

    private SessionState requireState(SessionKey key) {
        Objects.requireNonNull(key, "key");
        SessionState state = sessions.get(key);
        if (state == null) {
            throw new SessionNotFoundException(key.sessionId());
        }
        return state;
    }

    /** Acquires two lock stripes strictly in ascending index order to prevent deadlocks. */
    private <T> T withOrderedLocks(SessionKey first, SessionKey second, Supplier<T> action) {
        int firstStripe = stripeFor(first);
        int secondStripe = stripeFor(second);
        int low = Math.min(firstStripe, secondStripe);
        int high = Math.max(firstStripe, secondStripe);
        synchronized (admissionLocks[low]) {
            if (low == high) {
                return action.get();
            }
            synchronized (admissionLocks[high]) {
                return action.get();
            }
        }
    }

    private static int stripeFor(SessionKey key) {
        return Math.floorMod(key.hashCode(), LOCK_STRIPES);
    }

    private static Object[] createLocks() {
        Object[] locks = new Object[LOCK_STRIPES];
        for (int index = 0; index < locks.length; index++) {
            locks[index] = new Object();
        }
        return locks;
    }

    private static String normalize(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }
}
