/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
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
import io.github.kongweiguang.ja.agent.store.wal.SessionIndexEntry;
import io.github.kongweiguang.ja.agent.store.wal.SessionWalRepository;
import io.github.kongweiguang.ja.agent.store.wal.StateMachineAgentStore;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Thread-safe in-memory {@link AgentStore} delegating all state-machine logic to
 * {@link StateMachineAgentStore} over a compact in-memory {@link SessionWalRepository}.
 *
 * <p>Preserves O(1) {@link #summarizeRunStates()} with exact decimal-scale rescaling, striped
 * admission locks in ascending index order for deadlock-free {@link #admitChildRun}, and
 * {@code admissionEpochs} linearizability against concurrent retention purges.
 *
 * @author kongweiguang
 */
public final class InMemoryAgentStore implements AgentStore {
    private static final int LOCK_STRIPES = 64;
    private static final RunState[] RUN_STATES = RunState.values();

    private final Clock clock;
    private final ConcurrentHashMap<SessionKey, SessionState> sessions = new ConcurrentHashMap<>();
    private final Object[] admissionLocks = createLocks();
    private final AtomicLongArray admissionEpochs = new AtomicLongArray(LOCK_STRIPES);
    private final Object summaryLock = new Object();
    private final int[] runStateCounts = new int[RUN_STATES.length];
    private final Map<String, BigDecimal> costByCurrency = new TreeMap<>();
    private final Map<String, Integer> costCountByCurrency = new HashMap<>();
    private final Map<String, TreeMap<Integer, Integer>> costScaleCountsByCurrency = new HashMap<>();
    private final StateMachineAgentStore delegate;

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
        this.delegate = new StateMachineAgentStore(new MemoryWalRepository());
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

    @Override
    public RunStateSummary summarizeRunStates() {
        return delegate.summarizeRunStates();
    }

    /** Computes the O(1) run-state and exact per-currency cost summary under {@code summaryLock}. */
    private RunStateSummary computeSummary() {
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

    private final class MemoryWalRepository implements SessionWalRepository {
        @Override
        public Clock clock() {
            return clock;
        }

        @Override
        public boolean persistsWalLines() {
            return false;
        }

        @Override
        public <T> T withSessionLock(SessionKey key, Function<SessionHandle, T> action) {
            Objects.requireNonNull(key, "key");
            Object[] result = new Object[1];
            sessions.compute(key, (ignored, existing) -> {
                SessionState[] slot = {existing};
                boolean[] deleted = {false};
                SessionHandle handle = new SessionHandle() {
                    @Override
                    public SessionKey key() {
                        return key;
                    }

                    @Override
                    public boolean exists() {
                        return slot[0] != null;
                    }

                    @Override
                    public Optional<SessionState> loadForRead() {
                        return Optional.ofNullable(slot[0]);
                    }

                    @Override
                    public Optional<SessionState> loadForMutation() {
                        return Optional.ofNullable(slot[0]);
                    }

                    @Override
                    public void create(
                            SessionState state, String headerLine, List<StoredAttachment> attachments) {
                        slot[0] = state;
                    }

                    @Override
                    public void append(
                            SessionState state, List<String> walLines, List<StoredAttachment> attachments) {
                        slot[0] = state;
                    }

                    @Override
                    public void rewrite(
                            SessionState state, List<String> walLines, List<StoredAttachment> attachments) {
                        slot[0] = state;
                    }

                    @Override
                    public void delete() {
                        if (slot[0] != null) {
                            recordSessionRemoved(slot[0]);
                            slot[0] = null;
                        }
                        deleted[0] = true;
                    }
                };
                if (existing != null) {
                    synchronized (existing) {
                        result[0] = action.apply(handle);
                    }
                } else {
                    result[0] = action.apply(handle);
                }
                return deleted[0] ? null : slot[0];
            });
            @SuppressWarnings("unchecked")
            T value = (T) result[0];
            return value;
        }

        @Override
        public <T> T withSessionLockReadOnly(SessionKey key, Function<SessionHandle, T> action) {
            Objects.requireNonNull(key, "key");
            SessionHandle handle = new ReadOnlyHandle(key, sessions.get(key));
            return action.apply(handle);
        }

        @Override
        public <T> T withChildAdmissionLock(
                SessionKey parentKey,
                SessionKey childKey,
                BiFunction<SessionHandle, SessionHandle, T> action) {
            int firstStripe = stripeFor(parentKey);
            int secondStripe = stripeFor(childKey);
            int low = Math.min(firstStripe, secondStripe);
            int high = Math.max(firstStripe, secondStripe);
            SessionHandle parentHandle = new DetachedHandle(parentKey);
            SessionHandle childHandle = new DetachedHandle(childKey);
            synchronized (admissionLocks[low]) {
                if (low == high) {
                    return action.apply(parentHandle, childHandle);
                }
                synchronized (admissionLocks[high]) {
                    return action.apply(parentHandle, childHandle);
                }
            }
        }

        @Override
        public <T> T withAdmissionGuard(SessionKey key, Supplier<T> action) {
            synchronized (admissionLocks[stripeFor(key)]) {
                return action.get();
            }
        }

        @Override
        public Object captureAdmissionSnapshot() {
            long[] scanEpochs = new long[LOCK_STRIPES];
            for (int index = 0; index < LOCK_STRIPES; index++) {
                scanEpochs[index] = admissionEpochs.get(index);
            }
            return scanEpochs;
        }

        @Override
        public <T> T withRetentionPurgeGuard(
                SessionKey candidateKey, Object scanSnapshot, Function<Boolean, T> action) {
            long[] scanEpochs = (long[]) scanSnapshot;
            int stripe = stripeFor(candidateKey);
            synchronized (admissionLocks[stripe]) {
                boolean childAddedSinceScan =
                        scanEpochs == null || admissionEpochs.get(stripe) != scanEpochs[stripe];
                return action.apply(childAddedSinceScan);
            }
        }

        @Override
        public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
            SessionState state = sessions.get(key);
            return state == null ? Optional.empty() : state.findAttachment(attachmentId);
        }

        @Override
        public List<SessionIndexEntry> listSessionIndex() {
            List<SessionIndexEntry> index = new ArrayList<>(sessions.size());
            for (SessionState state : sessions.values()) {
                index.add(SessionIndexEntry.fromState(state));
            }
            return index;
        }

        @Override
        public Optional<RunStateSummary> fastRunStateSummary() {
            return Optional.of(computeSummary());
        }

        @Override
        public void onRunAdded(StoredRun run) {
            recordRunAdded(run);
            if (run.parentSessionId() != null) {
                SessionKey parentKey = new SessionKey(
                        run.sessionKey().tenantId(), run.sessionKey().userId(), run.parentSessionId());
                admissionEpochs.incrementAndGet(stripeFor(parentKey));
            }
        }

        @Override
        public void onRunChanged(StoredRun before, StoredRun after) {
            recordRunTransition(before, after);
        }
    }

    private static final class ReadOnlyHandle implements SessionWalRepository.SessionHandle {
        private final SessionKey key;
        private final SessionState state;

        private ReadOnlyHandle(SessionKey key, SessionState state) {
            this.key = key;
            this.state = state;
        }

        @Override
        public SessionKey key() {
            return key;
        }

        @Override
        public boolean exists() {
            return state != null;
        }

        @Override
        public Optional<SessionState> loadForRead() {
            return Optional.ofNullable(state);
        }

        @Override
        public Optional<SessionState> loadForMutation() {
            throw new UnsupportedOperationException("Cannot mutate through a read-only handle");
        }

        @Override
        public void create(SessionState created, String headerLine, List<StoredAttachment> attachments) {
            throw new UnsupportedOperationException("Cannot create through a read-only handle");
        }

        @Override
        public void append(
                SessionState updated, List<String> walLines, List<StoredAttachment> attachments) {
            throw new UnsupportedOperationException("Cannot append through a read-only handle");
        }

        @Override
        public void rewrite(
                SessionState updated, List<String> walLines, List<StoredAttachment> attachments) {
            throw new UnsupportedOperationException("Cannot rewrite through a read-only handle");
        }

        @Override
        public void delete() {
            throw new UnsupportedOperationException("Cannot delete through a read-only handle");
        }
    }

    /** Handle used during {@link SessionWalRepository#withChildAdmissionLock} without holding bin locks. */
    private final class DetachedHandle implements SessionWalRepository.SessionHandle {
        private final SessionKey key;

        private DetachedHandle(SessionKey key) {
            this.key = key;
        }

        @Override
        public SessionKey key() {
            return key;
        }

        @Override
        public boolean exists() {
            return sessions.containsKey(key);
        }

        @Override
        public Optional<SessionState> loadForRead() {
            return Optional.ofNullable(sessions.get(key));
        }

        @Override
        public Optional<SessionState> loadForMutation() {
            return Optional.ofNullable(sessions.get(key));
        }

        @Override
        public void create(SessionState created, String headerLine, List<StoredAttachment> attachments) {
            insertAbsent(created);
        }

        @Override
        public void append(
                SessionState updated, List<String> walLines, List<StoredAttachment> attachments) {
            throw new UnsupportedOperationException("Cannot append through a detached admission handle");
        }

        @Override
        public void rewrite(
                SessionState updated, List<String> walLines, List<StoredAttachment> attachments) {
            insertAbsent(updated);
        }

        @Override
        public void delete() {
            sessions.compute(key, (ignored, existing) -> {
                if (existing != null) {
                    synchronized (existing) {
                        recordSessionRemoved(existing);
                    }
                }
                return null;
            });
        }

        private void insertAbsent(SessionState state) {
            sessions.compute(key, (ignored, existing) -> {
                if (existing != null) {
                    throw new SessionConflictException(
                            key.sessionId(), 0L, existing.snapshot().version());
                }
                return state;
            });
        }
    }
}
