/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Single-session aggregate enforcing all Ja 1.0 concurrency, fencing, idempotency, and closure
 * invariants in one shared place.
 *
 * <p>Both {@link InMemoryAgentStore} and {@code JsonlAgentStore} execute every transition
 * through this monitor-guarded facade so their observable semantics remain 100% identical.
 * State ownership is split across {@link SessionTreeState}, {@link SessionRunState}, and
 * {@link SessionSuspensionState}, all guarded by this aggregate's intrinsic lock so cross-domain
 * checks and mutations remain atomic.
 *
 * <p>Low-level storage-kernel API shared across modules with {@code ja-store-local}; application
 * callers should interact with {@link io.github.kongweiguang.ja.agent.store.AgentStore} instead.
 *
 * @author kongweiguang
 */
public final class SessionState {
    /** Reserved actor identity accepted by the store for trusted clock-driven expirations. */
    static final String SYSTEM_EXPIRY_ACTOR = "system:expiry";

    private final SessionTreeState tree;
    private final SessionSuspensionState suspensions;
    private final SessionRunState runs;

    /** Creates state from an existing header during JSONL replay using UTC system clock. */
    public SessionState(SessionSnapshot snapshot) {
        this(snapshot, Clock.systemUTC());
    }

    /** Creates state from an existing header during JSONL replay with an explicit clock. */
    public SessionState(SessionSnapshot snapshot, Clock clock) {
        this.tree = new SessionTreeState(snapshot, clock);
        this.suspensions = new SessionSuspensionState();
        this.runs = new SessionRunState(this.tree, this.suspensions);
    }

    /** Creates a brand-new empty version-zero session state using UTC system clock. */
    public static SessionState create(SessionKey key, String title, Map<String, String> metadata) {
        return create(key, title, metadata, Clock.systemUTC());
    }

    /** Creates a brand-new empty version-zero session state with an explicit clock. */
    public static SessionState create(
            SessionKey key, String title, Map<String, String> metadata, Clock clock) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(clock, "clock");
        Instant now = SessionTreeState.nowMillis(clock);
        return new SessionState(
                new SessionSnapshot(key, 0L, null, null, title, metadata, now, now, null), clock);
    }

    /** Builds and validates a child session state from one prepared {@link ChildRunAdmission}. */
    public static ChildBuildResult fromChildAdmission(ChildRunAdmission admission) {
        return fromChildAdmission(admission, Clock.systemUTC());
    }

    /** Builds and validates a child session state from one prepared {@link ChildRunAdmission}. */
    public static ChildBuildResult fromChildAdmission(ChildRunAdmission admission, Clock clock) {
        Objects.requireNonNull(admission, "admission");
        Objects.requireNonNull(clock, "clock");
        SessionSnapshot target = admission.snapshot();
        SessionState state = new SessionState(new SessionSnapshot(
                target.key(),
                0L,
                null,
                null,
                target.title(),
                target.metadata(),
                target.createdAt(),
                target.createdAt(),
                null), clock);
        List<SessionEntry> validatedEntries = state.tree.validateEntries(
                0L, null, admission.initialBatch().entries());
        state.tree.validateAttachments(admission.initialBatch().attachments(), validatedEntries);
        state.tree.applyAttachments(admission.initialBatch().attachments());
        SessionSnapshot updated = state.tree.applyEntriesAndSlot(
                validatedEntries, admission.initialRun().runId(), target.updatedAt());
        if (!updated.equals(target)) {
            throw JaException.protocolError("Prepared child snapshot does not match its entry chain");
        }
        List<JournalEvent> events = state.runs.initChildRun(
                admission.operationKey(),
                admission.requestFingerprint(),
                admission.initialRun(),
                admission.initialCheckpoint(),
                admission.events(),
                target.updatedAt());
        return new ChildBuildResult(state, validatedEntries, events);
    }

    /** Creates a seeded child session from a frozen parent context seed without starting a run. */
    public static SeededBuildResult seeded(
            SessionKey childKey,
            String title,
            Map<String, String> metadata,
            InitialContextSeed seed,
            List<StoredAttachment> attachments) {
        return seeded(childKey, title, metadata, seed, attachments, Clock.systemUTC());
    }

    /** Creates a seeded child session with an explicit clock matching the owning store. */
    public static SeededBuildResult seeded(
            SessionKey childKey,
            String title,
            Map<String, String> metadata,
            InitialContextSeed seed,
            List<StoredAttachment> attachments,
            Clock clock) {
        Objects.requireNonNull(childKey, "childKey");
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(seed, "seed");
        Objects.requireNonNull(clock, "clock");
        List<StoredAttachment> explicitAttachments = List.copyOf(
                Objects.requireNonNull(attachments, "attachments"));
        seed.validateTargetSession(childKey);
        Instant now = SessionTreeState.nowMillis(clock);
        SessionState state = new SessionState(
                new SessionSnapshot(childKey, 0L, null, null, title, metadata, now, now, null),
                clock);
        SessionTreeState.SeededPayload payload =
                SessionTreeState.buildSeededPayload(childKey, seed, explicitAttachments);
        List<SessionEntry> validatedEntries = state.tree.validateEntries(0L, null, payload.entries());
        state.tree.validateAttachments(payload.attachments(), validatedEntries);
        state.tree.applyAttachments(payload.attachments());
        state.tree.applyEntriesAndSlot(validatedEntries, null, now);
        return new SeededBuildResult(state, validatedEntries, payload.attachments());
    }

    /** Returns the current immutable session header snapshot. */
    public synchronized SessionSnapshot snapshot() {
        return tree.snapshot();
    }

    /** Returns all append-only entries in insertion order. */
    public synchronized List<SessionEntry> entries() {
        return tree.entries();
    }

    /** Returns the complete session tree projection for inspection or maintenance. */
    public synchronized SessionTree readTree() {
        return tree.readTree();
    }

    /**
     * Reads the header and effective active path from the most recent valid compaction boundary
     * through the current tip at one consistent snapshot revision.
     */
    public synchronized SessionReadView readActive() {
        return tree.readActive();
    }

    /** Moves only the active tip pointer without copying history. */
    public synchronized SessionSnapshot branch(long expectedVersion, String targetEntryId) {
        ensureNotBusyForHeaderMutation();
        return tree.branch(expectedVersion, targetEntryId);
    }

    /** Updates session title and metadata with optimistic-lock comparison. */
    public synchronized SessionSnapshot updateMetadata(
            long expectedVersion, String title, Map<String, String> metadata) {
        ensureNotBusyForHeaderMutation();
        return tree.updateMetadata(expectedVersion, title, metadata);
    }

    /** Marks an idle session archived at {@code now}, returning the current header when already archived. */
    public synchronized SessionSnapshot archive(Instant now) {
        Objects.requireNonNull(now, "now");
        ensureIdleForMaintenance();
        return tree.archive(now);
    }

    /** Rejects delete, purge, or archive whenever the session owns any active or non-terminal run. */
    public synchronized void ensureIdleForMaintenance() {
        SessionSnapshot snapshot = tree.snapshot();
        if (snapshot.activeRunId() != null || runs.hasNonTerminalRun()) {
            throw new SessionBusyException(snapshot.sessionId());
        }
    }

    /**
     * Checks whether this session can be permanently purged by retention maintenance.
     *
     * <p>Requires an archive timestamp strictly before {@code cutoff}, no active run slot, only
     * terminal runs, no open suspension batches, and no unresolved {@code OUTCOME_UNKNOWN} tool
     * intents. Parent-child cross-session references are validated separately by the owning store.
     */
    public synchronized boolean isEligibleForRetentionPurge(Instant cutoff) {
        Objects.requireNonNull(cutoff, "cutoff");
        SessionSnapshot snapshot = tree.snapshot();
        if (snapshot.archivedAt() == null || !snapshot.archivedAt().isBefore(cutoff)) {
            return false;
        }
        if (snapshot.activeRunId() != null) {
            return false;
        }
        return !runs.hasNonTerminalRun()
                && !suspensions.hasNonTerminalSuspension()
                && !runs.hasOutcomeUnknownIntent();
    }

    /**
     * Collects parent session keys that cannot be purged because this session contains a child run
     * that is either non-terminal, unarchived, or archived at or after {@code cutoff}.
     */
    public synchronized void collectProtectedParentKeys(Set<SessionKey> protectedParents, Instant cutoff) {
        Objects.requireNonNull(protectedParents, "protectedParents");
        Objects.requireNonNull(cutoff, "cutoff");
        runs.collectProtectedParentKeys(tree.snapshot(), protectedParents, cutoff);
    }

    /** Finds a stored attachment copy by id (memory store path). */
    public synchronized Optional<StoredAttachment> findAttachment(String attachmentId) {
        return tree.findAttachment(attachmentId);
    }

    /** Finds attachment metadata reference by id (JSONL store path). */
    public synchronized Optional<AttachmentRef> findAttachmentRef(String attachmentId) {
        return tree.findAttachmentRef(attachmentId);
    }

    /** Finds one run record by id. */
    public synchronized Optional<StoredRun> findRun(String runId) {
        return runs.findRun(runId);
    }

    /** Lists all runs belonging to this session in creation-time then run-id order. */
    public synchronized List<StoredRun> listRuns() {
        return runs.listRuns();
    }

    /** Returns an unsorted snapshot of all runs in this session. */
    public synchronized List<StoredRun> runs() {
        return runs.runs();
    }

    /** Finds the latest durable checkpoint for {@code runId}. */
    public synchronized Optional<RunCheckpoint> findCheckpoint(String runId) {
        return runs.findCheckpoint(runId);
    }

    /** Finds frozen intents for one batch in original {@code callIndex} order. */
    public synchronized List<ToolIntent> findIntents(String runId, String batchId) {
        return runs.findIntents(runId, batchId);
    }

    /** Finds all tool intents persisted for one run in deterministic batch/callIndex order. */
    public synchronized List<ToolIntent> findAllIntents(String runId) {
        return runs.findAllIntents(runId);
    }

    /** Finds the open ({@code OPEN} or {@code READY}) suspension batch for {@code runId}. */
    public synchronized Optional<SuspensionBatch> findOpenSuspension(String runId) {
        return suspensions.findOpenSuspension(runId);
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    public synchronized Optional<SuspensionBatch> findBatch(String runId, String batchId) {
        return suspensions.findBatch(runId, batchId);
    }

    /** Returns the highest assigned journal cursor for {@code runId}, or {@code 0L} if empty. */
    public synchronized long highWatermark(String runId) {
        return runs.highWatermark(runId);
    }

    /** Reads up to {@code limit} journal events strictly after {@code afterCursor}. */
    public synchronized List<JournalEvent> readJournalAfter(String runId, long afterCursor, int limit) {
        return runs.readJournalAfter(runId, afterCursor, limit);
    }

    /** Checks an operation binding (including resolution-prefixed keys) for idempotent replay. */
    public synchronized Optional<OperationBinding> findOperation(String operationKey) {
        return runs.findOperation(operationKey);
    }

    /** Builds a {@link CommitResult} for an existing operation replay without mutating state. */
    public synchronized CommitResult replayResult(String runId) {
        return runs.replayResult(runId);
    }

    /** Collects runs in this session eligible for lease claim/recovery strictly after {@code after}. */
    public synchronized List<StoredRun> findRecoverable(Instant now, RecoveryCursor after) {
        return runs.findRecoverable(now, after);
    }

    /** Collects overdue pending suspension items in {@code OPEN} batches strictly after {@code after}. */
    public synchronized List<DueSuspension> findDue(Instant now, DueSuspensionCursor after) {
        return suspensions.findDue(now, after);
    }

    /** Collects pending items of {@code kind} inside {@code OPEN} batches strictly after {@code after}. */
    public synchronized List<DueSuspension> findOpenByKind(SuspensionKind kind, DueSuspensionCursor after) {
        return suspensions.findOpenByKind(kind, after);
    }

    /** Enqueues a durable per-run command idempotently by {@code (runKey, operationKey)}. */
    public synchronized RunCommandAck enqueueCommand(RunCommand command) {
        return runs.enqueueCommand(command);
    }

    /** Lists unconsumed commands for {@code runKey} in deterministic creation order. */
    public synchronized List<RunCommand> pollPendingCommands(
            RunKey runKey, RunCommandKind kind, int limit) {
        return runs.pollPendingCommands(runKey, kind, limit);
    }

    /** Marks the supplied command IDs consumed under an active verified execution fence. */
    public synchronized List<RunCommand> markCommandsConsumed(
            RunKey runKey, ExecutionFence fence, List<String> commandIds, Instant now) {
        return runs.markCommandsConsumed(runKey, fence, commandIds, now);
    }

    /** Replays one {@code run-command} record from JSONL. */
    public synchronized void replayRunCommand(RunCommand command) {
        runs.replayRunCommand(command);
    }

    /** Replays one {@code run-command-consumed} record from JSONL. */
    public synchronized void replayCommandsConsumed(
            String runId, List<String> commandIds, Instant consumedAt) {
        runs.replayCommandsConsumed(runId, commandIds, consumedAt);
    }

    /** Atomically starts a new run or replays an already-bound idempotent operation. */
    public synchronized StartDelta start(StartRunCommand command) {
        return runs.start(command);
    }

    /** Attempts to claim execution ownership with a strictly incremented fencing generation. */
    public synchronized Optional<StoredRun> claim(
            RunKey runKey, String ownerId, Instant now, Instant leaseUntil) {
        return runs.claim(runKey, ownerId, now, leaseUntil);
    }

    /** Renews an active, unexpired lease strictly matching {@code fence.ownerId()} and {@code fence.generation()}. */
    public synchronized RenewOutcome renew(RunKey runKey, ExecutionFence fence, Instant newLeaseUntil) {
        return runs.renew(runKey, fence, newLeaseUntil);
    }

    /** Durably records a monotonic cancellation intent following the run transition rules. */
    public synchronized CancelDelta requestCancel(CancelRequest request) {
        return runs.requestCancel(request);
    }

    /** Executes one atomic {@link RunCommit} transaction after full pre-mutation validation. */
    public synchronized CommitDelta commit(RunCommit commit) {
        return runs.commit(commit);
    }

    /**
     * Atomically records one submission or clock-driven expiry against {@code batchId}.
     *
     * <p>External callers must validate user submissions before invoking the store because this
     * port method also serves trusted runtime completion of child-wait items.
     */
    public synchronized SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        return suspensions.submit(runKey, batchId, submission, now);
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch for {@code runKey}. */
    public synchronized Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        return suspensions.cancelOpen(runKey, actor, reason, now);
    }

    /** Replays one {@code snapshot} header mutation from JSONL. */
    public synchronized void replaySnapshot(SessionSnapshot restored) {
        tree.replaySnapshot(restored);
    }

    /** Replays one seeded {@code entries} batch from JSONL. */
    public synchronized void replayEntries(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments) {
        tree.replayEntries(loggedSnapshot, loggedEntries, loggedAttachments);
    }

    /** Replays one atomic {@code run-start} record from JSONL. */
    public synchronized void replayRunStart(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments,
            String operationKey,
            String requestFingerprint,
            StoredRun loggedRun,
            RunCheckpoint loggedCheckpoint,
            List<JournalEvent> loggedEvents) {
        runs.replayRunStart(
                loggedSnapshot,
                loggedEntries,
                loggedAttachments,
                operationKey,
                requestFingerprint,
                loggedRun,
                loggedCheckpoint,
                loggedEvents);
    }

    /** Replays a {@code run-claim} or {@code run-renew} record from JSONL. */
    public synchronized void replayRunLease(StoredRun loggedRun) {
        runs.replayRunLease(loggedRun);
    }

    /** Replays one atomic {@code run-commit} record from JSONL. */
    public synchronized void replayRunCommit(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments,
            StoredRun loggedRun,
            RunCheckpoint loggedCheckpoint,
            boolean clearCheckpoint,
            List<ToolIntent> loggedIntents,
            List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents,
            String resolutionOperationKey,
            String resolutionFingerprint) {
        runs.replayRunCommit(
                loggedSnapshot,
                loggedEntries,
                loggedAttachments,
                loggedRun,
                loggedCheckpoint,
                clearCheckpoint,
                loggedIntents,
                loggedSuspensions,
                loggedEvents,
                resolutionOperationKey,
                resolutionFingerprint);
    }

    /** Replays one {@code suspension-submit} record from JSONL. */
    public synchronized void replaySuspensionSubmit(SuspensionBatch loggedBatch) {
        suspensions.replaySuspensionSubmit(loggedBatch);
    }

    /** Replays one atomic {@code run-cancel} record from JSONL. */
    public synchronized void replayRunCancel(
            SessionSnapshot loggedSnapshot,
            StoredRun loggedRun,
            boolean clearCheckpoint,
            List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents) {
        runs.replayRunCancel(
                loggedSnapshot, loggedRun, clearCheckpoint, loggedSuspensions, loggedEvents);
    }

    synchronized List<AttachmentRef> attachmentRefsList() {
        return tree.attachmentRefsList();
    }

    synchronized Map<String, OperationBinding> operationsSnapshot() {
        return runs.operationsSnapshot();
    }

    synchronized List<SessionRunState.StoredResolution> resolutionsSnapshot() {
        return runs.resolutionsSnapshot();
    }

    synchronized Map<String, RunCheckpoint> checkpointsSnapshot() {
        return runs.checkpointsSnapshot();
    }

    synchronized List<ToolIntent> allIntentsSnapshot() {
        return runs.allIntentsSnapshot();
    }

    synchronized List<SuspensionBatch> allSuspensionsSnapshot() {
        return suspensions.allBatches();
    }

    synchronized List<RunCommand> allCommandsSnapshot() {
        return runs.allCommandsSnapshot();
    }

    synchronized Map<String, List<JournalEvent>> journalSnapshot() {
        return runs.journalSnapshot();
    }

    synchronized void replayStateCheckpoint(
            SessionSnapshot restoredSnapshot,
            List<SessionEntry> restoredEntries,
            List<AttachmentRef> restoredAttachments,
            Map<String, OperationBinding> restoredOperations,
            List<SessionRunState.StoredResolution> restoredResolutions,
            List<StoredRun> restoredRuns,
            Map<String, RunCheckpoint> restoredCheckpoints,
            List<ToolIntent> restoredIntents,
            List<SuspensionBatch> restoredSuspensions,
            List<RunCommand> restoredCommands,
            Map<String, List<JournalEvent>> restoredJournal) {
        tree.replayStateCheckpoint(restoredSnapshot, restoredEntries, restoredAttachments);
        suspensions.replayStateCheckpoint(restoredSuspensions);
        runs.replayStateCheckpoint(
                restoredOperations,
                restoredResolutions,
                restoredRuns,
                restoredCheckpoints,
                restoredIntents,
                restoredCommands,
                restoredJournal);
    }

    private void ensureNotBusyForHeaderMutation() {
        SessionSnapshot snapshot = tree.snapshot();
        if (snapshot.activeRunId() != null || suspensions.hasNonTerminalSuspension()) {
            throw new SessionBusyException(snapshot.sessionId());
        }
    }

    /** Composite key isolating tool-intent and suspension batches per run inside one session. */
    record RunBatchKey(String runId, String batchId) {
    }

    /** Stored idempotency binding pairing a request fingerprint with its run identity. */
    public record OperationBinding(String requestFingerprint, String runId) {
    }

    /** Renewal outcome pairing the public {@link RenewResult} with the updated run for JSONL logging. */
    public record RenewOutcome(RenewResult result, StoredRun updatedRun) {
        static RenewOutcome lost() {
            return new RenewOutcome(RenewResult.fenceLost(), null);
        }
    }

    /** Delta emitted by {@link #requestCancel(CancelRequest)} for atomic JSONL persistence. */
    public record CancelDelta(
            CancelResult result,
            boolean persisted,
            SessionSnapshot snapshot,
            StoredRun run,
            boolean clearCheckpoint,
            List<SuspensionBatch> suspensions,
            List<JournalEvent> journalEvents) {
        /** Freezes delta collections so persisted snapshots cannot mutate after emission. */
        public CancelDelta {
            suspensions = suspensions == null ? List.of() : List.copyOf(suspensions);
            journalEvents = journalEvents == null ? List.of() : List.copyOf(journalEvents);
        }
    }

    /** Delta emitted by {@link #start(StartRunCommand)} for durable JSONL persistence. */
    public record StartDelta(
            CommitResult result,
            List<SessionEntry> entries,
            List<AttachmentRef> attachmentRefs,
            List<JournalEvent> journalEvents) {
        /** Freezes delta collections so persisted snapshots cannot mutate after emission. */
        public StartDelta {
            entries = entries == null ? List.of() : List.copyOf(entries);
            attachmentRefs = attachmentRefs == null ? List.of() : List.copyOf(attachmentRefs);
            journalEvents = journalEvents == null ? List.of() : List.copyOf(journalEvents);
        }
    }

    /** Delta emitted by {@link #commit(RunCommit)} for durable JSONL persistence. */
    public record CommitDelta(
            CommitResult result,
            List<SessionEntry> entries,
            List<AttachmentRef> attachmentRefs,
            boolean clearCheckpoint,
            List<ToolIntent> intents,
            List<SuspensionBatch> suspensions,
            List<JournalEvent> journalEvents,
            String resolutionOperationKey,
            String resolutionFingerprint,
            List<String> consumedCommandIds) {
        /** Freezes delta collections so persisted snapshots cannot mutate after emission. */
        public CommitDelta {
            entries = entries == null ? List.of() : List.copyOf(entries);
            attachmentRefs = attachmentRefs == null ? List.of() : List.copyOf(attachmentRefs);
            intents = intents == null ? List.of() : List.copyOf(intents);
            suspensions = suspensions == null ? List.of() : List.copyOf(suspensions);
            journalEvents = journalEvents == null ? List.of() : List.copyOf(journalEvents);
            consumedCommandIds = consumedCommandIds == null ? List.of() : List.copyOf(consumedCommandIds);
        }
    }

    /** Prepared child session state and initial persisted artifacts. */
    public record ChildBuildResult(
            SessionState state,
            List<SessionEntry> entries,
            List<JournalEvent> journalEvents) {
        /** Freezes child artifact collections while preserving the prepared kernel state ref. */
        public ChildBuildResult {
            entries = entries == null ? List.of() : List.copyOf(entries);
            journalEvents = journalEvents == null ? List.of() : List.copyOf(journalEvents);
        }
    }

    /** Prepared seeded session state with entries and derived attachments. */
    public record SeededBuildResult(
            SessionState state,
            List<SessionEntry> entries,
            List<StoredAttachment> attachments) {
        /** Freezes seeded artifact collections while preserving the prepared kernel state ref. */
        public SeededBuildResult {
            entries = entries == null ? List.of() : List.copyOf(entries);
            attachments = attachments == null ? List.of() : List.copyOf(attachments);
        }
    }
}
