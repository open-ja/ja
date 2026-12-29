/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Routes {@code steer}, {@code followUp}, and {@code cancel} commands, enforces queue ownership and final-boundary sealing, and manages deferred command acknowledgements.
 *
 * @author kongweiguang
 */
final class SessionCommandCoordinator {
    private final AgentSession session;
    private final SessionObserverRegistry state;
    private final Map<String, Deque<String>> pendingSteeringCommandIds = new LinkedHashMap<>();
    private final Map<String, Deque<String>> pendingFollowUpCommandIds = new LinkedHashMap<>();

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionCommandCoordinator(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /**
     * Requests durable cancellation for {@code runId} in this session and signals any locally
     * executing run handle so in-flight model or tool calls unwind cooperatively.
     *
     * @param runId run identifier belonging to this session
     * @param request durable cancellation request whose run key must match this session and run
     * @return authoritative cancellation result reported by the store
     */
    public CancelResult cancel(String runId, CancelRequest request) {
        if (runId == null || runId.isBlank()) {
            throw JaException.invalidArgument("runId cannot be blank");
        }
        Objects.requireNonNull(request, "request");
        RunKey expectedKey = RunKey.of(session.key, runId);
        if (!expectedKey.equals(request.runKey())) {
            throw JaException.invalidArgument(
                    "CancelRequest runKey must match session '" + session.sessionId()
                            + "' and run '" + runId + "'");
        }
        String safeReason = SensitiveDataSanitizer.sanitizeDiagnostic(
                SessionAbortCoordinator.normalizeAbortReason(request.reason()), AgentSession.MAX_DIAGNOSTIC_CHARS);
        CancelRequest sanitized = new CancelRequest(
                expectedKey, request.operationKey(), request.actor(), safeReason);
        CancelResult result = session.deps.runStore().requestCancel(sanitized);
        if (result.terminal() || result.state() == RunState.SUSPENDED) {
            session.deps.cancelScheduledDeadlines().accept(expectedKey);
        }
        if (!result.terminal()) {
            session.abortCoordinator.cancelLocallyActiveRun(expectedKey, safeReason);
        }
        return result;
    }

    /**
     * Requests durable and cooperative cancellation for a child run owned by {@code parentRunId}
     * inside this session.
     *
     * @param parentRunId parent run identifier belonging to this session
     * @param childRunId target child run identifier matching {@code request.runKey().runId()}
     * @param request durable cancellation request targeting the child run
     * @return authoritative cancellation result reported by the execution store
     */
    public CancelResult cancelChild(String parentRunId, String childRunId, CancelRequest request) {
        if (parentRunId == null || parentRunId.isBlank()) {
            throw JaException.invalidArgument("parentRunId cannot be blank");
        }
        if (childRunId == null || childRunId.isBlank()) {
            throw JaException.invalidArgument("childRunId cannot be blank");
        }
        Objects.requireNonNull(request, "request");
        if (!childRunId.equals(request.runKey().runId())) {
            throw JaException.invalidArgument(
                    "CancelRequest runKey must match childRunId '" + childRunId + "'");
        }
        return session.deps.subRunExecutor().cancelChild(RunKey.of(session.key, parentRunId), request);
    }

    /**
     * Persists a durable {@link RunCommandKind#PAUSE} command for {@code runId}. The active
     * execution segment honors the pause at its next safe phase boundary, releases its lease and
     * thread, and emits {@code AgentEvent.RunPaused}.
     */
    public RunCommandAck pause(String runId, String actor, String reason) {
        if (runId == null || runId.isBlank()) {
            throw JaException.invalidArgument("runId cannot be blank");
        }
        RunKey runKey = RunKey.of(session.key, runId);
        String effectiveActor = actor == null || actor.isBlank() ? "session" : actor;
        String safeReason = reason == null
                ? ""
                : SensitiveDataSanitizer.sanitizeDiagnostic(reason, AgentSession.MAX_DIAGNOSTIC_CHARS);
        String commandId = UUID.randomUUID().toString();
        RunCommand command = new RunCommand(
                commandId,
                runKey,
                RunCommandKind.PAUSE,
                commandId,
                null,
                effectiveActor,
                safeReason,
                session.deps.clock().instant(),
                null);
        return session.deps.runStore().enqueueCommand(command);
    }

    /**
     * Persists a durable {@link RunCommandKind#RESUME} command for {@code runId} and immediately
     * wakes execution if the run is already parked in {@link RunState#PAUSED}.
     */
    public RunCommandAck resume(String runId, String actor, String reason) {
        if (runId == null || runId.isBlank()) {
            throw JaException.invalidArgument("runId cannot be blank");
        }
        RunKey runKey = RunKey.of(session.key, runId);
        String effectiveActor = actor == null || actor.isBlank() ? "session" : actor;
        String safeReason = reason == null
                ? ""
                : SensitiveDataSanitizer.sanitizeDiagnostic(reason, AgentSession.MAX_DIAGNOSTIC_CHARS);
        String commandId = UUID.randomUUID().toString();
        RunCommand command = new RunCommand(
                commandId,
                runKey,
                RunCommandKind.RESUME,
                commandId,
                null,
                effectiveActor,
                safeReason,
                session.deps.clock().instant(),
                null);
        RunCommandAck ack = session.deps.runStore().enqueueCommand(command);
        if (ack.currentState() == RunState.PAUSED) {
            session.resumeCoordinator.resumePausedRun(runKey);
        }
        return ack;
    }

    /** Enqueues one inner-loop steering message; rejected while a suspension owns the session. */
    public void steer(UserMessage message) {
        Objects.requireNonNull(message, "message");
        UserMessage effectiveMessage = applyInputGuardrails(null, InputGuardContext.SOURCE_STEER, message);
        session.runStarter.validateAndDecodeAttachments(List.of(effectiveMessage), session.profileSupport.sessionOperationModel());
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            throw JaException.invalidArgument("Session is closed: " + session.sessionId());
        }
        session.profileSupport.reconcileLocalHandles();
        session.runStarter.ensureNoOpenSuspension();
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                throw JaException.invalidArgument("Session is closed: " + session.sessionId());
            }
            if (acceptsRunCommandsLocked(state.activeRun)) {
                session.steeringQueue.enqueue(effectiveMessage);
                persistAndTrackCommandLocked(state.activeRun.runKey(), RunCommandKind.STEER, effectiveMessage);
            } else if (state.activeRun != null
                    || !state.suspendedRunsById.isEmpty()
                    || !state.reconcilableRunsById.isEmpty()) {
                session.deferredSteeringQueue.enqueue(effectiveMessage);
            } else {
                transferQueueLocked(
                        session.deferredSteeringQueue::peek,
                        session.steeringQueue::enqueue,
                        () -> session.deferredSteeringQueue.drain(QueueDrainMode.ONE_AT_A_TIME));
                if (session.deferredSteeringQueue.size() > 0) {
                    session.deferredSteeringQueue.enqueue(effectiveMessage);
                } else {
                    session.steeringQueue.enqueue(effectiveMessage);
                }
            }
        }
    }

    /** Enqueues one outer-loop follow-up message; rejected while a suspension owns the session. */
    public void followUp(UserMessage message) {
        Objects.requireNonNull(message, "message");
        UserMessage effectiveMessage = applyInputGuardrails(null, InputGuardContext.SOURCE_FOLLOW_UP, message);
        session.runStarter.validateAndDecodeAttachments(List.of(effectiveMessage), session.profileSupport.sessionOperationModel());
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            throw JaException.invalidArgument("Session is closed: " + session.sessionId());
        }
        session.profileSupport.reconcileLocalHandles();
        session.runStarter.ensureNoOpenSuspension();
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                throw JaException.invalidArgument("Session is closed: " + session.sessionId());
            }
            if (acceptsRunCommandsLocked(state.activeRun)) {
                session.followUpQueue.enqueue(effectiveMessage);
                persistAndTrackCommandLocked(state.activeRun.runKey(), RunCommandKind.FOLLOW_UP, effectiveMessage);
            } else if (state.activeRun != null
                    || !state.suspendedRunsById.isEmpty()
                    || !state.reconcilableRunsById.isEmpty()) {
                session.deferredFollowUpQueue.enqueue(effectiveMessage);
            } else {
                transferQueueLocked(
                        session.deferredFollowUpQueue::peek,
                        session.followUpQueue::enqueue,
                        () -> session.deferredFollowUpQueue.drain(QueueDrainMode.ONE_AT_A_TIME));
                if (session.deferredFollowUpQueue.size() > 0) {
                    session.deferredFollowUpQueue.enqueue(effectiveMessage);
                } else {
                    session.followUpQueue.enqueue(effectiveMessage);
                }
            }
        }
    }

    /** Enqueues one steering message for the named active run before its final drain closes. */
    public void steer(String runId, UserMessage message) {
        enqueueForRun(runId, message, true);
    }

    /** Enqueues one follow-up message for the named active run before its final drain closes. */
    public void followUp(String runId, UserMessage message) {
        enqueueForRun(runId, message, false);
    }

    /**
     * Validates and enqueues a run-scoped command under the final queue-selection lock.
     *
     * @param runId active target run identity
     * @param message command payload to enqueue
     * @param steering whether to enqueue into the inner-loop steering queue
     */
    void enqueueForRun(String runId, UserMessage message, boolean steering) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(message, "message");
        String source = steering ? InputGuardContext.SOURCE_STEER : InputGuardContext.SOURCE_FOLLOW_UP;
        UserMessage effectiveMessage = applyInputGuardrails(runId, source, message);
        session.runStarter.validateAndDecodeAttachments(List.of(effectiveMessage), session.profileSupport.sessionOperationModel(runId));
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            throw new SessionConflictException(session.sessionId(), "Session is closed: " + session.sessionId());
        }
        session.profileSupport.reconcileLocalHandles();
        session.runStarter.ensureNoOpenSuspension();
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                throw new SessionConflictException(session.sessionId(), "Session is closed: " + session.sessionId());
            }
            if (state.activeRun == null
                    || !state.activeRun.runId().equals(runId)
                    || !acceptsRunCommandsLocked(state.activeRun)) {
                throw new SessionConflictException(
                        session.sessionId(),
                        "Run '" + runId + "' is no longer accepting steering or follow-up messages");
            }
            if (steering) {
                session.steeringQueue.enqueue(effectiveMessage);
                persistAndTrackCommandLocked(state.activeRun.runKey(), RunCommandKind.STEER, effectiveMessage);
            } else {
                session.followUpQueue.enqueue(effectiveMessage);
                persistAndTrackCommandLocked(state.activeRun.runKey(), RunCommandKind.FOLLOW_UP, effectiveMessage);
            }
        }
    }

    /** Evaluates configured input guardrails before taking {@code stateLock} or queuing commands. */
    private UserMessage applyInputGuardrails(String runIdHint, String source, UserMessage message) {
        List<InputGuardrail> guardrails = session.deps.inputGuardrails();
        if (guardrails.isEmpty()) {
            return message;
        }
        DefaultAgentRun<?> active;
        RunKey targetRunKey;
        synchronized (state.stateLock) {
            active = state.activeRun;
            if (runIdHint != null) {
                targetRunKey = RunKey.of(session.key, runIdHint);
            } else if (active != null) {
                targetRunKey = active.runKey();
            } else {
                targetRunKey = RunKey.of(session.key, "pre-cmd-" + UUID.randomUUID());
            }
        }
        return SessionRunStarter.evaluateInputGuardrails(
                guardrails,
                new InputGuardContext(session.key, targetRunKey.runId(), source),
                message,
                session.deps.clock(),
                event -> emitInputGuardrailEvent(targetRunKey, active, event));
    }

    /** Emits guardrail audit events onto the matching active run handle or live channel. */
    private void emitInputGuardrailEvent(
            RunKey targetRunKey, DefaultAgentRun<?> active, AgentEvent.GuardrailTriggered event) {
        if (active != null && targetRunKey.equals(active.runKey()) && !active.state().isTerminal()) {
            active.emit(event);
            return;
        }
        session.publishRunEvent(targetRunKey, event);
    }

    /**
     * Selects live commands for the active run and closes its acceptance window atomically if empty.
     *
     * @param runId active target run identity
     * @param steeringMode inner-loop drain policy
     * @param followUpMode outer-loop drain policy
     * @param allowFollowUp whether follow-up may be selected after steering
     * @param closeBoundaryIfEmpty whether an empty selection closes run-scoped command acceptance
     * @return selected pending messages by queue category
     */
    PendingQueues drainPendingCommandsForRun(
            String runId,
            QueueDrainMode steeringMode,
            QueueDrainMode followUpMode,
            boolean allowFollowUp,
            boolean closeBoundaryIfEmpty) {
        synchronized (state.stateLock) {
            if (state.activeRun == null
                    || !state.activeRun.runId().equals(runId)
                    || !acceptsRunCommandsLocked(state.activeRun)) {
                return PendingQueues.empty();
            }
            List<UserMessage> steering = session.steeringQueue.drain(steeringMode);
            List<UserMessage> followUp = List.of();
            if (steering.isEmpty() && allowFollowUp) {
                followUp = session.followUpQueue.drain(followUpMode);
            }
            if (closeBoundaryIfEmpty && steering.isEmpty() && followUp.isEmpty()) {
                state.commandBoundaryClosedRunId = runId;
            }
            return new PendingQueues(steering, followUp);
        }
    }

    /**
     * Peeks leading live commands for the active run without releasing queue capacity, optionally
     * sealing an empty acceptance boundary until durable turn persistence succeeds.
     */
    PendingQueues peekPendingCommandsForRun(
            String runId,
            QueueDrainMode steeringMode,
            QueueDrainMode followUpMode,
            boolean allowFollowUp,
            boolean closeBoundaryIfEmpty) {
        synchronized (state.stateLock) {
            if (state.activeRun == null
                    || !state.activeRun.runId().equals(runId)
                    || !acceptsRunCommandsLocked(state.activeRun)) {
                return PendingQueues.empty();
            }
            List<UserMessage> steering = session.steeringQueue.peek(steeringMode);
            List<UserMessage> followUp = List.of();
            if (steering.isEmpty() && allowFollowUp) {
                followUp = session.followUpQueue.peek(followUpMode);
            }
            if (closeBoundaryIfEmpty && steering.isEmpty() && followUp.isEmpty()) {
                state.commandBoundaryClosedRunId = runId;
            }
            return new PendingQueues(steering, followUp);
        }
    }

    /** Consumes previously peeked head messages after durable turn persistence succeeds. */
    void confirmPendingCommandsConsumedForRun(
            String runId, int steeringCount, int followUpCount) {
        if (runId == null) {
            return;
        }
        List<String> consumedIds = new ArrayList<>();
        synchronized (state.stateLock) {
            if (state.pendingCommandAck != null && state.pendingCommandAck.runId().equals(runId)) {
                state.pendingCommandAck = null;
            }
            if (!ownsCommandQueuesLocked(runId)) {
                return;
            }
            if (steeringCount > 0) {
                session.steeringQueue.consumeHead(steeringCount);
                drainCommandIdsLocked(pendingSteeringCommandIds, runId, steeringCount, consumedIds);
            }
            if (followUpCount > 0) {
                session.followUpQueue.consumeHead(followUpCount);
                drainCommandIdsLocked(pendingFollowUpCommandIds, runId, followUpCount, consumedIds);
            }
        }
        markCommandsConsumedBestEffort(RunKey.of(session.key, runId), consumedIds);
    }

    /** Reopens a closed command acceptance boundary when finalization fails without committing. */
    void reopenPendingCommandBoundaryForRun(String runId) {
        if (runId == null) {
            return;
        }
        synchronized (state.stateLock) {
            if (runId.equals(state.commandBoundaryClosedRunId)) {
                state.commandBoundaryClosedRunId = null;
            }
        }
    }

    /** Records an unresolved ambiguous turn commit for reconciliation on next durable load. */
    void deferPendingCommandAckForRun(
            String runId,
            long preCommitRevision,
            int steeringCount,
            int followUpCount,
            boolean closedBoundary) {
        if (runId == null || (!closedBoundary && steeringCount <= 0 && followUpCount <= 0)) {
            return;
        }
        synchronized (state.stateLock) {
            state.pendingCommandAck = new PendingCommandAck(
                    runId, preCommitRevision, steeringCount, followUpCount, closedBoundary);
        }
    }

    /** Reconciles any deferred ambiguous command acknowledgement against durable run revision. */
    void reconcilePendingCommandAckForRun(
            String runId, long durableRevision, boolean terminal) {
        if (runId == null) {
            return;
        }
        synchronized (state.stateLock) {
            PendingCommandAck pending = state.pendingCommandAck;
            if (pending == null || !pending.runId().equals(runId)) {
                return;
            }
            state.pendingCommandAck = null;
            if (durableRevision > pending.preCommitRevision() || terminal) {
                if (ownsCommandQueuesLocked(runId)) {
                    if (pending.steeringCount() > 0) {
                        session.steeringQueue.consumeHead(pending.steeringCount());
                    }
                    if (pending.followUpCount() > 0) {
                        session.followUpQueue.consumeHead(pending.followUpCount());
                    }
                }
            } else if ((pending.closedBoundary() || runId.equals(state.commandBoundaryClosedRunId))
                    && runId.equals(state.commandBoundaryClosedRunId)) {
                state.commandBoundaryClosedRunId = null;
            }
        }
    }

    /**
     * Returns whether a handle still owns an open command-consumption boundary under {@code stateLock}.
     *
     * @param run active handle to check
     * @return whether new run-scoped commands can still be consumed
     */
    boolean acceptsRunCommandsLocked(DefaultAgentRun<?> run) {
        return run != null
                && !run.state().isTerminal()
                && run.state() != RunState.CANCEL_REQUESTED
                && !run.runId().equals(state.commandBoundaryClosedRunId);
    }

    /** Deferred ambiguous command consumption or boundary closure pending durable reconciliation. */
    record PendingCommandAck(
            String runId,
            long preCommitRevision,
            int steeringCount,
            int followUpCount,
            boolean closedBoundary) {}

    /**
     * Returns whether {@code runId} currently owns the session's live command queues under
     * {@link SessionObserverRegistry#stateLock}, preventing stale observer/reconcilable handles from overwriting a newer
     * run's boundary or clearing its transferred commands.
     */
    /**
     * Transfers local command-queue ownership to {@code runId} under {@link SessionObserverRegistry#stateLock}, discarding
     * unconsumed run-scoped commands left by a different previous owner while preserving the same
     * run's own queues across local crash or suspension resumes.
     */
    void activateCommandQueuesLocked(String runId) {
        if (state.commandQueuesOwnerRunId != null && !state.commandQueuesOwnerRunId.equals(runId)) {
            finishRunCommandQueuesLocked(state.commandQueuesOwnerRunId);
        }
        state.commandQueuesOwnerRunId = runId;
    }

    boolean ownsCommandQueuesLocked(String runId) {
        return (state.activeRun != null && state.activeRun.runId().equals(runId))
                || (state.activeRun == null && runId.equals(state.commandQueuesOwnerRunId));
    }

    /** Appends deferred session commands to the standalone queues in FIFO order without losing overflow items. */
    void transferDeferredCommandsLocked() {
        transferQueueLocked(
                session.deferredSteeringQueue::peek,
                session.steeringQueue::enqueue,
                () -> session.deferredSteeringQueue.drain(QueueDrainMode.ONE_AT_A_TIME));
        transferQueueLocked(
                session.deferredFollowUpQueue::peek,
                session.followUpQueue::enqueue,
                () -> session.deferredFollowUpQueue.drain(QueueDrainMode.ONE_AT_A_TIME));
    }

    /** Moves queued items one-by-one, leaving overflow items in the source queue until space opens. */
    void transferQueueLocked(
            Supplier<Optional<UserMessage>> peek,
            Consumer<UserMessage> enqueue,
            Runnable removeHead) {
        while (true) {
            UserMessage next = peek.get().orElse(null);
            if (next == null) {
                return;
            }
            try {
                enqueue.accept(next);
            } catch (JaException full) {
                // Preserve accepted deferred commands until standalone queue space opens.
                return;
            }
            removeHead.run();
        }
    }

    /**
     * Discards commands owned by a finished run and transfers post-boundary session commands to the
     * standalone queue for a future run.
     *
     * @param runId finished run whose unconsumed queues must be discarded
     *
     * <p>Callers hold {@link SessionObserverRegistry#stateLock}, preserving the same order used by enqueue and final drain.
     */
    void finishRunCommandQueuesLocked(String runId) {
        if (runId.equals(state.commandQueuesFinishedRunId)) {
            return;
        }
        state.commandBoundaryClosedRunId = runId;
        state.commandQueuesFinishedRunId = runId;
        if (runId.equals(state.commandQueuesOwnerRunId)) {
            state.commandQueuesOwnerRunId = null;
        }
        if (state.pendingCommandAck != null && state.pendingCommandAck.runId().equals(runId)) {
            state.pendingCommandAck = null;
        }
        session.steeringQueue.clear();
        session.followUpQueue.clear();
        pendingSteeringCommandIds.remove(runId);
        pendingFollowUpCommandIds.remove(runId);
        transferDeferredCommandsLocked();
    }

    /**
     * Persists a run-scoped command durably after local queue capacity checks pass and tracks its
     * identifier so durable turn confirmation marks it consumed under the active execution fence.
     */
    private void persistAndTrackCommandLocked(
            RunKey runKey, RunCommandKind kind, UserMessage message) {
        String commandId = UUID.randomUUID().toString();
        RunCommand command = new RunCommand(
                commandId,
                runKey,
                kind,
                commandId,
                message,
                "session",
                null,
                session.deps.clock().instant(),
                null);
        session.deps.runStore().enqueueCommand(command);
        Map<String, Deque<String>> target = kind == RunCommandKind.STEER
                ? pendingSteeringCommandIds
                : pendingFollowUpCommandIds;
        target.computeIfAbsent(runKey.runId(), ignored -> new ArrayDeque<>()).addLast(commandId);
    }

    /** Pops up to {@code count} tracked durable command IDs for a run under {@code stateLock}. */
    private static void drainCommandIdsLocked(
            Map<String, Deque<String>> queueMap,
            String runId,
            int count,
            List<String> target) {
        Deque<String> deque = queueMap.get(runId);
        if (deque == null) {
            return;
        }
        for (int index = 0; index < count && !deque.isEmpty(); index++) {
            target.add(deque.removeFirst());
        }
        if (deque.isEmpty()) {
            queueMap.remove(runId);
        }
    }

    /** Marks confirmed command IDs consumed outside {@code stateLock} when the run holds a fence. */
    private void markCommandsConsumedBestEffort(RunKey runKey, List<String> consumedIds) {
        if (consumedIds.isEmpty()) {
            return;
        }
        Optional<StoredRun> stored = session.deps.runStore().findRun(runKey);
        if (stored.isPresent()
                && !stored.get().state().isTerminal()
                && stored.get().fence() != null) {
            session.deps.runStore().markCommandsConsumed(
                    runKey,
                    stored.get().fence(),
                    consumedIds,
                    session.deps.clock().instant());
        }
    }
}
