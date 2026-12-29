/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.internal.PendingMessageQueue;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Routes {@code steer}, {@code followUp}, and {@code cancel} commands, enforces queue ownership and final-boundary sealing, and persists active-run commands directly to {@code ja_run_command}.
 *
 * @author kongweiguang
 */
final class SessionCommandCoordinator {
    private static final AtomicLong COMMAND_SEQUENCE = new AtomicLong();
    static final String RUN_NOT_ACCEPTING_COMMANDS_SUFFIX =
            "is no longer accepting steering or follow-up messages";
    private static final int MAX_ENQUEUE_RETRIES = 3;

    private final AgentSession session;
    private final SessionObserverRegistry state;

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
        Instant now = session.deps.clock().instant();
        String commandId = nextCommandId(now);
        RunCommand command = new RunCommand(
                commandId,
                runKey,
                RunCommandKind.PAUSE,
                commandId,
                null,
                effectiveActor,
                safeReason,
                now,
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
        Instant now = session.deps.clock().instant();
        String commandId = nextCommandId(now);
        RunCommand command = new RunCommand(
                commandId,
                runKey,
                RunCommandKind.RESUME,
                commandId,
                null,
                effectiveActor,
                safeReason,
                now,
                null);
        RunCommandAck ack = session.deps.runStore().enqueueCommand(command);
        if (ack.currentState() == RunState.PAUSED) {
            session.resumeCoordinator.resumePausedRun(runKey);
        }
        return ack;
    }

    /** Enqueues one inner-loop steering message; rejected while a suspension owns the session. */
    public void steer(UserMessage message) {
        enqueueToSession(message, true);
    }

    /** Enqueues one outer-loop follow-up message; rejected while a suspension owns the session. */
    public void followUp(UserMessage message) {
        enqueueToSession(message, false);
    }

    /**
     * Routes a session-scoped steering or follow-up command to the local active run, a remote
     * active run discovered via the store, or local pre-run queues when the session is idle.
     *
     * <p>Active-run commands persist directly to {@code ja_run_command} without double-writing to
     * local queues so cross-node routing and crash recovery share one source of truth. If a target
     * run stops accepting commands mid-flight, the command falls back to the standalone pre-run
     * queue under {@code stateLock} instead of surfacing a spurious conflict error.
     */
    private void enqueueToSession(UserMessage message, boolean steering) {
        Objects.requireNonNull(message, "message");
        String source = steering ? InputGuardContext.SOURCE_STEER : InputGuardContext.SOURCE_FOLLOW_UP;
        RunCommandKind kind = steering ? RunCommandKind.STEER : RunCommandKind.FOLLOW_UP;
        UserMessage effectiveMessage = applyInputGuardrails(null, source, message);
        session.runStarter.validateAndDecodeAttachments(
                List.of(effectiveMessage), session.profileSupport.sessionOperationModel());
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            throw JaException.invalidArgument("Session is closed: " + session.sessionId());
        }
        RunKey rejectedRunKey = null;
        for (int attempt = 0; attempt < MAX_ENQUEUE_RETRIES; attempt++) {
            session.profileSupport.reconcileLocalHandles();
            session.runStarter.ensureNoOpenSuspension();
            RunKey localActiveRunKey = null;
            synchronized (state.stateLock) {
                if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                    throw JaException.invalidArgument("Session is closed: " + session.sessionId());
                }
                if (acceptsRunCommandsLocked(state.activeRun)
                        && !state.activeRun.runKey().equals(rejectedRunKey)) {
                    localActiveRunKey = state.activeRun.runKey();
                } else if ((state.activeRun != null && !state.activeRun.runKey().equals(rejectedRunKey))
                        || !state.suspendedRunsById.isEmpty()) {
                    enqueueDeferredLocked(effectiveMessage, steering);
                    return;
                }
            }
            if (localActiveRunKey != null) {
                // Persist outside stateLock so slow store I/O never stalls session state transitions.
                try {
                    validateAndPersistCommand(localActiveRunKey, kind, effectiveMessage);
                    return;
                } catch (SessionConflictException conflict) {
                    if (!isRunNotAcceptingCommands(conflict)) {
                        throw conflict;
                    }
                    rejectedRunKey = localActiveRunKey;
                    continue;
                }
            }
            // Check remote active run BEFORE any local reconcilable observer handle fallback so an
            // observer handle on this node never blocks cross-node command routing.
            String remoteRunId = session.deps.sessionStore().find(session.key)
                    .map(SessionSnapshot::activeRunId)
                    .orElse(null);
            if (remoteRunId != null && (rejectedRunKey == null || !remoteRunId.equals(rejectedRunKey.runId()))) {
                RunKey remoteKey = RunKey.of(session.key, remoteRunId);
                StoredRun remote = session.deps.runStore().findRun(remoteKey).orElse(null);
                if (remote != null
                        && !remote.state().isTerminal()
                        && !remote.isCancelRequested()
                        && remote.state() != RunState.OUTCOME_UNKNOWN) {
                    if (remote.state() == RunState.SUSPENDED) {
                        throw new SessionBusyException(session.sessionId());
                    }
                    try {
                        validateAndPersistCommand(remoteKey, kind, effectiveMessage);
                        return;
                    } catch (SessionConflictException conflict) {
                        if (!isRunNotAcceptingCommands(conflict)) {
                            throw conflict;
                        }
                        rejectedRunKey = remoteKey;
                        continue;
                    }
                }
            }
            synchronized (state.stateLock) {
                if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                    throw JaException.invalidArgument("Session is closed: " + session.sessionId());
                }
                if (acceptsRunCommandsLocked(state.activeRun)
                        && !state.activeRun.runKey().equals(rejectedRunKey)) {
                    localActiveRunKey = state.activeRun.runKey();
                } else if ((state.activeRun != null && !state.activeRun.runKey().equals(rejectedRunKey))
                        || !state.suspendedRunsById.isEmpty()
                        || (rejectedRunKey == null && !state.reconcilableRunsById.isEmpty())) {
                    enqueueDeferredLocked(effectiveMessage, steering);
                    return;
                } else {
                    enqueueStandaloneLocked(effectiveMessage, steering);
                    return;
                }
            }
            try {
                validateAndPersistCommand(localActiveRunKey, kind, effectiveMessage);
                return;
            } catch (SessionConflictException conflict) {
                if (!isRunNotAcceptingCommands(conflict)) {
                    throw conflict;
                }
                rejectedRunKey = localActiveRunKey;
            }
        }
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                throw JaException.invalidArgument("Session is closed: " + session.sessionId());
            }
            enqueueStandaloneLocked(effectiveMessage, steering);
        }
    }

    /** Returns whether {@code conflict} indicates the target run stopped accepting commands. */
    private static boolean isRunNotAcceptingCommands(SessionConflictException conflict) {
        String message = conflict.getMessage();
        return message != null && message.contains(RUN_NOT_ACCEPTING_COMMANDS_SUFFIX);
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
     * Validates and persists a run-scoped command directly to
     * {@link io.github.kongweiguang.ja.agent.store.RunExecutionStore}, allowing another node to
     * steer or follow up a live non-cancelled remote run without owning its handle.
     *
     * @param runId active target run identity
     * @param message command payload to enqueue
     * @param steering whether to enqueue as {@link RunCommandKind#STEER} or {@link RunCommandKind#FOLLOW_UP}
     */
    void enqueueForRun(String runId, UserMessage message, boolean steering) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(message, "message");
        String source = steering ? InputGuardContext.SOURCE_STEER : InputGuardContext.SOURCE_FOLLOW_UP;
        RunCommandKind kind = steering ? RunCommandKind.STEER : RunCommandKind.FOLLOW_UP;
        UserMessage effectiveMessage = applyInputGuardrails(runId, source, message);
        session.runStarter.validateAndDecodeAttachments(
                List.of(effectiveMessage), session.profileSupport.sessionOperationModel(runId));
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            throw new SessionConflictException(session.sessionId(), "Session is closed: " + session.sessionId());
        }
        session.profileSupport.reconcileLocalHandles();
        session.runStarter.ensureNoOpenSuspension();
        RunKey localActiveRunKey = null;
        synchronized (state.stateLock) {
            if (state.closingOrClosed || session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
                throw new SessionConflictException(session.sessionId(), "Session is closed: " + session.sessionId());
            }
            if (state.activeRun != null && state.activeRun.runId().equals(runId)) {
                if (!acceptsRunCommandsLocked(state.activeRun)) {
                    throw new SessionConflictException(
                            session.sessionId(),
                            "Run '" + runId + "' is no longer accepting steering or follow-up messages");
                }
                localActiveRunKey = state.activeRun.runKey();
            }
        }
        if (localActiveRunKey != null) {
            // Persist outside stateLock so slow store I/O never stalls session state transitions.
            validateAndPersistCommand(localActiveRunKey, kind, effectiveMessage);
            return;
        }
        RunKey targetKey = RunKey.of(session.key, runId);
        StoredRun stored = session.deps.runStore().findRun(targetKey).orElse(null);
        if (stored == null
                || stored.state().isTerminal()
                || stored.isCancelRequested()
                || stored.state() == RunState.SUSPENDED
                || stored.state() == RunState.OUTCOME_UNKNOWN) {
            throw new SessionConflictException(
                    session.sessionId(),
                    "Run '" + runId + "' is no longer accepting steering or follow-up messages");
        }
        validateAndPersistCommand(targetKey, kind, effectiveMessage);
    }

    /** Appends a message to the deferred queue while a run is finishing or suspended. */
    private void enqueueDeferredLocked(UserMessage message, boolean steering) {
        if (steering) {
            session.deferredSteeringQueue.enqueue(message);
        } else {
            session.deferredFollowUpQueue.enqueue(message);
        }
    }

    /** Transfers any deferred items before appending a pre-run message to the standalone queue. */
    private void enqueueStandaloneLocked(UserMessage message, boolean steering) {
        if (steering) {
            transferQueueLocked(
                    session.deferredSteeringQueue::peek,
                    session.steeringQueue::enqueue,
                    () -> session.deferredSteeringQueue.drain(QueueDrainMode.ONE_AT_A_TIME));
            if (session.deferredSteeringQueue.size() > 0) {
                session.deferredSteeringQueue.enqueue(message);
            } else {
                session.steeringQueue.enqueue(message);
            }
        } else {
            transferQueueLocked(
                    session.deferredFollowUpQueue::peek,
                    session.followUpQueue::enqueue,
                    () -> session.deferredFollowUpQueue.drain(QueueDrainMode.ONE_AT_A_TIME));
            if (session.deferredFollowUpQueue.size() > 0) {
                session.deferredFollowUpQueue.enqueue(message);
            } else {
                session.followUpQueue.enqueue(message);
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
     * Selects live pre-run commands for the active run. Active-run commands live strictly in
     * {@code ja_run_command} and are polled atomically during turn finalization.
     *
     * @param runId active target run identity
     * @param steeringMode inner-loop drain policy
     * @param followUpMode outer-loop drain policy
     * @param allowFollowUp whether follow-up may be selected after steering
     * @param closeBoundaryIfEmpty retained for handle contract compatibility; ignored for durable commands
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
            return new PendingQueues(steering, followUp);
        }
    }

    /**
     * Returns whether a handle can still accept run-scoped commands under {@code stateLock}.
     *
     * @param run active handle to check
     * @return whether new run-scoped commands can still be accepted
     */
    boolean acceptsRunCommandsLocked(DefaultAgentRun<?> run) {
        return run != null
                && !run.state().isTerminal()
                && run.state() != RunState.CANCEL_REQUESTED;
    }

    /**
     * Transfers local command-queue ownership to {@code runId} under
     * {@link SessionObserverRegistry#stateLock}, discarding unconsumed run-scoped commands left by
     * a different previous owner while preserving the same run's own queues across local crash or
     * suspension resumes.
     */
    void activateCommandQueuesLocked(String runId) {
        if (state.commandQueuesOwnerRunId != null && !state.commandQueuesOwnerRunId.equals(runId)) {
            finishRunCommandQueuesLocked(state.commandQueuesOwnerRunId);
        }
        state.commandQueuesOwnerRunId = runId;
    }

    /**
     * Returns whether {@code runId} currently owns the session's live command queues under
     * {@link SessionObserverRegistry#stateLock}, preventing stale observer/reconcilable handles
     * from clearing a newer run's transferred commands.
     */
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
        state.commandQueuesFinishedRunId = runId;
        if (runId.equals(state.commandQueuesOwnerRunId)) {
            state.commandQueuesOwnerRunId = null;
        }
        session.steeringQueue.clear();
        session.followUpQueue.clear();
        transferDeferredCommandsLocked();
    }

    /**
     * Validates {@link PendingQueuePolicy} bounds against durable pending commands of the same
     * kind and persists the new command directly to the store without local queue double-writes.
     */
    private void validateAndPersistCommand(
            RunKey runKey, RunCommandKind kind, UserMessage message) {
        PendingQueuePolicy policy = session.deps.pendingQueuePolicy();
        List<RunCommand> existing = session.deps.runStore()
                .pollPendingCommands(runKey, kind, policy.maxItems());
        List<UserMessage> candidate = new ArrayList<>(existing.size() + 1);
        for (RunCommand existingCommand : existing) {
            if (existingCommand.payload() != null) {
                candidate.add(existingCommand.payload());
            }
        }
        candidate.add(message);
        String queueName = kind == RunCommandKind.STEER
                ? "Pending steering queue"
                : "Pending follow-up queue";
        PendingMessageQueue.validate(policy, candidate, queueName);
        Instant now = session.deps.clock().instant();
        String commandId = nextCommandId(now);
        RunCommand command = new RunCommand(
                commandId,
                runKey,
                kind,
                commandId,
                message,
                "session",
                null,
                now,
                null);
        RunCommandAck ack = session.deps.runStore().enqueueCommand(command);
        if (ack != null && ack.currentState().isTerminal()) {
            throw new SessionConflictException(
                    session.sessionId(),
                    "Run '" + runKey.runId() + "' is no longer accepting steering or follow-up messages");
        }
    }

    /**
     * Generates a globally unique, lexicographically sortable command identifier (70 chars, well
     * within the 128-char {@code command_id} column) so stores sorting by
     * {@code (created_at_ms, command_id)} preserve FIFO order even within the same millisecond or
     * under a fixed clock.
     */
    private static String nextCommandId(Instant createdAt) {
        return String.format(
                Locale.ROOT,
                "%016x-%016x-%s",
                createdAt.toEpochMilli(),
                COMMAND_SEQUENCE.incrementAndGet(),
                UUID.randomUUID());
    }
}
