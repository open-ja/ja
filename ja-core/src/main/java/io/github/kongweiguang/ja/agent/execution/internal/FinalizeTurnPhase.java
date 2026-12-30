/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.LoopGuardDecision;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.internal.PendingMessageQueue;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.TurnDecision;
import io.github.kongweiguang.ja.agent.output.OutputCandidate;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.output.OutputStrategyMode;
import io.github.kongweiguang.ja.agent.output.OutputViolation;
import io.github.kongweiguang.ja.agent.output.StructuredOutputStrategy;
import io.github.kongweiguang.ja.agent.output.StructuredOutputValidator;
import io.github.kongweiguang.ja.agent.output.ValidationOutcome;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.TurnContext;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase 5 executor: runs loop-guard evaluation, recoverable {@code afterTurn} middleware decisions,
 * {@code returnDirect} checks, structured-output validation with bounded self-correction, and
 * Pi-style dual-queue advancement (steering in inner loop, follow-up strictly on natural stop).
 *
 * @author kongweiguang
 */
final class FinalizeTurnPhase {
    private static final Logger LOGGER = LoggerFactory.getLogger(FinalizeTurnPhase.class);
    private static final int MAX_PENDING_COMMAND_RETRIES = 4;

    private final RunEngine.Dependencies deps;
    private final List<AgentMiddleware> sortedMiddlewares;
    private final StructuredOutputValidator outputValidator;
    private final FinalizeRunPhase finalizeRunPhase;

    FinalizeTurnPhase(
            RunEngine.Dependencies deps,
            List<AgentMiddleware> sortedMiddlewares,
            StructuredOutputValidator outputValidator,
            FinalizeRunPhase finalizeRunPhase) {
        this.deps = deps;
        this.sortedMiddlewares = sortedMiddlewares;
        this.outputValidator = outputValidator;
        this.finalizeRunPhase = finalizeRunPhase;
    }

    /** Executes Phase 5 ({@link ExecutionPhase#FINALIZE_TURN}). */
    void handle(RunSegmentContext segment) {
        if (segment.isCancelled()) {
            if (segment.isRuntimeShutdown()) {
                finalizeRunPhase.exitForRuntimeShutdown(segment);
                return;
            }
            finalizeRunPhase.transitionToFinalizeCancelled(segment);
            return;
        }
        segment.rehydrateTurnArtifactsIfMissing();
        AssistantMessage assistant = segment.lastAssistantMessage;
        List<ToolResultMessage> toolResults = segment.lastToolResults == null
                ? List.of()
                : segment.lastToolResults;
        int turnIndex = segment.checkpoint.turnIndex();

        ModelRef turnModel = segment.checkpoint.turn().model() != null
                ? segment.checkpoint.turn().model()
                : segment.checkpoint.profile().defaultModel();
        OutputContract<?> contract = segment.handle.outputContract();
        boolean syntheticOutputTurn = contract != null
                && assistant != null
                && RunSupport.allSyntheticStructuredOutputCalls(assistant)
                && RunSupport.isToolFallbackStrategyActive(deps, segment, turnModel, contract);
        RunAccounting accounting = segment.budgetTracker.recordTurnCompleted();
        List<UserMessage> steeringAdditions = new ArrayList<>();
        if (!syntheticOutputTurn) {
            evaluateLoopGuard(segment, assistant, toolResults, turnIndex, steeringAdditions);
        }

        TurnContext turnContext = new TurnContext(
                segment.runKey.sessionKey(),
                segment.runKey,
                turnIndex,
                turnModel,
                segment.checkpoint.profile().thinkingLevel(),
                segment.lastTurnUsage == null ? Usage.ZERO : segment.lastTurnUsage,
                accounting.consumedUsage(),
                segment.checkpoint.profile().profileId(),
                assistant,
                toolResults,
                List.of());

        boolean middlewareContinue = false;
        boolean middlewareStop = false;
        for (AgentMiddleware middleware : sortedMiddlewares) {
            Optional<TurnDecision> decision = middleware.afterTurn(turnContext);
            if (decision == null || decision.isEmpty()) {
                continue;
            }
            switch (decision.get()) {
                case TurnDecision.Stop ignored -> middlewareStop = true;
                case TurnDecision.Continue ignored -> middlewareContinue = true;
                default -> throw JaException.internalError(
                        "Unsupported TurnDecision: " + decision.get().getClass().getName(), null);
            }
        }

        OutputProgress nextOutputProgress = segment.checkpoint.output();
        AgentEvent.OutputCorrectionRequested correctionEvent = null;
        JournalEventDraft correctionDraft = null;
        boolean awaitingCorrection = false;
        if (contract != null && assistant != null && !segment.returnDirectRequested) {
            OutputCheckOutcome check = evaluateStructuredOutput(segment, assistant, contract);
            if (check.correctionMessage() != null) {
                steeringAdditions.add(check.correctionMessage());
                nextOutputProgress = check.updatedProgress();
                correctionEvent = check.correctionEvent();
                correctionDraft = check.correctionDraft();
                awaitingCorrection = true;
            }
        }

        if (assistant != null) {
            segment.handle.emit(new AgentEvent.TurnEnd(segment.runKey, turnIndex, assistant, toolResults));
        }

        boolean innerToolContinuation = !toolResults.isEmpty()
                && !syntheticOutputTurn
                && !segment.returnDirectRequested
                && !middlewareStop;
        boolean internalContinuation = innerToolContinuation
                || awaitingCorrection
                || (middlewareContinue && !middlewareStop)
                || !steeringAdditions.isEmpty();
        // Loop solely over durable command polling + commit so FinishRun rejecting on newly arrived
        // STEER/FOLLOW_UP commands never double-counts turn metrics or double-emits TurnEnd.
        for (int attempt = 0; ; attempt++) {
            PendingQueues currentQueues = segment.checkpoint.queues();
            List<UserMessage> mergedSteering = new ArrayList<>(currentQueues.steering());
            List<UserMessage> mergedFollowUp = new ArrayList<>(currentQueues.followUp());
            List<String> consumedCommandIds = new ArrayList<>();
            if (mergedSteering.isEmpty()) {
                boolean allowFollowUp = !internalContinuation && mergedFollowUp.isEmpty();
                int steerLimit = deps.steeringMode() == QueueDrainMode.ONE_AT_A_TIME
                        ? 1
                        : Math.max(1, deps.pendingQueuePolicy().maxItems());
                // Active-run commands live strictly in ja_run_command (pre-run queues were drained
                // into initialCheckpoint.queues() on StartRunCommand).
                List<RunCommand> polledSteer = pollDurableCommands(
                        segment, RunCommandKind.STEER, steerLimit);
                if (!polledSteer.isEmpty()) {
                    for (RunCommand command : polledSteer) {
                        mergedSteering.add(command.payload());
                        consumedCommandIds.add(command.commandId());
                    }
                } else if (allowFollowUp) {
                    int followLimit = deps.followUpMode() == QueueDrainMode.ONE_AT_A_TIME
                            ? 1
                            : Math.max(1, deps.pendingQueuePolicy().maxItems());
                    List<RunCommand> polledFollowUp = pollDurableCommands(
                            segment, RunCommandKind.FOLLOW_UP, followLimit);
                    for (RunCommand command : polledFollowUp) {
                        mergedFollowUp.add(command.payload());
                        consumedCommandIds.add(command.commandId());
                    }
                }
            }
            mergedSteering.addAll(steeringAdditions);
            PendingMessageQueue.validate(
                    deps.pendingQueuePolicy(), mergedSteering, "Merged steering queue");
            PendingMessageQueue.validate(
                    deps.pendingQueuePolicy(), mergedFollowUp, "Merged follow-up queue");

            if (innerToolContinuation || awaitingCorrection || (middlewareContinue && !middlewareStop)) {
                PendingQueues nextQueues = new PendingQueues(mergedSteering, currentQueues.followUp());
                List<JournalEventDraft> turnDrafts = correctionDraft != null
                        ? List.of(correctionDraft)
                        : List.of();
                CommitResult committed = advanceToNextTurn(
                        segment,
                        turnIndex + 1,
                        nextOutputProgress,
                        nextQueues,
                        accounting,
                        turnDrafts,
                        consumedCommandIds);
                if (correctionEvent != null) {
                    segment.handle.emit(
                            correctionEvent,
                            RunCommitSupport.cursorForEvent(
                                    committed, AgentEvent.eventType(correctionEvent)));
                }
                return;
            }
            if (!mergedSteering.isEmpty()) {
                PendingQueues nextQueues = new PendingQueues(mergedSteering, currentQueues.followUp());
                advanceToNextTurn(
                        segment,
                        turnIndex + 1,
                        nextOutputProgress,
                        nextQueues,
                        accounting,
                        List.of(),
                        consumedCommandIds);
                return;
            }
            if (!mergedFollowUp.isEmpty()) {
                PendingQueues nextQueues = new PendingQueues(List.of(), mergedFollowUp);
                advanceToNextTurn(
                        segment,
                        turnIndex + 1,
                        nextOutputProgress,
                        nextQueues,
                        accounting,
                        List.of(),
                        consumedCommandIds);
                return;
            }

            if (contract != null
                    && (segment.validatedStructuredValue == null
                            || (segment.validatedStructuredJson == null
                                    && !(segment.validatedStructuredValue instanceof JsonObject)))) {
                throw JaException.outputValidationFailed(
                        "Structured output contract '"
                                + contract.id()
                                + "' was not satisfied before run completion");
            }

            // Terminal outcome is already known here; commit FinishRun atomically without an
            // intermediate AdvancePhase(FINALIZE_RUN) crash window.
            try {
                finalizeRunPhase.handle(segment);
                return;
            } catch (SessionConflictException conflict) {
                if (!isPendingCommandsConflict(conflict)
                        || attempt >= MAX_PENDING_COMMAND_RETRIES
                        || segment.lease.isFenceLost()) {
                    throw conflict;
                }
                StoredRun refreshed = deps.runExecutionStore().findRun(segment.runKey).orElse(null);
                if (refreshed == null || refreshed.state().isTerminal()) {
                    throw conflict;
                }
                synchronized (segment.commitLock) {
                    segment.run = refreshed;
                    deps.runExecutionStore().findCheckpoint(segment.runKey)
                            .ifPresent(cp -> segment.checkpoint = cp);
                }
                LOGGER.debug(
                        "Retrying turn finalization for run {} after newly arrived durable commands (attempt {})",
                        segment.runKey.runId(),
                        attempt + 1);
            }
        }
    }

    /** Returns whether {@code conflict} was raised because durable STEER/FOLLOW_UP commands arrived. */
    private static boolean isPendingCommandsConflict(SessionConflictException conflict) {
        String message = conflict.getMessage();
        return message != null
                && message.contains(RunTransitionRules.PENDING_COMMANDS_CONFLICT_PREFIX);
    }

    /** Evaluates loop detection across the turn's tool calls and queues at most one warning hint. */
    private static void evaluateLoopGuard(
            RunSegmentContext segment,
            AssistantMessage assistant,
            List<ToolResultMessage> toolResults,
            int turnIndex,
            List<UserMessage> steeringAdditions) {
        if (assistant == null || toolResults.isEmpty()) {
            return;
        }
        List<ToolCall> calls = assistant.toolCalls();
        Map<String, ToolCall> byId = new LinkedHashMap<>();
        for (ToolCall call : calls) {
            byId.put(call.id(), call);
        }
        for (ToolResultMessage result : toolResults) {
            ToolCall call = byId.get(result.toolCallId());
            if (call == null) {
                continue;
            }
            LoopGuardDecision decision = segment.loopGuard.recordCall(
                    call.name(), call.arguments(), result.isError());
            switch (decision) {
                case LoopGuardDecision.Continue ignored -> {
                    // Normal progression.
                }
                case LoopGuardDecision.WarnAndSelfCorrect warn -> {
                    segment.handle.emit(new AgentEvent.LoopGuardTriggered(
                            segment.runKey, turnIndex, "SELF_CORRECT", warn.reason()));
                    steeringAdditions.add(UserMessage.text(warn.hint()));
                }
                case LoopGuardDecision.Terminate terminate -> {
                    segment.handle.emit(new AgentEvent.LoopGuardTriggered(
                            segment.runKey, turnIndex, "TERMINATE", terminate.reason()));
                    throw JaException.loopDetected(terminate.reason());
                }
                default -> throw JaException.internalError(
                        "Unsupported LoopGuardDecision: " + decision.getClass().getName(), null);
            }
        }
    }

    /**
     * Validates structured output or prepares a bounded correction request using checkpointed
     * strategy and correction policy when available, preserving the original turn's decisions.
     */
    private OutputCheckOutcome evaluateStructuredOutput(
            RunSegmentContext segment, AssistantMessage assistant, OutputContract<?> contract) {
        OutputStrategyMode effectiveStrategy = RunSupport.selectEffectiveOutputStrategy(
                deps,
                segment,
                segment.checkpoint.turn().model() != null
                        ? segment.checkpoint.turn().model()
                        : segment.checkpoint.profile().defaultModel(),
                contract);
        OutputContract<?> effectiveContract = contract.withStrategy(effectiveStrategy);
        StructuredOutputStrategy strategy =
                deps.structuredOutputCoordinator().strategyForMode(effectiveStrategy);
        segment.selectedOutputStrategy = effectiveStrategy;
        OutputCandidate candidate = strategy.extract(assistant, effectiveContract);
        if (candidate instanceof OutputCandidate.BusinessTools) {
            return new OutputCheckOutcome(null, segment.checkpoint.output(), null, null);
        }
        ValidationOutcome<?> outcome = outputValidator.validate(contract, candidate);
        if (outcome instanceof ValidationOutcome.Valid<?> valid) {
            segment.validatedStructuredValue = valid.value();
            segment.validatedStructuredJson = valid.jsonObject();
            segment.pendingOutputViolations = List.of();
            return new OutputCheckOutcome(null, segment.checkpoint.output(), null, null);
        }
        List<OutputViolation> violations = ((ValidationOutcome.Invalid<?>) outcome).violations();
        int used = segment.checkpoint.output().correctionAttempts();
        int maxAttempts = segment.checkpoint.output().maxCorrectionAttempts() != null
                ? segment.checkpoint.output().maxCorrectionAttempts()
                : contract.maxCorrectionAttempts();
        if (used < maxAttempts) {
            int nextAttempt = used + 1;
            String prompt = deps.structuredOutputCoordinator().formatCorrectionPrompt(violations);
            segment.pendingOutputViolations = violations;
            // Build both the live event and durable journal draft so correction counts survive
            // terminal checkpoint deletion and live emit only fires after AdvancePhase commits.
            AgentEvent.OutputCorrectionRequested event = new AgentEvent.OutputCorrectionRequested(
                    segment.runKey,
                    segment.checkpoint.turnIndex(),
                    nextAttempt,
                    maxAttempts,
                    contract.id(),
                    "Output failed contract validation; requesting correction");
            JsonObject.Builder payload = JsonObject.builder()
                    .put("turnIndex", event.turnIndex())
                    .put("attempt", event.attempt())
                    .put("maxAttempts", event.maxAttempts())
                    .put("reason", event.reason())
                    .put("strategyUsed", strategy.mode().name());
            if (event.contractId() != null) {
                payload.put("contractId", event.contractId());
            }
            JournalEventDraft correctionDraft = RunCommitSupport.milestoneDraft(
                    AgentEvent.eventType(event), null, payload.build());
            OutputProgress updatedProgress = new OutputProgress(
                    contract.id(), contract.fingerprint(), nextAttempt, effectiveStrategy, maxAttempts);
            return new OutputCheckOutcome(
                    UserMessage.text(prompt), updatedProgress, event, correctionDraft);
        }
        throw JaException.outputValidationFailed(
                "Structured output validation failed after " + used + " correction attempt(s)");
    }

    /** Polls pending durable commands of {@code kind} carrying a non-null user message payload. */
    private List<RunCommand> pollDurableCommands(
            RunSegmentContext segment, RunCommandKind kind, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        List<RunCommand> polled = deps.runExecutionStore()
                .pollPendingCommands(segment.runKey, kind, limit);
        if (polled.isEmpty()) {
            return List.of();
        }
        List<RunCommand> valid = new ArrayList<>(polled.size());
        for (RunCommand command : polled) {
            if (command.payload() != null) {
                valid.add(command);
            }
        }
        return valid;
    }

    /**
     * Advances checkpoint state to a fresh turn, preserving run-level correction policy while
     * clearing the prior turn's effective and planned strategies before the next outbound request.
     * Any {@code consumedCommandIds} are stamped consumed atomically in the same store commit.
     */
    private static CommitResult advanceToNextTurn(
            RunSegmentContext segment,
            int nextTurnIndex,
            OutputProgress outputProgress,
            PendingQueues nextQueues,
            RunAccounting accounting,
            List<JournalEventDraft> events,
            List<String> consumedCommandIds) {
        OutputProgress nextTurnOutput = new OutputProgress(
                outputProgress.contractId(),
                outputProgress.contractFingerprint(),
                outputProgress.correctionAttempts(),
                null,
                outputProgress.maxCorrectionAttempts());
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.PREPARE_TURN,
                nextTurnIndex,
                segment.session.tipEntryId(),
                null,
                null,
                segment.checkpoint.profile(),
                TurnSnapshot.initial(nextTurnIndex),
                accounting,
                nextTurnOutput,
                nextQueues,
                segment.checkpoint.discoveredTools());
        CommitResult committed = segment.commit(new RunCommit.AdvancePhase(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                ExecutionPhase.PREPARE_TURN,
                segment.run.state(),
                nextCheckpoint,
                events,
                consumedCommandIds));
        segment.cachedContributions = null;
        segment.currentPlannedRequest = null;
        segment.turnCatalogSnapshot = null;
        segment.thresholdCompactionAttempted = false;
        segment.turnStartedEmitted = false;
        segment.lastToolResults = List.of();
        segment.returnDirectRequested = false;
        segment.validatedStructuredValue = null;
        segment.validatedStructuredJson = null;
        segment.plannedOutputStrategy = null;
        segment.selectedOutputStrategy = null;
        return committed;
    }

    /** Outcome of evaluating a turn's structured-output contract. */
    private record OutputCheckOutcome(
            UserMessage correctionMessage,
            OutputProgress updatedProgress,
            AgentEvent.OutputCorrectionRequested correctionEvent,
            JournalEventDraft correctionDraft) {
    }
}
