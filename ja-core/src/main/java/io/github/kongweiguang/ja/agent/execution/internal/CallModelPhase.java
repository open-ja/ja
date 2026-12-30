/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionRequest;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.context.CompactionTrigger;
import io.github.kongweiguang.ja.agent.context.EffectiveModelOutput;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.governance.BudgetReservation;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.output.OutputAttempt;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.output.OutputStrategyMode;
import io.github.kongweiguang.ja.agent.output.StructuredOutputStrategy;
import io.github.kongweiguang.ja.agent.output.ToolFallbackStrategy;
import io.github.kongweiguang.ja.agent.profile.PlannedRequest;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.ContextOverflowClassifier;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.FallbackModelRouter;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.ai.stream.ModelEventSink;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase 2 executor: iterates routed candidate models, streams output without stitching two attempts,
 * settles budget unconditionally, supports bounded reactive overflow compaction and pre-output
 * failover, and closes unexecuted calls on {@code LENGTH}/{@code ABORTED}/{@code ERROR}.
 *
 * @author kongweiguang
 */
final class CallModelPhase {
    private static final Logger LOGGER = LoggerFactory.getLogger(CallModelPhase.class);
    private static final String MODEL_PURPOSE_TURN = "turn";

    private final RunEngine.Dependencies deps;
    private final Duration ttftTimeout;
    private final PrepareTurnPhase prepareTurnPhase;
    private final FinalizeRunPhase finalizeRunPhase;

    CallModelPhase(
            RunEngine.Dependencies deps,
            Duration ttftTimeout,
            PrepareTurnPhase prepareTurnPhase,
            FinalizeRunPhase finalizeRunPhase) {
        this.deps = deps;
        this.ttftTimeout = ttftTimeout;
        this.prepareTurnPhase = prepareTurnPhase;
        this.finalizeRunPhase = finalizeRunPhase;
    }

    /** Executes Phase 2 ({@link ExecutionPhase#CALL_MODEL}). */
    void handle(RunSegmentContext segment) {
        if (segment.isCancelled()) {
            if (segment.isRuntimeShutdown()) {
                finalizeRunPhase.exitForRuntimeShutdown(segment);
                return;
            }
            finalizeRunPhase.transitionToFinalizeCancelled(segment);
            return;
        }
        segment.budgetTracker.checkDeadline(segment.currentActiveDuration());
        PlannedRequest planned = prepareTurnPhase.ensurePlannedRequest(segment);
        RunProfileSnapshot profile = segment.checkpoint.profile();
        List<ModelRef> candidates = selectAuthorizedCandidates(segment, planned.request().model());
        OutputContract<?> contract = segment.handle.outputContract();

        String previousAttemptId = null;
        JaException lastError = null;
        int attemptIndex = 0;
        int outputGuardRetries = 0;
        List<Message> retryFeedbackMessages = new ArrayList<>();
        for (int index = 0; index < candidates.size(); index++) {
            ModelRef candidate = candidates.get(index);
            boolean hasMoreCandidates = index + 1 < candidates.size();
            boolean retrySameCandidate = true;
            while (retrySameCandidate) {
                retrySameCandidate = false;
                if (segment.isCancelled()) {
                    if (segment.isRuntimeShutdown()) {
                        finalizeRunPhase.exitForRuntimeShutdown(segment);
                        return;
                    }
                    finalizeRunPhase.transitionToFinalizeCancelled(segment);
                    return;
                }
                int currentAttemptIndex = attemptIndex++;
                String attemptId = "att-" + UUID.randomUUID();
                if (previousAttemptId != null) {
                    segment.handle.emit(new AgentEvent.DraftReset(
                            segment.runKey,
                            previousAttemptId,
                            attemptId,
                            lastError == null
                                    ? "Retrying model call"
                                    : RunSupport.safeError(lastError.getMessage())));
                }
                // Re-check live authorization before resolving or invoking each routed provider.
                RunSupport.verifyModelAuthorization(deps, segment, candidate);
                ModelProvider provider = deps.providerRegistry().resolve(candidate);
                ModelCapabilities candidateCaps =
                        provider.capabilities(candidate).intersect(candidate.capabilities());
                segment.budgetTracker.checkDeadline(segment.currentActiveDuration());
                CompletionRequest outbound = buildOutboundRequest(
                        segment, planned, candidate, candidateCaps, contract, retryFeedbackMessages);
                if (segment.lease.isFenceLost()
                        || segment.lease.currentFence().isExpiredAt(deps.clock().instant())) {
                    LOGGER.warn(
                            "Stopping model invocation for run {} because execution fence is lost or expired",
                            segment.runKey.runId());
                    segment.markLeaseExpiredAndAbort("Execution fence lost or expired");
                    return;
                }
                BudgetReservation reservation = acquireModelReservation(segment, planned, outbound);

                long callStartNanos = System.nanoTime();
                AtomicBoolean visibleOutputEmitted = new AtomicBoolean(false);
                AtomicBoolean firstOutputSeen = new AtomicBoolean(false);
                AtomicBoolean deadlineExceeded = new AtomicBoolean(false);
                AtomicBoolean ttftExceeded = new AtomicBoolean(false);
                AtomicReference<AssistantMessage> doneMessage = new AtomicReference<>();
                AtomicReference<Throwable> sinkError = new AtomicReference<>();
                if (!segment.turnStartedEmitted) {
                    segment.handle.emit(new AgentEvent.TurnStarted(
                            segment.runKey, segment.checkpoint.turnIndex(), candidate));
                    segment.turnStartedEmitted = true;
                }
                segment.handle.emit(new AgentEvent.ModelCallStarted(
                        segment.runKey,
                        segment.checkpoint.turnIndex(),
                        attemptId,
                        candidate,
                        MODEL_PURPOSE_TURN));

                if (segment.lease.isFenceLost()
                        || segment.lease.currentFence().isExpiredAt(deps.clock().instant())) {
                    segment.budgetTracker.release(reservation);
                    segment.markLeaseExpiredAndAbort("Execution fence lost or expired");
                    LOGGER.warn(
                            "Stopping model invocation for run {} before streaming because execution fence is lost or expired",
                            segment.runKey.runId());
                    return;
                }

                AssistantMessage assistant;
                try (CancellationTokenSource attemptCancel = new CancellationTokenSource();
                        AutoCloseable attemptLink = RunSupport.linkCancellation(segment.cancelToken, attemptCancel);
                        AutoCloseable deadlineTimer = RunSupport.scheduleBudgetDeadlineTimer(
                                segment, attemptCancel, deadlineExceeded);
                        AutoCloseable ttftTimer = RunSupport.scheduleTtftTimer(
                                ttftTimeout, attemptCancel, firstOutputSeen, ttftExceeded)) {
                    // Close the race between candidate selection and the actual provider call.
                    RunSupport.verifyModelAuthorization(deps, segment, candidate);
                    assistant = executeModelStream(
                            segment,
                            provider,
                            outbound,
                            attemptId,
                            attemptCancel,
                            visibleOutputEmitted,
                            firstOutputSeen,
                            doneMessage,
                            sinkError);
                } catch (Throwable rawError) {
                    if (rawError instanceof SessionConflictException conflict) {
                        segment.budgetTracker.release(reservation);
                        segment.finished = true;
                        throw conflict;
                    }
                    if (rawError instanceof RunSegmentContext.TransientProfileResolutionException transientFailure) {
                        // Authorization refresh is a pause boundary, not a provider failure.
                        segment.budgetTracker.release(reservation);
                        throw transientFailure;
                    }
                    Duration duration = RunSupport.elapsedSince(callStartNanos);
                    JaException error;
                    if (deadlineExceeded.get()) {
                        error = JaException.of(
                                JaErrorCode.BUDGET_EXCEEDED,
                                false,
                                null,
                                null,
                                "Run budget deadline exceeded during model call",
                                rawError);
                    } else if (ttftExceeded.get()) {
                        error = JaException.networkTimeout(
                                "Model call exceeded TTFT timeout of " + ttftTimeout, rawError);
                    } else {
                        error = RunSupport.toJaException(rawError, segment.isCancelled());
                    }
                    reconcileFailedReservation(segment, reservation, error, visibleOutputEmitted.get());
                    segment.handle.emit(new AgentEvent.ModelCallEnded(
                            segment.runKey,
                            segment.checkpoint.turnIndex(),
                            attemptId,
                            candidate,
                            MODEL_PURPOSE_TURN,
                            null,
                            duration,
                            null,
                            error));
                    if (deadlineExceeded.get()) {
                        throw error;
                    }
                    if (segment.isCancelled() || error.errorCode() == JaErrorCode.CANCELLED) {
                        throw error;
                    }
                    if (contract != null
                            && !segment.nativeFallbackUsed
                            && !visibleOutputEmitted.get()
                            && deps.structuredOutputCoordinator()
                                    .canFallbackFromNative(contract, candidateCaps, error)) {
                        segment.nativeFallbackUsed = true;
                        previousAttemptId = attemptId;
                        lastError = error;
                        retrySameCandidate = true;
                        continue;
                    }
                    if (!visibleOutputEmitted.get() && isContextOverflow(error)) {
                        if (tryReactiveOverflowCompaction(segment, planned, attemptId)) {
                            return;
                        }
                    }
                    lastError = error;
                    previousAttemptId = attemptId;
                    if (hasMoreCandidates && FallbackModelRouter.canFailover(error, visibleOutputEmitted.get())) {
                        break;
                    }
                    throw error;
                }

                Duration duration = RunSupport.elapsedSince(callStartNanos);
                RunAccounting accounting = segment.budgetTracker.settle(
                        reservation, candidate, assistant.usage(), 1, 0);
                recordProviderAnchor(segment, planned, candidate, assistant);
                OutputGuardOutcome guardOutcome = evaluateOutputGuardrails(
                        segment, assistant, currentAttemptIndex, outputGuardRetries);
                if (guardOutcome instanceof OutputGuardOutcome.Retry retryOutcome) {
                    outputGuardRetries++;
                    retryFeedbackMessages.add(UserMessage.text(
                            "[Guardrail feedback] " + retryOutcome.correctiveFeedback()));
                    segment.handle.emit(new AgentEvent.ModelCallEnded(
                            segment.runKey,
                            segment.checkpoint.turnIndex(),
                            attemptId,
                            candidate,
                            MODEL_PURPOSE_TURN,
                            assistant.usage(),
                            duration,
                            assistant.stopReason().name(),
                            null));
                    segment.handle.emit(new AgentEvent.BudgetUpdated(
                            segment.runKey, accounting, profile.budget()));
                    previousAttemptId = attemptId;
                    lastError = JaException.executionRejected(
                            RunSupport.safeError(retryOutcome.reason()));
                    retrySameCandidate = true;
                    continue;
                }
                if (guardOutcome instanceof OutputGuardOutcome.Rejected rejectedOutcome) {
                    JaException rejectedError = rejectedOutcome.toException();
                    segment.handle.emit(new AgentEvent.ModelCallEnded(
                            segment.runKey,
                            segment.checkpoint.turnIndex(),
                            attemptId,
                            candidate,
                            MODEL_PURPOSE_TURN,
                            assistant.usage(),
                            duration,
                            assistant.stopReason().name(),
                            rejectedError));
                    segment.handle.emit(new AgentEvent.BudgetUpdated(
                            segment.runKey, accounting, profile.budget()));
                    throw rejectedError;
                }
                assistant = ((OutputGuardOutcome.Accepted) guardOutcome).message();
                ModelResponseCommit responseCommit =
                        commitSuccessfulModelResponse(segment, assistant, candidate, attemptId, accounting);
                // Emit MessageEnd before synthetic ToolExecutionEnd closes so live listeners receive
                // events in exact committed journal-cursor order without backfill discarding the
                // full assistant message.
                segment.handle.emit(
                        new AgentEvent.MessageEnd(segment.runKey, attemptId, assistant),
                        RunCommitSupport.cursorForEvent(responseCommit.committed(), "message.end"));
                RunCommitSupport.emitUnexecutedToolClosesAfterCommit(
                        segment, responseCommit.committed(), responseCommit.unexecutedClosedIntents());
                segment.handle.emit(new AgentEvent.ModelCallEnded(
                        segment.runKey,
                        segment.checkpoint.turnIndex(),
                        attemptId,
                        candidate,
                        MODEL_PURPOSE_TURN,
                        assistant.usage(),
                        duration,
                        assistant.stopReason().name(),
                        null));
                segment.handle.emit(new AgentEvent.BudgetUpdated(
                        segment.runKey, accounting, profile.budget()));
                return;
            }
        }
        if (lastError != null) {
            throw lastError;
        }
        throw JaException.executionRejected(
                "No candidate model succeeded for run " + segment.runKey.runId());
    }

    /** Attempts bounded reactive compaction when the provider rejects a prompt as overflowing. */
    private boolean tryReactiveOverflowCompaction(
            RunSegmentContext segment, PlannedRequest planned, String attemptId) {
        if (!segment.resolvedProfile.effectiveContextPolicy().overflowRecoveryEnabled()) {
            return false;
        }
        int attempts = segment.checkpoint.turn().overflowRecoveryAttempts();
        if (attempts >= segment.resolvedProfile.effectiveContextPolicy()
                .maxOverflowRecoveryAttempts()) {
            return false;
        }
        segment.handle.emit(new AgentEvent.DraftReset(
                segment.runKey,
                attemptId,
                "overflow-compact-" + (attempts + 1),
                "Context length exceeded; running reactive compaction"));
        CompactionOutcome outcome = prepareTurnPhase.runCompaction(
                segment, CompactionTrigger.OVERFLOW, CompactionRequest.overflow(), planned);
        if (outcome.status() == CompactionStatus.CANCELLED || segment.isCancelled()) {
            throw JaException.cancelled("Cancelled during overflow compaction");
        }
        if (!outcome.isApplied()) {
            return false;
        }
        prepareTurnPhase.commitCompaction(segment, outcome, CompactionTrigger.OVERFLOW, true);
        segment.contextManager().invalidateAnchor();
        RunCheckpoint backToPrepare = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.PREPARE_TURN,
                segment.checkpoint.turnIndex(),
                segment.session.tipEntryId(),
                null,
                null,
                segment.checkpoint.profile(),
                segment.checkpoint.turn(),
                segment.budgetTracker.snapshot(segment.currentActiveDuration()),
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                segment.checkpoint.discoveredTools());
        segment.commit(new RunCommit.AdvancePhase(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                ExecutionPhase.PREPARE_TURN,
                segment.run.state(),
                backToPrepare,
                List.of(), List.of()));
        segment.currentPlannedRequest = null;
        return true;
    }

    /** Selects deduplicated candidate models constrained to the frozen run profile ceiling. */
    private List<ModelRef> selectAuthorizedCandidates(RunSegmentContext segment, ModelRef primary) {
        RunProfileSnapshot profile = segment.checkpoint.profile();
        List<ModelRef> routed = deps.modelRouter().selectCandidates(primary, profile.candidateModels());
        if (routed == null || routed.isEmpty()) {
            throw JaException.executionRejected(
                    "ModelRouter returned no candidates for profile '" + profile.profileId() + "'");
        }
        RunProfile active = deps.profileResolver() == null
                ? null
                : RunSupport.refreshActiveAuthorization(deps, segment);
        List<ModelRef> allowed = new ArrayList<>(routed.size());
        for (ModelRef model : routed) {
            // Filter rather than accidentally falling back to a revoked router candidate.
            if (profile.isModelAllowed(model)
                    && deps.profileCeiling().permitsModel(model)
                    && (active == null || active.isModelAllowed(model))
                    && !allowed.contains(model)) {
                allowed.add(model);
            }
        }
        if (allowed.isEmpty()) {
            throw JaException.executionRejected(
                    "No routed model candidate is permitted by profile '" + profile.profileId() + "'");
        }
        return List.copyOf(allowed);
    }

    /**
     * Adapts the planned request for the selected candidate and captures its exact output strategy
     * before streaming, so later provider changes cannot reinterpret the response.
     */
    private CompletionRequest buildOutboundRequest(
            RunSegmentContext segment,
            PlannedRequest planned,
            ModelRef candidate,
            ModelCapabilities candidateCaps,
            OutputContract<?> contract,
            List<Message> retryFeedbackMessages) {
        CompletionRequest base = planned.request().model().equals(candidate)
                ? planned.request()
                : CompletionRequest.Builder.from(planned.request()).model(candidate).build();
        if (!retryFeedbackMessages.isEmpty()) {
            CompletionRequest.Builder retryBuilder = CompletionRequest.Builder.from(base);
            for (Message feedback : retryFeedbackMessages) {
                retryBuilder.addMessage(feedback);
            }
            base = retryBuilder.build();
        }
        segment.plannedOutputStrategy = null;
        if (contract != null) {
            OutputContract<?> effectiveContract = segment.nativeFallbackUsed
                    ? contract.withStrategy(OutputStrategyMode.TOOL_FALLBACK)
                    : contract;
            OutputAttempt attempt = new OutputAttempt(
                    segment.checkpoint.output().correctionAttempts(),
                    false,
                    segment.pendingOutputViolations);
            StructuredOutputStrategy strategy = deps.structuredOutputCoordinator()
                    .selectStrategy(effectiveContract, candidateCaps, !base.tools().isEmpty());
            segment.plannedOutputStrategy = strategy.mode();
            base = strategy instanceof ToolFallbackStrategy fallback
                    ? fallback.prepare(base, effectiveContract, attempt, candidateCaps)
                    : strategy.prepare(base, effectiveContract, attempt);
        }
        Instant deadlineInstant = segment.effectiveDeadlineInstant();
        if (deadlineInstant != null) {
            return CompletionRequest.Builder.from(base).deadline(deadlineInstant).build();
        }
        return base;
    }

    /** Reserves budget capacity using the concrete routed model when the planner did not attach one. */
    private BudgetReservation acquireModelReservation(
            RunSegmentContext segment, PlannedRequest planned, CompletionRequest request) {
        if (planned.budgetReservation() != null) {
            return planned.budgetReservation();
        }
        long outputReserve = request.maxTokens() != null
                ? request.maxTokens()
                : segment.resolvedProfile.effectiveContextPolicy().budget().outputReserveTokens();
        return segment.budgetTracker.reserveModel(
                request.model(),
                planned.estimatedUsage().effectiveInputTokens(),
                outputReserve);
    }

    /**
     * Consumes a streaming completion synchronously via {@link ModelEventSink} so every ordered
     * delta, visible-output marker, and terminal event arrives before {@code result()} completes,
     * with zero drops on fast streams and immediate abort when deadline or TTFT fires.
     */
    private AssistantMessage executeModelStream(
            RunSegmentContext segment,
            ModelProvider provider,
            CompletionRequest request,
            String attemptId,
            CancellationToken attemptCancellation,
            AtomicBoolean visibleOutputEmitted,
            AtomicBoolean firstOutputSeen,
            AtomicReference<AssistantMessage> doneMessage,
            AtomicReference<Throwable> sinkError) {
        AtomicBoolean messageStarted = new AtomicBoolean(false);
        ModelEventSink sink = event -> {
            if (event instanceof AssistantMessageEvent.Start start) {
                if (messageStarted.compareAndSet(false, true)) {
                    segment.handle.emit(new AgentEvent.MessageStart(
                            segment.runKey, attemptId, start.partial()));
                }
                return;
            }
            if (event instanceof AssistantMessageEvent.Done done) {
                doneMessage.set(done.message());
            } else if (event instanceof AssistantMessageEvent.Error errorEvent) {
                sinkError.set(errorEvent.cause());
            }
            if (EffectiveModelOutput.isEffectiveOutput(event)) {
                firstOutputSeen.set(true);
                // Keep Done/Error from marking visible output so pre-content failures still qualify
                // for retry, overflow compaction recovery, failover, and pre-bill reservation release.
                if (!(event instanceof AssistantMessageEvent.Done)
                        && !(event instanceof AssistantMessageEvent.Error)) {
                    visibleOutputEmitted.set(true);
                }
            }
            segment.handle.emit(new AgentEvent.MessageDelta(segment.runKey, attemptId, event));
        };
        if (segment.lease.isFenceLost()
                || segment.lease.currentFence().isExpiredAt(deps.clock().instant())) {
            segment.markLeaseExpiredAndAbort("Execution fence lost or expired");
            throw new SessionConflictException(
                    segment.runKey.sessionId(),
                    "Execution fence lost or expired before provider invocation for run "
                            + segment.runKey.runId());
        }
        EventStream<AssistantMessageEvent, AssistantMessage> stream =
                provider.stream(request, attemptCancellation, sink);
        try {
            CompletableFuture<AssistantMessage> resultFuture = stream.result().toCompletableFuture();
            CompletableFuture<AssistantMessage> cancelGate = new CompletableFuture<>();
            AutoCloseable cancelReg = attemptCancellation.onCancel(() -> cancelGate.completeExceptionally(
                    JaException.cancelled(
                            RunSupport.defaultReason(attemptCancellation.reason(), "Operation aborted"))));
            AssistantMessage result;
            try {
                result = CompletableFuture.anyOf(resultFuture, cancelGate)
                        .thenApply(AssistantMessage.class::cast)
                        .join();
            } finally {
                RunSupport.closeQuietly(cancelReg, "model attempt cancellation registration");
                if (attemptCancellation.isCancelled() && !resultFuture.isDone()) {
                    resultFuture.cancel(true);
                }
            }
            Throwable streamFailure = sinkError.get();
            if (streamFailure != null) {
                throw RunSupport.toJaException(streamFailure, attemptCancellation.isCancelled());
            }
            AssistantMessage effective = doneMessage.get() != null ? doneMessage.get() : result;
            if (!messageStarted.get() && effective != null) {
                segment.handle.emit(new AgentEvent.MessageStart(segment.runKey, attemptId, effective));
            }
            return effective;
        } finally {
            stream.close();
        }
    }

    /** Releases pre-send rejections and marks ambiguous in-flight failures as unknown usage. */
    private static void reconcileFailedReservation(
            RunSegmentContext segment,
            BudgetReservation reservation,
            JaException error,
            boolean visibleOutputEmitted) {
        if (reservation == null) {
            return;
        }
        boolean definitivePreBillFailure = !visibleOutputEmitted && switch (error.errorCode()) {
            case INVALID_ARGUMENT,
                    UNAUTHORIZED,
                    EXECUTION_REJECTED,
                    RATE_LIMITED,
                    PROVIDER_NOT_FOUND,
                    UNSUPPORTED_MEDIA,
                    INVALID_ATTACHMENT,
                    ATTACHMENT_TOO_LARGE,
                    REQUEST_TOO_LARGE,
                    UNSUPPORTED_RESPONSE_FORMAT,
                    CONTEXT_LENGTH_EXCEEDED,
                    CLIENT_ERROR -> true;
            default -> false;
        };
        if (definitivePreBillFailure) {
            segment.budgetTracker.release(reservation);
        } else {
            segment.budgetTracker.markUnknown(reservation);
        }
    }

    /** Records provider prompt token count to calibrate future context estimates. */
    private void recordProviderAnchor(
            RunSegmentContext segment,
            PlannedRequest planned,
            ModelRef model,
            AssistantMessage assistant) {
        if (assistant.usage() == null || Usage.ZERO.equals(assistant.usage())) {
            return;
        }
        segment.contextManager().recordProviderUsage(
                model,
                model.api(),
                planned.requestFingerprint(),
                segment.session.tipEntryId(),
                segment.session.version(),
                planned.estimatedUsage().latestCompactionEntryId(),
                planned.estimatedUsage().estimatedInputTokens(),
                assistant.usage());
    }

    /**
     * Atomically commits the response and pins strategy/correction policy so recovery does not
     * reinterpret a valid response using mutable runtime capabilities or contract configuration.
     */
    private ModelResponseCommit commitSuccessfulModelResponse(
            RunSegmentContext segment,
            AssistantMessage assistant,
            ModelRef candidate,
            String attemptId,
            RunAccounting accounting) {
        List<Message> toAppend = new ArrayList<>(segment.pendingTurnMessages);
        int assistantOffset = toAppend.size();
        toAppend.add(assistant);

        OutputContract<?> contract = segment.handle.outputContract();
        OutputStrategyMode effectiveStrategy = contract == null
                ? null
                : segment.plannedOutputStrategy != null
                        ? segment.plannedOutputStrategy
                        : RunSupport.selectEffectiveOutputStrategy(deps, segment, candidate, contract);
        if (effectiveStrategy != null) {
            segment.selectedOutputStrategy = effectiveStrategy;
        }
        boolean syntheticOutputOnly = contract != null
                && assistant.hasToolCalls()
                && RunSupport.allSyntheticStructuredOutputCalls(assistant)
                && effectiveStrategy == OutputStrategyMode.TOOL_FALLBACK;
        boolean unexecutedToolCalls = !syntheticOutputOnly
                && assistant.hasToolCalls()
                && (assistant.stopReason() == StopReason.LENGTH
                        || assistant.stopReason() == StopReason.ABORTED
                        || assistant.stopReason() == StopReason.ERROR);
        List<ToolResultMessage> closedResults = List.of();
        ExecutionPhase nextPhase;
        RunState targetState = segment.run.state();
        List<ToolIntent> unexecutedClosedIntents = List.of();
        if (syntheticOutputOnly) {
            Instant ackTime = deps.clock().instant();
            List<ToolResultMessage> acks = new ArrayList<>(assistant.toolCalls().size());
            for (ToolCall call : assistant.toolCalls()) {
                acks.add(new ToolResultMessage(
                        call.id(),
                        call.name(),
                        List.of(TextContent.of("Structured output received for validation")),
                        false,
                        ackTime,
                        Duration.ZERO));
            }
            closedResults = List.copyOf(acks);
            toAppend.addAll(closedResults);
            nextPhase = ExecutionPhase.FINALIZE_TURN;
        } else if (unexecutedToolCalls) {
            String reason = "Model stopped with " + assistant.stopReason().name()
                    + "; tool call was not executed";
            ToolBatchExecutor.BatchOutcome closed = deps.toolBatchExecutor().failNotExecuted(
                    segment.runKey, assistant, reason);
            unexecutedClosedIntents = closed.intents();
            closedResults = closed.messages();
            toAppend.addAll(closedResults);
            if (assistant.stopReason() == StopReason.ABORTED || segment.isCancelled()) {
                if (segment.isRuntimeShutdown()) {
                    nextPhase = ExecutionPhase.FINALIZE_TURN;
                } else {
                    nextPhase = ExecutionPhase.FINALIZE_RUN;
                    // Record CANCEL_REQUESTED on the response commit when RUNNING cannot jump straight to CANCELLED.
                    targetState = segment.run.state().canTransitionTo(RunState.CANCELLED)
                            ? segment.run.state()
                            : RunState.CANCEL_REQUESTED;
                    segment.markCancelled(reason);
                }
            } else {
                nextPhase = ExecutionPhase.FINALIZE_TURN;
            }
        } else if (assistant.hasToolCalls()) {
            nextPhase = ExecutionPhase.PREPARE_TOOLS;
        } else {
            nextPhase = ExecutionPhase.FINALIZE_TURN;
        }

        List<SessionEntry> entries = RunCommitSupport.buildMessageEntries(deps, segment, toAppend);
        String assistantEntryId = entries.get(assistantOffset).id();
        String newTip = entries.getLast().id();

        PendingQueues remainingQueues = segment.consumingFollowUp
                ? new PendingQueues(segment.checkpoint.queues().steering(), List.of())
                : new PendingQueues(List.of(), segment.checkpoint.queues().followUp());
        Set<String> executableTools = segment.currentPlannedRequest != null
                ? segment.currentPlannedRequest.executableTools()
                : segment.checkpoint.turn().executableTools();
        Set<String> deferredCandidateTools = segment.currentPlannedRequest != null
                ? PrepareTurnPhase.extractDeferredCandidateNames(
                        segment.currentPlannedRequest.deferredCandidates())
                : segment.checkpoint.turn().deferredCandidateTools();
        TurnSnapshot updatedTurn = new TurnSnapshot(
                segment.checkpoint.turnIndex(),
                attemptId,
                candidate,
                segment.checkpoint.turn().requestFingerprint(),
                true,
                segment.checkpoint.turn().overflowRecoveryAttempts(),
                executableTools,
                false,
                deferredCandidateTools);
        OutputProgress currentOutput = segment.checkpoint.output();
        Integer maxCorrectionAttempts = currentOutput.maxCorrectionAttempts() != null
                ? currentOutput.maxCorrectionAttempts()
                : contract == null ? null : contract.maxCorrectionAttempts();
        OutputProgress committedOutput = new OutputProgress(
                currentOutput.contractId(),
                currentOutput.contractFingerprint(),
                currentOutput.correctionAttempts(),
                effectiveStrategy,
                maxCorrectionAttempts);
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                nextPhase,
                segment.checkpoint.turnIndex(),
                newTip,
                assistantEntryId,
                null,
                segment.checkpoint.profile(),
                updatedTurn,
                accounting,
                committedOutput,
                remainingQueues,
                segment.checkpoint.discoveredTools());
        List<JournalEventDraft> responseEvents = new ArrayList<>();
        responseEvents.add(RunCommitSupport.milestoneDraft(
                "message.end",
                assistantEntryId,
                JsonObject.builder()
                        .put("attemptId", attemptId)
                        .put("stopReason", assistant.stopReason().name())
                        .build()));
        responseEvents.addAll(RunCommitSupport.buildUnexecutedToolCloseDrafts(unexecutedClosedIntents));
        CommitResult committed = segment.commit(new RunCommit.CommitModelResponse(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(entries),
                targetState,
                nextPhase,
                nextCheckpoint,
                accounting,
                responseEvents));
        segment.pendingTurnMessages = List.of();
        segment.consumingFollowUp = false;
        segment.lastAssistantMessage = assistant;
        segment.lastToolResults = closedResults;
        segment.lastTurnUsage = assistant.usage();
        return new ModelResponseCommit(committed, unexecutedClosedIntents);
    }

    /** Detects upstream context-window overflow across structured codes and classifier heuristics. */
    private static boolean isContextOverflow(JaException error) {
        if (error.errorCode() == JaErrorCode.CONTEXT_LENGTH_EXCEEDED) {
            return true;
        }
        return ContextOverflowClassifier.classify(
                        error.httpStatus(), error.code(), null, error.getMessage(), error)
                .filter(classified -> classified.errorCode() == JaErrorCode.CONTEXT_LENGTH_EXCEEDED)
                .isPresent();
    }

    /** Evaluates ordered output guardrails before an assistant response commits or emits {@code MessageEnd}. */
    private OutputGuardOutcome evaluateOutputGuardrails(
            RunSegmentContext segment,
            AssistantMessage assistant,
            int attemptIndex,
            int outputGuardRetries) {
        List<OutputGuardrail> guardrails = deps.outputGuardrails();
        if (guardrails.isEmpty()) {
            return new OutputGuardOutcome.Accepted(assistant);
        }
        AssistantMessage current = assistant;
        OutputGuardContext context = new OutputGuardContext(
                segment.runKey.sessionKey(),
                segment.runKey.runId(),
                segment.checkpoint.turnIndex(),
                attemptIndex);
        Instant now = deps.clock().instant();
        for (OutputGuardrail guardrail : guardrails) {
            ContentGuardDecision decision = guardrail.evaluate(context, current);
            if (decision == null || decision instanceof ContentGuardDecision.Allow) {
                continue;
            }
            switch (decision) {
                case ContentGuardDecision.Transform transform -> {
                    if (!(transform.transformed() instanceof AssistantMessage replacement)) {
                        JaException error = JaException.internalError(
                                "Output guardrail '" + guardrail.name()
                                        + "' transformed response to non-assistant message",
                                null);
                        segment.handle.emit(new AgentEvent.GuardrailTriggered(
                                segment.runKey,
                                "output",
                                guardrail.name(),
                                "REJECT",
                                RunSupport.safeError(error.getMessage()),
                                now));
                        return new OutputGuardOutcome.Rejected(
                                JaErrorCode.INTERNAL_ERROR,
                                "Output guardrail '" + guardrail.name()
                                        + "' transformed response to non-assistant message");
                    }
                    current = replacement;
                    segment.handle.emit(new AgentEvent.GuardrailTriggered(
                            segment.runKey,
                            "output",
                            guardrail.name(),
                            "TRANSFORM",
                            RunSupport.safeError(transform.reason()),
                            now));
                }
                case ContentGuardDecision.Reject reject -> {
                    segment.handle.emit(new AgentEvent.GuardrailTriggered(
                            segment.runKey,
                            "output",
                            guardrail.name(),
                            "REJECT",
                            RunSupport.safeError(reject.reason()),
                            now));
                    return new OutputGuardOutcome.Rejected(
                            reject.errorCode(), reject.safeMessage());
                }
                case ContentGuardDecision.Retry retry -> {
                    if (outputGuardRetries < deps.maxOutputGuardRetries()) {
                        segment.handle.emit(new AgentEvent.GuardrailTriggered(
                                segment.runKey,
                                "output",
                                guardrail.name(),
                                "RETRY",
                                RunSupport.safeError(retry.reason()),
                                now));
                        return new OutputGuardOutcome.Retry(
                                retry.correctiveFeedback(), retry.reason());
                    }
                    String exhaustedReason = RunSupport.safeError(
                            "Output guardrail retry budget exhausted ("
                                    + deps.maxOutputGuardRetries() + "): " + retry.reason());
                    segment.handle.emit(new AgentEvent.GuardrailTriggered(
                            segment.runKey,
                            "output",
                            guardrail.name(),
                            "REJECT",
                            exhaustedReason,
                            now));
                    return new OutputGuardOutcome.Rejected(
                            JaErrorCode.EXECUTION_REJECTED, exhaustedReason);
                }
                default -> throw JaException.internalError(
                        "Unsupported ContentGuardDecision: " + decision.getClass().getName(), null);
            }
        }
        return new OutputGuardOutcome.Accepted(current);
    }

    /** Result of running the ordered output guardrail chain on one model response. */
    private sealed interface OutputGuardOutcome
            permits OutputGuardOutcome.Accepted,
                    OutputGuardOutcome.Retry,
                    OutputGuardOutcome.Rejected {
        record Accepted(AssistantMessage message) implements OutputGuardOutcome {
        }

        record Retry(String correctiveFeedback, String reason) implements OutputGuardOutcome {
        }

        record Rejected(JaErrorCode errorCode, String safeMessage) implements OutputGuardOutcome {
            /** Materializes the rejection as a non-retryable {@link JaException} at the throw site. */
            JaException toException() {
                return JaException.of(errorCode, false, null, null, safeMessage, null);
            }
        }
    }

    /** Pairs a committed model-response result with unexecuted tool intents awaiting live close. */
    private record ModelResponseCommit(
            CommitResult committed, List<ToolIntent> unexecutedClosedIntents) {
    }
}
