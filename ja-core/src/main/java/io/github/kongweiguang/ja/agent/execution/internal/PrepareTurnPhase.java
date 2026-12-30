/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionRequest;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.context.CompactionTrigger;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.output.StructuredOutputJson;
import io.github.kongweiguang.ja.agent.profile.PlannedRequest;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.profile.TurnPlanningInput;
import io.github.kongweiguang.ja.agent.run.TurnContext;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchCandidate;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Phase 1 executor: enforces deadlines and turn limits, prepares queued steering/follow-up entries,
 * collects dynamic context contributions once per turn, runs proactive threshold compaction, and
 * advances checkpoint state to {@link ExecutionPhase#CALL_MODEL}.
 *
 * <p>Also exposes shared compaction and planning helpers reused by {@link CallModelPhase} during
 * recovery directly into {@code CALL_MODEL} and reactive overflow compaction.
 *
 * @author kongweiguang
 */
final class PrepareTurnPhase {
    private final RunEngine.Dependencies deps;
    private final Duration ttftTimeout;
    private final FinalizeRunPhase finalizeRunPhase;

    PrepareTurnPhase(
            RunEngine.Dependencies deps,
            Duration ttftTimeout,
            FinalizeRunPhase finalizeRunPhase) {
        this.deps = deps;
        this.ttftTimeout = ttftTimeout;
        this.finalizeRunPhase = finalizeRunPhase;
    }

    /** Executes Phase 1 ({@link ExecutionPhase#PREPARE_TURN}). */
    void handle(RunSegmentContext segment) {
        if (segment.isCancelled()) {
            if (segment.isRuntimeShutdown()) {
                finalizeRunPhase.exitForRuntimeShutdown(segment);
                return;
            }
            finalizeRunPhase.transitionToFinalizeCancelled(segment);
            return;
        }
        if (RunSupport.pauseIfRequested(deps, segment)) {
            return;
        }
        RunProfile activeProfile = null;
        if (deps.profileResolver() != null) {
            // A retryable registry failure escapes as a pause signal; permanent revocation fails closed.
            activeProfile = RunSupport.refreshActiveAuthorization(deps, segment);
        }
        segment.budgetTracker.checkDeadline(segment.currentActiveDuration());
        int turnIndex = segment.checkpoint.turnIndex();
        int turnLimit = RunSupport.effectiveMaxTurns(deps, segment);
        if (turnIndex >= turnLimit) {
            throw JaException.budgetExceeded("Run exceeded maximum turn limit: " + turnLimit);
        }

        segment.preparePendingTurnMessages();
        SessionReadView persistedView = deps.sessionStore().readActive(segment.runKey.sessionKey());
        segment.session = persistedView.session();
        SessionReadView planningView = augmentWithPendingMessages(persistedView, segment.pendingTurnMessages);

        RunProfileSnapshot profile = segment.checkpoint.profile();
        ModelRef planningModel = segment.checkpoint.turn().model() != null
                ? segment.checkpoint.turn().model()
                : profile.defaultModel();
        // RequestPlanner resolves provider capabilities, so authorization must precede that lookup.
        RunSupport.verifyModelAuthorization(deps, segment, planningModel);
        TurnContext turnContext = new TurnContext(
                segment.runKey.sessionKey(),
                segment.runKey,
                turnIndex,
                planningModel,
                profile.thinkingLevel(),
                Usage.ZERO,
                segment.budgetTracker.snapshot(segment.currentActiveDuration()).consumedUsage(),
                profile.profileId(),
                null,
                List.of(),
                resolveTurnInputMessages(persistedView, segment.pendingTurnMessages));

        RunEngine.TurnCatalogSnapshot turnCatalog = segment.ensureTurnCatalog();
        if (segment.cachedContributions == null) {
            segment.cachedContributions = deps.requestPlanner()
                    .collectContributions(turnContext, segment.cancelToken, turnCatalog.contextContributors());
        }

        PlannedRequest planned =
                planTurnRequest(segment, turnContext, planningView, turnCatalog, activeProfile);
        if (segment.resolvedProfile.effectiveContextPolicy().autoEnabled()
                && !segment.thresholdCompactionAttempted
                && planned.estimatedUsage().exceedsTrigger()) {
            segment.thresholdCompactionAttempted = true;
            CompactionOutcome outcome = runCompaction(
                    segment,
                    CompactionTrigger.THRESHOLD,
                    CompactionRequest.threshold(),
                    planned);
            if (outcome.status() == CompactionStatus.CANCELLED || segment.isCancelled()) {
                if (segment.isRuntimeShutdown()) {
                    finalizeRunPhase.exitForRuntimeShutdown(segment);
                    return;
                }
                finalizeRunPhase.transitionToFinalizeCancelled(segment);
                return;
            }
            if (outcome.isApplied()) {
                commitCompaction(segment, outcome, CompactionTrigger.THRESHOLD, false);
                segment.contextManager().invalidateAnchor();
                SessionReadView refreshed = deps.sessionStore().readActive(segment.runKey.sessionKey());
                segment.session = refreshed.session();
                SessionReadView refreshedPlanning =
                        augmentWithPendingMessages(refreshed, segment.pendingTurnMessages);
                planned = planTurnRequest(
                        segment, turnContext, refreshedPlanning, turnCatalog, activeProfile);
            }
        }

        segment.currentPlannedRequest = planned;
        syncActiveDeferredCandidates(segment, planned);
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());

        TurnSnapshot nextTurn = new TurnSnapshot(
                turnIndex,
                segment.checkpoint.turn().attemptId(),
                planned.request().model(),
                planned.requestFingerprint(),
                false,
                segment.checkpoint.turn().overflowRecoveryAttempts(),
                planned.executableTools(),
                false,
                extractDeferredCandidateNames(planned.deferredCandidates()));
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.CALL_MODEL,
                turnIndex,
                segment.session.tipEntryId(),
                null,
                null,
                profile,
                nextTurn,
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                segment.checkpoint.discoveredTools());
        segment.commit(new RunCommit.AdvancePhase(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                ExecutionPhase.CALL_MODEL,
                segment.run.state(),
                nextCheckpoint,
                List.of(RunCommitSupport.milestoneDraft(
                        "context.usage_updated",
                        null,
                        JsonObject.builder()
                                .put("effectiveInputTokens", planned.estimatedUsage().effectiveInputTokens())
                                .put("inputLimitTokens", planned.estimatedUsage().inputLimitTokens())
                                .build())), List.of()));
        // Emit after AdvancePhase commits so live delivery consumes the committed journal cursor.
        segment.handle.emit(new AgentEvent.ContextUsageUpdated(segment.runKey, planned.estimatedUsage()));
        segment.handle.emit(new AgentEvent.BudgetUpdated(segment.runKey, accounting, profile.budget()));
    }

    /** Rebuilds the {@link PlannedRequest} when a segment recovers directly into {@code CALL_MODEL}. */
    PlannedRequest ensurePlannedRequest(RunSegmentContext segment) {
        if (segment.currentPlannedRequest != null) {
            return segment.currentPlannedRequest;
        }
        segment.preparePendingTurnMessages();
        SessionReadView persistedView = deps.sessionStore().readActive(segment.runKey.sessionKey());
        segment.session = persistedView.session();
        SessionReadView planningView = augmentWithPendingMessages(persistedView, segment.pendingTurnMessages);
        RunProfileSnapshot profile = segment.checkpoint.profile();
        ModelRef model = segment.checkpoint.turn().model() != null
                ? segment.checkpoint.turn().model()
                : profile.defaultModel();
        RunProfile activeProfile = null;
        if (deps.profileResolver() != null) {
            activeProfile = RunSupport.refreshActiveAuthorization(deps, segment);
        }
        RunSupport.verifyModelAuthorization(deps, segment, model);
        TurnContext turnContext = new TurnContext(
                segment.runKey.sessionKey(),
                segment.runKey,
                segment.checkpoint.turnIndex(),
                model,
                profile.thinkingLevel(),
                Usage.ZERO,
                segment.budgetTracker.snapshot(segment.currentActiveDuration()).consumedUsage(),
                profile.profileId(),
                null,
                List.of(),
                resolveTurnInputMessages(persistedView, segment.pendingTurnMessages));
        RunEngine.TurnCatalogSnapshot turnCatalog = segment.ensureTurnCatalog();
        if (segment.cachedContributions == null) {
            segment.cachedContributions = deps.requestPlanner()
                    .collectContributions(turnContext, segment.cancelToken, turnCatalog.contextContributors());
        }
        PlannedRequest planned =
                planTurnRequest(segment, turnContext, planningView, turnCatalog, activeProfile);
        segment.currentPlannedRequest = planned;
        syncActiveDeferredCandidates(segment, planned);
        return planned;
    }

    /**
     * Checks run time deadlines before invoking compaction and delegates per-chunk budget
     * reservation and settlement to the strategy via {@link io.github.kongweiguang.ja.agent.governance.BudgetTracker}
     * so billable summary calls are priced and capped against their concrete summary {@link ModelRef}.
     *
     * <p>Custom {@link io.github.kongweiguang.ja.agent.context.CompactionStrategy} implementations
     * that perform model calls must reserve and settle against the supplied {@code BudgetReserver};
     * {@code DefaultCompactionStrategy} handles this automatically when wired with
     * {@code ModelSummaryGenerator}.
     */
    CompactionOutcome runCompaction(
            RunSegmentContext segment,
            CompactionTrigger trigger,
            CompactionRequest request,
            PlannedRequest planned) {
        ContextUsage usage = planned.estimatedUsage();
        long fixedTokens = usage.systemTokens() + usage.toolSchemaTokens() + usage.responseSchemaTokens();
        segment.budgetTracker.checkDeadline(segment.currentActiveDuration());
        segment.handle.emit(new AgentEvent.ContextCompactionStarted(
                segment.runKey, trigger, usage.effectiveInputTokens()));
        SessionTree tree = deps.sessionStore().readTree(segment.runKey.sessionKey());
        long modelCallsBefore = segment.budgetTracker.snapshot(segment.currentActiveDuration()).modelCalls();
        Instant deadlineInstant = segment.effectiveDeadlineInstant();
        AtomicBoolean deadlineExceeded = new AtomicBoolean(false);
        CompactionOutcome outcome;
        segment.budgetTracker.attachOwnershipGuard(
                () -> segment.verifySegmentOwnershipOrConflict("compaction"));
        try (CancellationTokenSource compactionCancel = new CancellationTokenSource();
                AutoCloseable link = RunSupport.linkCancellation(segment.cancelToken, compactionCancel);
                AutoCloseable deadlineTimer = RunSupport.scheduleBudgetDeadlineTimer(
                        segment, compactionCancel, deadlineExceeded)) {
            outcome = deps.compactionStrategy().compact(
                    tree,
                    segment.resolvedProfile.effectiveContextPolicy(),
                    request,
                    fixedTokens,
                    usage.effectiveInputTokens(),
                    usage.source(),
                    segment.budgetTracker,
                    deadlineInstant,
                    ttftTimeout,
                    compactionCancel);
        } catch (SessionConflictException conflict) {
            RunAccounting partial = segment.budgetTracker.snapshot(segment.currentActiveDuration());
            RunAccounting persisted = segment.checkpoint.accounting();
            if (segment.executionSegment != null
                    && (partial.modelCalls() > persisted.modelCalls()
                            || partial.consumedUsage().totalTokens() > persisted.consumedUsage().totalTokens()
                            || (partial.unknownUsagePresent() && !persisted.unknownUsagePresent()))) {
                segment.executionSegment.recordSettledAccounting(partial);
            }
            throw conflict;
        } catch (JaException error) {
            if (deadlineExceeded.get()) {
                throw JaException.of(
                        JaErrorCode.BUDGET_EXCEEDED,
                        false,
                        null,
                        null,
                        "Run budget deadline exceeded during compaction",
                        error);
            }
            throw error;
        } catch (Exception error) {
            if (deadlineExceeded.get()) {
                throw JaException.of(
                        JaErrorCode.BUDGET_EXCEEDED,
                        false,
                        null,
                        null,
                        "Run budget deadline exceeded during compaction",
                        error);
            }
            throw JaException.internalError("Failed to manage compaction lifecycle", error);
        } finally {
            segment.budgetTracker.attachOwnershipGuard(null);
        }
        // Only record summary usage when the strategy did not already reserve/settle against the tracker
        // (legacy 7-arg CompactionStrategy implementations), avoiding double-charging ModelSummaryGenerator.
        if (segment.budgetTracker.snapshot(segment.currentActiveDuration()).modelCalls() == modelCallsBefore
                && outcome.summaryUsage() != null
                && outcome.summaryUsage().totalTokens() > 0) {
            segment.budgetTracker.recordCompactionUsage(planned.request().model(), outcome.summaryUsage());
        }
        if (deadlineExceeded.get()) {
            segment.handle.emit(new AgentEvent.ContextCompactionEnded(segment.runKey, trigger, outcome));
            throw JaException.budgetExceeded("Run budget deadline exceeded during compaction");
        }
        // Applied compactions emit ContextCompactionEnded in commitCompaction after CommitCompaction
        // appends the durable journal milestone, so live envelopes carry the exact journal cursor.
        if (!outcome.isApplied() || segment.isCancelled()) {
            segment.handle.emit(new AgentEvent.ContextCompactionEnded(segment.runKey, trigger, outcome));
        }
        return outcome;
    }

    /** Persists an applied compaction boundary and optionally increments overflow recovery count. */
    void commitCompaction(
            RunSegmentContext segment,
            CompactionOutcome outcome,
            CompactionTrigger trigger,
            boolean overflowRecovery) {
        Instant now = deps.clock().instant();
        String entryId = "cmp-" + UUID.randomUUID();
        SessionEntry compactionEntry = SessionEntry.compaction(
                entryId,
                segment.session.sessionId(),
                segment.session.tipEntryId(),
                segment.session.version() + 1L,
                outcome.payload(),
                now);
        TurnSnapshot currentTurn = segment.checkpoint.turn();
        TurnSnapshot nextTurn = overflowRecovery
                ? new TurnSnapshot(
                        currentTurn.turnIndex(),
                        currentTurn.attemptId(),
                        currentTurn.model(),
                        currentTurn.requestFingerprint(),
                        false,
                        currentTurn.overflowRecoveryAttempts() + 1,
                        currentTurn.executableTools(),
                        false,
                        currentTurn.deferredCandidateTools())
                : currentTurn;
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                overflowRecovery ? ExecutionPhase.PREPARE_TURN : segment.checkpoint.phase(),
                segment.checkpoint.turnIndex(),
                entryId,
                segment.checkpoint.assistantEntryId(),
                segment.checkpoint.batchId(),
                segment.checkpoint.profile(),
                nextTurn,
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                segment.checkpoint.discoveredTools());
        segment.commit(new RunCommit.CommitCompaction(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.single(compactionEntry),
                nextCheckpoint,
                accounting,
                List.of(RunCommitSupport.milestoneDraft(
                        "context.compaction_ended",
                        entryId,
                        JsonObject.builder()
                                .put("trigger", trigger.name())
                                .put("status", outcome.status().name())
                                .put("tokensBefore", outcome.payload().tokensBefore())
                                .put("tokensAfter", outcome.payload().tokensAfter())
                                .build()))));
        segment.handle.emit(new AgentEvent.ContextCompactionEnded(segment.runKey, trigger, outcome));
    }

    /**
     * Resolves the current turn's active user inputs: uncommitted steering/follow-up messages when
     * queued for this turn, otherwise contiguous trailing user messages from the active path in
     * chronological order.
     */
    private static List<Message> resolveTurnInputMessages(
            SessionReadView persistedView, List<UserMessage> pendingTurnMessages) {
        if (!pendingTurnMessages.isEmpty()) {
            return List.copyOf(pendingTurnMessages);
        }
        List<SessionEntry> entries = persistedView.activeEntries();
        List<Message> trailing = new ArrayList<>();
        for (int i = entries.size() - 1; i >= 0; i--) {
            SessionEntry entry = entries.get(i);
            if (entry.type() != EntryType.MESSAGE) {
                break;
            }
            // Skip externalized attachment blob I/O: contributors only inspect text/turn metadata.
            Message decoded = MessageCodec.fromJsonWithoutAttachments(entry.payload());
            if (decoded instanceof UserMessage) {
                trailing.add(decoded);
            } else {
                break;
            }
        }
        if (trailing.size() > 1) {
            Collections.reverse(trailing);
        }
        return List.copyOf(trailing);
    }

    /** Appends uncommitted turn messages onto an in-memory read view solely for accurate planning. */
    private SessionReadView augmentWithPendingMessages(
            SessionReadView baseView, List<UserMessage> pending) {
        if (pending.isEmpty()) {
            return baseView;
        }
        List<SessionEntry> combined = new ArrayList<>(baseView.activeEntries());
        String parentId = baseView.session().tipEntryId();
        long revision = baseView.session().version();
        Instant now = deps.clock().instant();
        for (UserMessage message : pending) {
            revision++;
            String entryId = "pending-" + UUID.randomUUID();
            combined.add(SessionEntry.message(
                    entryId, baseView.session().sessionId(), parentId, revision, message, now));
            parentId = entryId;
        }
        return new SessionReadView(baseView.session(), baseView.boundary(), combined, baseView.revision());
    }

    /** Invokes {@link io.github.kongweiguang.ja.agent.profile.RequestPlanner} reusing cached contributions so replans never double-fetch. */
    private PlannedRequest planTurnRequest(
            RunSegmentContext segment,
            TurnContext turnContext,
            SessionReadView planningView,
            RunEngine.TurnCatalogSnapshot turnCatalog,
            RunProfile activeProfile) {
        OutputContract<?> contract = segment.handle.outputContract();
        long schemaTokens = contract == null
                ? 0L
                : Math.max(1L, StructuredOutputJson.canonical(contract.schema()).length() / 4L);
        RunProfileSnapshot profile = segment.checkpoint.profile();
        Double effectiveTemperature = profile.temperature() != null
                ? profile.temperature()
                : segment.handle.temperature();
        Integer effectiveMaxTokens = profile.maxTokens() != null
                ? profile.maxTokens()
                : segment.handle.maxTokens();
        TurnPlanningInput input = new TurnPlanningInput(
                turnContext,
                profile,
                planningView,
                turnCatalog.toolCatalog(),
                segment.handle.systemPrompt(),
                turnCatalog.promptSections(),
                segment.cachedContributions,
                null,
                null,
                effectiveTemperature,
                effectiveMaxTokens,
                schemaTokens,
                segment.cancelToken);
        PlannedRequest planned = deps.requestPlanner().prepare(
                input,
                segment.contextManager(),
                turnCatalog.contextContributors(),
                deps.toolSearchOptions(),
                segment.checkpoint.discoveredTools(),
                deps.profileCeiling(),
                activeProfile);
        // TurnPlanner and ModelRouter are untrusted narrowing hooks. Re-check their actual
        // output before the planned request can reach a provider stream or tool preflight.
        try {
            RunSupport.verifyModelAuthorization(deps, segment, planned.request().model());
            for (var definition : planned.request().tools()) {
                AgentTool tool = turnCatalog.toolCatalog().find(definition.name()).orElse(null);
                if (tool != null) {
                    if (RunSupport.isBuiltInToolSearch(deps, tool)) {
                        continue;
                    }
                    RunSupport.verifyToolAuthorization(deps, segment, tool);
                }
            }
            return planned;
        } catch (RuntimeException error) {
            // Planner reservations are owned by this segment; do not leak them when live
            // authorization rejects the planned route or a transient resolver pauses the run.
            if (planned.budgetReservation() != null) {
                segment.budgetTracker.release(planned.budgetReservation());
            }
            throw error;
        }
    }

    /** Publishes the active turn's authorized deferred candidates for {@code tool_search} lookup. */
    private void syncActiveDeferredCandidates(RunSegmentContext segment, PlannedRequest planned) {
        deps.deferredCandidateUpdater().accept(segment.runKey, planned.deferredCandidates());
    }

    /** Extracts frozen deferred candidate tool names for durable checkpoint persistence. */
    static Set<String> extractDeferredCandidateNames(List<ToolSearchCandidate> candidates) {
        if (candidates == null || candidates.isEmpty()) {
            return Set.of();
        }
        Set<String> names = new HashSet<>(candidates.size());
        for (ToolSearchCandidate candidate : candidates) {
            names.add(candidate.name());
        }
        return Set.copyOf(names);
    }
}
