/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.observability.micrometer;

import io.github.kongweiguang.ja.agent.context.CompactionDetails;
import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Per-run lifecycle subscriber translating all 27 Ja 1.0 {@link AgentEvent} types into
 * low-cardinality metrics and explicit-parent Observation spans.
 *
 * <p>Owns an atomic per-run state machine ({@code INIT -> ACTIVE <-> WAITING -> TERMINAL}). Gauge
 * adjustments occur only on successful CAS transitions, so duplicate, late, or terminal callbacks
 * never double-decrement or drive gauges negative. Every callback traps {@link RuntimeException}
 * so observability faults never disrupt runtime execution.
 *
 * @author kongweiguang
 */
public final class RunEventSubscriber implements EventSubscriber<AgentEvent>, AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(RunEventSubscriber.class);

    private enum LifecycleState {
        INIT,
        ACTIVE,
        WAITING,
        TERMINAL
    }

    private record ActiveTiming(long accumulatedNanos, long activeStartNanos) {
        static ActiveTiming started(long nowNanos) {
            return new ActiveTiming(0L, nowNanos);
        }

        static ActiveTiming paused() {
            return new ActiveTiming(0L, -1L);
        }

        ActiveTiming pause(long nowNanos) {
            if (activeStartNanos < 0L) {
                return this;
            }
            return new ActiveTiming(addNonNegative(accumulatedNanos, elapsedNanos(activeStartNanos, nowNanos)), -1L);
        }

        ActiveTiming resume(long nowNanos) {
            return activeStartNanos >= 0L ? this : new ActiveTiming(accumulatedNanos, nowNanos);
        }

        Duration finish(long nowNanos) {
            return Duration.ofNanos(pause(nowNanos).accumulatedNanos);
        }
    }

    private record PendingModelCall(String provider, String api, String model) {
    }

    private record ToolStart(String toolName, long startNanos) {
    }

    /** Composite key isolating creation timestamps when distinct batches reuse item IDs. */
    private record SuspensionKey(String batchId, String itemId) {
    }

    private final MicrometerAgentMetrics metrics;
    private final MicrometerAgentObservation.RunObservation observationSession;
    private final LongSupplier nanoClock;
    private final Clock wallClock;
    private final AtomicReference<LifecycleState> state = new AtomicReference<>(LifecycleState.INIT);
    private final Object timingLock = new Object();
    private final Object costLock = new Object();

    private ActiveTiming runTiming = ActiveTiming.paused();
    private final Map<Integer, ActiveTiming> turnTimings = new HashMap<>();
    private MoneyAmount lastEstimatedCost;

    private final ConcurrentHashMap<String, ToolStart> toolStarts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PendingModelCall> modelCalls = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<SuspensionKey, Instant> suspensionCreatedAt = new ConcurrentHashMap<>();

    /** Creates a subscriber using the system monotonic and wall clocks. */
    public RunEventSubscriber(MicrometerAgentMetrics metrics, MicrometerAgentObservation observations) {
        this(metrics, observations, System::nanoTime, Clock.systemUTC());
    }

    /** Creates a subscriber with injectable clocks for deterministic lifecycle timing tests. */
    public RunEventSubscriber(
            MicrometerAgentMetrics metrics,
            MicrometerAgentObservation observations,
            LongSupplier nanoClock,
            Clock wallClock) {
        this.metrics = metrics;
        this.observationSession = observations == null ? null : observations.newRunObservation();
        this.nanoClock = nanoClock == null ? System::nanoTime : nanoClock;
        this.wallClock = wallClock == null ? Clock.systemUTC() : wallClock;
    }

    /** Returns the current atomic lifecycle state for diagnostics and tests. */
    public String lifecycleState() {
        return state.get().name();
    }

    /** Dispatches one sequenced event with fault isolation and a single TERMINAL short-circuit. */
    @Override
    public void onEvent(SequencedEvent<AgentEvent> sequenced) {
        try {
            if (sequenced == null || sequenced.event() == null || state.get() == LifecycleState.TERMINAL) {
                return;
            }
            switch (sequenced.event()) {
                case AgentEvent.RunStarted ignored -> handleRunStarted();
                case AgentEvent.TurnStarted started -> handleTurnStarted(started.turnIndex());
                case AgentEvent.ModelCallStarted started -> handleModelCallStarted(started);
                case AgentEvent.ModelCallEnded ended -> handleModelCallEnded(ended);
                case AgentEvent.DraftReset reset -> handleDraftReset(reset);
                case AgentEvent.ToolExecutionStart started -> handleToolStarted(started);
                case AgentEvent.ToolExecutionEnd ended -> handleToolEnded(ended);
                case AgentEvent.ToolOutcomeUnknown unknown -> handleToolOutcomeUnknown(unknown);
                case AgentEvent.ToolOutcomeResolved resolved -> {
                    if (metrics != null) {
                        metrics.recordToolOutcomeResolved(resolved.disposition());
                    }
                }
                case AgentEvent.ContextUsageUpdated updated -> handleContextUsageUpdated(updated);
                case AgentEvent.ContextCompactionStarted started -> {
                    if (observationSession != null) {
                        observationSession.onCompactionStarted(started.trigger().name());
                    }
                }
                case AgentEvent.ContextCompactionEnded ended -> handleContextCompactionEnded(ended);
                case AgentEvent.SuspensionOpened opened -> handleSuspensionOpened(opened);
                case AgentEvent.SuspensionItemResolved resolved -> handleSuspensionItemResolved(resolved);
                case AgentEvent.RunSuspended ignored -> handleRunSuspended();
                case AgentEvent.RunPaused ignored -> handleRunSuspended();
                case AgentEvent.RunResumed ignored -> handleRunResumed();
                case AgentEvent.BudgetUpdated updated -> handleBudgetUpdated(updated);
                case AgentEvent.LoopGuardTriggered triggered -> {
                    if (metrics != null) {
                        metrics.recordLoopGuardTriggered(triggered.action());
                    }
                }
                case AgentEvent.OutputCorrectionRequested correction -> {
                    if (metrics != null) {
                        metrics.recordOutputCorrection("other", correction.reason());
                    }
                }
                case AgentEvent.SubRunEnded ended -> {
                    if (metrics != null) {
                        metrics.recordSubRun(ended.terminalState().name());
                    }
                }
                case AgentEvent.TurnEnd ended -> handleTurnEnded(ended.turnIndex());
                case AgentEvent.RunCompleted completed -> handleRunCompleted(completed);
                case AgentEvent.RunFailed failed ->
                        finishTerminal(failed.terminalState() == RunState.CANCELLED ? "cancelled" : "error");
                default -> {
                }
            }
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to process Ja observability event", failure);
        }
    }

    /** Marks the run stream abnormal without leaking the throwable or its message. */
    @Override
    public void onError(Throwable error) {
        try {
            finishTerminal("error");
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to process Ja observability error callback", failure);
        }
    }

    /** Closes any still-open lifecycle state if the stream ends without an explicit terminal event. */
    @Override
    public void onComplete() {
        try {
            finishTerminal("other");
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to process Ja observability completion callback", failure);
        }
    }

    /** Releases any gauge slot owned by a detached observer without recording a run outcome. */
    public void detach() {
        close();
    }

    /** Releases any gauge slot still owned by a detached subscription and closes open observations. */
    @Override
    public void close() {
        try {
            releaseOnDetach();
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to detach Ja observability run subscriber", failure);
        }
    }

    /** Transitions INIT -> ACTIVE once and records the active run start. */
    private void handleRunStarted() {
        if (!state.compareAndSet(LifecycleState.INIT, LifecycleState.ACTIVE)) {
            return;
        }
        startRunTiming("Failed to start Ja run timing");
        if (metrics != null) {
            metrics.activateRun();
        }
        if (observationSession != null) {
            observationSession.onRunStarted();
        }
    }

    /** Transitions ACTIVE -> WAITING once, moving the gauge and pausing active timing. */
    private void handleRunSuspended() {
        if (!state.compareAndSet(LifecycleState.ACTIVE, LifecycleState.WAITING)) {
            return;
        }
        if (metrics != null) {
            metrics.suspendRun();
        }
        updateActiveTiming(true);
        if (observationSession != null) {
            observationSession.onSuspended();
        }
    }

    /**
     * Transitions into ACTIVE from WAITING (normal resume) or INIT (restored run after restart).
     *
     * <p>A restored run's new subscriber never saw RunStarted/RunSuspended, so RunResumed must
     * acquire exactly one active slot without touching waitingRuns; only WAITING may decrement it.
     */
    private void handleRunResumed() {
        while (true) {
            LifecycleState current = state.get();
            if (current == LifecycleState.TERMINAL || current == LifecycleState.ACTIVE) {
                return;
            }
            if (!state.compareAndSet(current, LifecycleState.ACTIVE)) {
                continue;
            }
            if (current == LifecycleState.WAITING) {
                if (metrics != null) {
                    metrics.resumeRun();
                }
                updateActiveTiming(false);
                if (observationSession != null) {
                    observationSession.onResumed();
                }
            } else {
                startRunTiming("Failed to start restored Ja run timing");
                if (metrics != null) {
                    metrics.activateRun();
                }
                if (observationSession != null) {
                    observationSession.onRunStarted();
                }
            }
            return;
        }
    }

    private void startRunTiming(String failureMessage) {
        try {
            long now = nanoClock.getAsLong();
            synchronized (timingLock) {
                runTiming = ActiveTiming.started(now);
            }
        } catch (RuntimeException failure) {
            LOGGER.debug(failureMessage, failure);
        }
    }

    private void handleRunCompleted(AgentEvent.RunCompleted completed) {
        AgentResult<?> result = completed.result();
        String outcome = result == null ? "success" : switch (result.state()) {
            case CANCELLED -> "cancelled";
            case FAILED -> "error";
            case COMPLETED -> "success";
            default -> "other";
        };
        finishTerminal(outcome);
    }

    private void handleTurnStarted(int turnIndex) {
        long now = nanoClock.getAsLong();
        synchronized (timingLock) {
            if (turnTimings.containsKey(turnIndex)) {
                return;
            }
            turnTimings.put(
                    turnIndex,
                    state.get() == LifecycleState.ACTIVE ? ActiveTiming.started(now) : ActiveTiming.paused());
        }
        if (observationSession != null) {
            observationSession.onTurnStarted(turnIndex);
        }
    }

    private void handleTurnEnded(int turnIndex) {
        ActiveTiming timing;
        synchronized (timingLock) {
            timing = turnTimings.remove(turnIndex);
        }
        if (timing == null) {
            return;
        }
        if (metrics != null) {
            metrics.recordTurn("success", timing.finish(nanoClock.getAsLong()));
        }
        if (observationSession != null) {
            observationSession.onTurnEnded(turnIndex, "success");
        }
    }

    private void handleModelCallStarted(AgentEvent.ModelCallStarted started) {
        ModelRef model = started.model();
        String key = started.attemptId();
        modelCalls.put(key, new PendingModelCall(model.provider(), model.api(), model.model()));
        if (observationSession != null) {
            observationSession.onModelStarted(key, model.provider(), model.api(), model.model());
        }
    }

    private void handleModelCallEnded(AgentEvent.ModelCallEnded ended) {
        String key = ended.attemptId();
        PendingModelCall pending = modelCalls.remove(key);
        ModelRef model = ended.model();
        String provider = model != null ? model.provider() : (pending == null ? "other" : pending.provider());
        String api = model != null ? model.api() : (pending == null ? "other" : pending.api());
        String outcome = deriveModelOutcome(ended);
        if (metrics != null) {
            metrics.recordModelCall(provider, api, outcome, ended.duration(), ended.usage());
        }
        if (observationSession != null) {
            observationSession.onModelEnded(key, outcome, ended.stopReason(), ended.usage());
        }
    }

    private void handleDraftReset(AgentEvent.DraftReset reset) {
        modelCalls.remove(reset.oldAttemptId());
        if (observationSession != null) {
            observationSession.onModelEnded(reset.oldAttemptId(), "cancelled", null, null);
        }
        if (metrics != null) {
            metrics.recordDraftReset(reset.reason());
        }
    }

    private void handleToolStarted(AgentEvent.ToolExecutionStart started) {
        toolStarts.putIfAbsent(started.toolCallId(), new ToolStart(started.toolName(), nanoClock.getAsLong()));
        if (observationSession != null) {
            observationSession.onToolStarted(started.toolCallId(), started.toolName());
        }
    }

    private void handleToolEnded(AgentEvent.ToolExecutionEnd ended) {
        ToolStart started = toolStarts.remove(ended.toolCallId());
        Duration elapsed = started == null
                ? Duration.ZERO
                : Duration.ofNanos(elapsedNanos(started.startNanos(), nanoClock.getAsLong()));
        Duration reported = ended.result().duration();
        Duration measured = reported != null && reported.compareTo(elapsed) > 0 ? reported : elapsed;
        String outcome = ended.result().isError() ? "error" : "success";
        if (metrics != null) {
            metrics.recordToolCall(ended.toolName(), outcome, measured);
        }
        if (observationSession != null) {
            observationSession.onToolEnded(ended.toolCallId(), outcome);
        }
    }

    private void handleToolOutcomeUnknown(AgentEvent.ToolOutcomeUnknown unknown) {
        toolStarts.remove(unknown.toolCallId());
        if (metrics != null) {
            metrics.recordToolOutcomeUnknown(unknown.toolName());
        }
        if (observationSession != null) {
            observationSession.onToolEnded(unknown.toolCallId(), "other");
        }
    }

    private void handleSuspensionOpened(AgentEvent.SuspensionOpened opened) {
        SuspensionBatch batch = opened.batch();
        Instant createdAt = batch.createdAt();
        SuspensionKind firstKind = null;
        boolean mixedKinds = false;
        for (SuspensionItem item : batch.items()) {
            SuspensionKind kind = item.kind();
            if (firstKind == null) {
                firstKind = kind;
            } else if (firstKind != kind) {
                mixedKinds = true;
            }
            Instant previous = suspensionCreatedAt.putIfAbsent(
                    new SuspensionKey(batch.batchId(), item.itemId()), createdAt);
            if (previous == null && metrics != null) {
                String approvalTool = item.request() instanceof ApprovalRequest req ? req.toolName() : null;
                metrics.recordSuspensionOpened(kind, approvalTool);
            }
        }
        if (observationSession != null) {
            String kindTag = mixedKinds
                    ? "mixed"
                    : (firstKind == null ? "other" : firstKind.name().toLowerCase(Locale.ROOT));
            observationSession.onSuspensionOpened(kindTag);
        }
    }

    /**
     * Records suspension resolution decision and wait duration. Falls back to {@link Duration#ZERO}
     * after a restart when {@code SuspensionOpened} was never observed by this subscriber.
     */
    private void handleSuspensionItemResolved(AgentEvent.SuspensionItemResolved resolved) {
        SuspensionItem item = resolved.item();
        if (item == null) {
            return;
        }
        Instant created = suspensionCreatedAt.remove(new SuspensionKey(resolved.batchId(), item.itemId()));
        Duration wait = Duration.ZERO;
        if (created != null) {
            Instant resolvedAt = item.decidedAt() != null ? item.decidedAt() : Instant.now(wallClock);
            Duration measured = Duration.between(created, resolvedAt);
            if (!measured.isNegative()) {
                wait = measured;
            }
        }
        if (metrics != null) {
            metrics.recordSuspensionItemResolved(item, wait);
        }
    }

    /** Records budget updates and non-negative incremental cost deltas to prevent double-counting. */
    private void handleBudgetUpdated(AgentEvent.BudgetUpdated updated) {
        RunAccounting accounting = updated.accounting();
        if (accounting == null || metrics == null) {
            return;
        }
        MoneyAmount currentCost = accounting.estimatedCost();
        String currency = null;
        BigDecimal costDelta = null;
        if (currentCost != null) {
            currency = currentCost.currency();
            synchronized (costLock) {
                if (lastEstimatedCost == null || !currency.equals(lastEstimatedCost.currency())) {
                    costDelta = currentCost.amount();
                    lastEstimatedCost = currentCost;
                } else {
                    BigDecimal diff = currentCost.amount().subtract(lastEstimatedCost.amount());
                    if (diff.signum() > 0) {
                        costDelta = diff;
                        lastEstimatedCost = currentCost;
                    } else {
                        costDelta = BigDecimal.ZERO;
                    }
                }
            }
        }
        metrics.recordBudgetUpdated(accounting.unknownUsagePresent(), currency, costDelta);
    }

    private void handleContextUsageUpdated(AgentEvent.ContextUsageUpdated updated) {
        ContextUsage usage = updated.usage();
        if (usage != null && metrics != null) {
            metrics.recordContextUsage(usage.source().name(), usage.utilizationRatio());
        }
    }

    /** Records compaction metrics and closes the observation across all four terminal statuses. */
    private void handleContextCompactionEnded(AgentEvent.ContextCompactionEnded ended) {
        CompactionOutcome outcome = ended.outcome();
        CompactionStatus status = outcome.status();
        CompactionPayload payload = outcome.payload();
        CompactionDetails details = payload == null ? null : payload.details();
        String trigger = details != null && details.trigger() != null ? details.trigger() : ended.trigger().name();
        String strategy = details == null ? null : details.strategy();
        long tokensBefore = payload == null ? 0L : payload.tokensBefore();
        long tokensAfter = payload == null ? 0L : payload.tokensAfter();
        if (metrics != null) {
            metrics.recordCompactionEnded(
                    trigger, strategy, status, tokensBefore, tokensAfter, outcome.duration(), outcome.summaryUsage());
        }
        if (observationSession != null) {
            observationSession.onCompactionEnded(trigger, strategy, status, outcome.reason());
        }
    }

    private LifecycleState transitionToTerminal() {
        while (true) {
            LifecycleState current = state.get();
            if (current == LifecycleState.TERMINAL) {
                return LifecycleState.TERMINAL;
            }
            if (state.compareAndSet(current, LifecycleState.TERMINAL)) {
                return current;
            }
        }
    }

    private void releaseOwnedSlot(LifecycleState previous) {
        if (metrics == null) {
            return;
        }
        if (previous == LifecycleState.ACTIVE) {
            metrics.completeActiveRun();
        } else if (previous == LifecycleState.WAITING) {
            metrics.completeWaitingRun();
        }
    }

    private void clearTrackedState() {
        synchronized (timingLock) {
            turnTimings.clear();
        }
        toolStarts.clear();
        modelCalls.clear();
        suspensionCreatedAt.clear();
    }

    /** Detaches without recording a terminal run outcome while still releasing the owned gauge slot. */
    private void releaseOnDetach() {
        LifecycleState previous = transitionToTerminal();
        if (previous == LifecycleState.TERMINAL) {
            return;
        }
        releaseOwnedSlot(previous);
        clearTrackedState();
        if (observationSession != null) {
            observationSession.onTerminal("other");
        }
    }

    /** Transitions to TERMINAL once, releases the gauge slot, closes timers/spans, and records metrics. */
    private void finishTerminal(String outcome) {
        LifecycleState previous = transitionToTerminal();
        if (previous == LifecycleState.TERMINAL) {
            return;
        }
        if (previous == LifecycleState.INIT) {
            clearTrackedState();
            if (observationSession != null) {
                observationSession.onTerminal(outcome);
            }
            return;
        }
        releaseOwnedSlot(previous);

        long now = nanoClock.getAsLong();
        Duration runDuration;
        List<Integer> openTurnIndexes = new ArrayList<>();
        List<Duration> openTurnDurations = new ArrayList<>();
        synchronized (timingLock) {
            runDuration = runTiming.finish(now);
            for (Map.Entry<Integer, ActiveTiming> entry : turnTimings.entrySet()) {
                openTurnIndexes.add(entry.getKey());
                openTurnDurations.add(entry.getValue().finish(now));
            }
            turnTimings.clear();
        }
        for (int index = 0; index < openTurnIndexes.size(); index++) {
            int turnIndex = openTurnIndexes.get(index);
            if (metrics != null) {
                metrics.recordTurn(outcome, openTurnDurations.get(index));
            }
            if (observationSession != null) {
                observationSession.onTurnEnded(turnIndex, outcome);
            }
        }

        List<Map.Entry<String, ToolStart>> openTools = new ArrayList<>(toolStarts.entrySet());
        toolStarts.clear();
        for (Map.Entry<String, ToolStart> entry : openTools) {
            Duration measured = Duration.ofNanos(elapsedNanos(entry.getValue().startNanos(), now));
            if (metrics != null) {
                metrics.recordToolCall(entry.getValue().toolName(), outcome, measured);
            }
            if (observationSession != null) {
                observationSession.onToolEnded(entry.getKey(), outcome);
            }
        }
        modelCalls.clear();
        suspensionCreatedAt.clear();
        if (metrics != null) {
            metrics.recordRun(outcome, runDuration);
        }
        if (observationSession != null) {
            observationSession.onTerminal(outcome);
        }
    }

    /** Pauses or resumes the run and all active turn timers around suspension waits. */
    private void updateActiveTiming(boolean pause) {
        try {
            long now = nanoClock.getAsLong();
            synchronized (timingLock) {
                runTiming = pause ? runTiming.pause(now) : runTiming.resume(now);
                for (Map.Entry<Integer, ActiveTiming> entry : turnTimings.entrySet()) {
                    entry.setValue(pause ? entry.getValue().pause(now) : entry.getValue().resume(now));
                }
            }
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to {} Ja active timing", pause ? "pause" : "resume", failure);
        }
    }

    private static String deriveModelOutcome(AgentEvent.ModelCallEnded ended) {
        if (ended.error() != null) {
            return "error";
        }
        String stopReason = ended.stopReason();
        if (stopReason == null || stopReason.isBlank()) {
            return "success";
        }
        String normalized = stopReason.trim().toLowerCase(Locale.ROOT);
        if (normalized.contains("abort") || normalized.contains("cancel")) {
            return "cancelled";
        }
        if (normalized.contains("error") || normalized.contains("fail")) {
            return "error";
        }
        return "success";
    }

    private static long elapsedNanos(long startNanos, long nowNanos) {
        if (nowNanos <= startNanos) {
            return 0L;
        }
        long elapsed = nowNanos - startNanos;
        return elapsed < 0L ? Long.MAX_VALUE : elapsed;
    }

    private static long addNonNegative(long accumulated, long delta) {
        if (delta <= 0L) {
            return accumulated;
        }
        return Long.MAX_VALUE - accumulated < delta ? Long.MAX_VALUE : accumulated + delta;
    }
}
