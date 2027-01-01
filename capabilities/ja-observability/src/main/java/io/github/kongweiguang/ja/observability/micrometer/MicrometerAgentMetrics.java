/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.observability.micrometer;

import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.ToDoubleFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns Ja Micrometer metrics (runs, turns, models, tools, suspensions/approvals, compactions,
 * context usage, draft resets, budget cost attribution, loop guard interventions, unknown tool
 * outcomes, structured output corrections, sub-runs) and the atomic active/waiting run gauges.
 *
 * <p>Every registry interaction is guarded so a broken exporter or meter registry can never throw
 * into the agent runtime. Metric tags are always restricted to {@link LowCardinalityTags}; raw
 * identities ({@code sessionId}, {@code runId}, {@code toolCallId}, {@code contractId}), payloads,
 * exception messages, and arbitrary tool names never reach the registry.
 *
 * @author kongweiguang
 */
public final class MicrometerAgentMetrics implements OperationalMetrics {
    private static final Logger LOGGER = LoggerFactory.getLogger(MicrometerAgentMetrics.class);
    /** Hard cap on cached meter handles to bound memory even under broad tag allowlists. */
    private static final int MAX_CACHED_METERS = 2048;

    public static final String RUN = "ja.agent.run";
    public static final String RUN_DURATION = "ja.agent.run.duration";
    public static final String RUN_ACTIVE = "ja.agent.run.active";
    public static final String RUN_WAITING = "ja.agent.run.waiting";
    public static final String TURN = "ja.agent.turn";
    public static final String TURN_DURATION = "ja.agent.turn.duration";
    public static final String MODEL_CALL = "ja.agent.model.call";
    public static final String MODEL_DURATION = "ja.agent.model.duration";
    public static final String MODEL_TOKENS = "ja.agent.model.tokens";
    public static final String DRAFT_RESET = "ja.agent.draft.reset";
    public static final String TOOL_CALL = "ja.agent.tool.call";
    public static final String TOOL_DURATION = "ja.agent.tool.duration";
    public static final String TOOL_OUTCOME_UNKNOWN = "ja.agent.tool.outcome.unknown";
    public static final String TOOL_OUTCOME_RESOLVED = "ja.agent.tool.outcome.resolved";
    public static final String APPROVAL_REQUESTED = "ja.agent.approval.requested";
    public static final String APPROVAL_RESOLVED = "ja.agent.approval.resolved";
    public static final String APPROVAL_WAIT_DURATION = "ja.agent.approval.wait.duration";
    public static final String SUSPENSION_OPENED = "ja.agent.suspension.opened";
    public static final String SUSPENSION_RESOLVED = "ja.agent.suspension.resolved";
    public static final String SUSPENSION_WAIT_DURATION = "ja.agent.suspension.wait.duration";
    public static final String BUDGET_UPDATED = "ja.agent.budget.updated";
    public static final String BUDGET_COST = "ja.agent.budget.cost";
    public static final String LOOP_GUARD_TRIGGERED = "ja.agent.loop_guard.triggered";
    public static final String OUTPUT_CORRECTION = "ja.agent.output.correction";
    public static final String SUBRUN = "ja.agent.subrun";
    public static final String COMPACTIONS_TOTAL = "ja.agent.compactions.total";
    public static final String COMPACTIONS_TOKENS_SAVED = "ja.agent.compactions.tokens.saved";
    public static final String COMPACTIONS_DURATION = "ja.agent.compactions.duration";
    public static final String COMPACTIONS_SUMMARY_TOKENS = "ja.agent.compactions.summary.tokens";
    public static final String CONTEXT_UTILIZATION = "ja.agent.context.utilization";
    public static final String LEASE_RENEW_FAILURES = "ja.agent.lease.renew.failures";
    public static final String RECOVERY_SCAN_DURATION = "ja.agent.recovery.scan.duration";
    public static final String RECOVERY_BACKLOG = "ja.agent.recovery.backlog";
    public static final String ADMISSION_WAIT = "ja.agent.admission.wait";
    public static final String SSE_SUBSCRIPTIONS_ACTIVE = "ja.agent.sse.subscriptions.active";
    public static final String MCP_SESSIONS_ACTIVE = "ja.agent.mcp.sessions.active";
    public static final String SANDBOX_CONTAINERS_ACTIVE = "ja.agent.sandbox.containers.active";

    private final MeterRegistry registry;
    private final LowCardinalityTags tags;
    private final boolean metricsEnabled;
    private final boolean histogramEnabled;
    private final AtomicLong activeRuns = new AtomicLong();
    private final AtomicLong waitingRuns = new AtomicLong();
    private final GaugeState recoveryBacklog = new GaugeState();
    private final GaugeState activeSseSubscriptions = new GaugeState();
    private final GaugeState activeMcpSessions = new GaugeState();
    private final GaugeState activeSandboxContainers = new GaugeState();
    private final ConcurrentHashMap<MeterKey, Counter> counterCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<MeterKey, Timer> timerCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<MeterKey, DistributionSummary> summaryCache = new ConcurrentHashMap<>();

    /** Creates the metric facade using the secure default options. */
    public MicrometerAgentMetrics(MeterRegistry registry) {
        this(registry, JaObservabilityOptions.defaults());
    }

    /**
     * Creates the metric facade and eagerly registers untagged runtime and operational gauges when
     * metrics are enabled. Registration failures are isolated per gauge.
     */
    public MicrometerAgentMetrics(MeterRegistry registry, JaObservabilityOptions options) {
        JaObservabilityOptions effective =
                options == null ? JaObservabilityOptions.defaults() : options;
        this.registry = registry;
        this.tags = new LowCardinalityTags(effective);
        this.metricsEnabled = effective.metricsEnabled() && registry != null;
        this.histogramEnabled = effective.histogramEnabled();
        if (metricsEnabled) {
            registerGauge(RUN_ACTIVE, activeRuns, AtomicLong::doubleValue, RUN_ACTIVE);
            registerGauge(RUN_WAITING, waitingRuns, AtomicLong::doubleValue, RUN_WAITING);
            registerGauge(
                    RECOVERY_BACKLOG,
                    recoveryBacklog,
                    GaugeState::doubleValue,
                    "Recovery candidates skipped during the most recent scan");
            registerGauge(SSE_SUBSCRIPTIONS_ACTIVE, activeSseSubscriptions, GaugeState::doubleValue, SSE_SUBSCRIPTIONS_ACTIVE);
            registerGauge(MCP_SESSIONS_ACTIVE, activeMcpSessions, GaugeState::doubleValue, MCP_SESSIONS_ACTIVE);
            registerGauge(SANDBOX_CONTAINERS_ACTIVE, activeSandboxContainers, GaugeState::doubleValue, SANDBOX_CONTAINERS_ACTIVE);
        }
    }

    /** Registers one untagged strong-reference gauge with fault isolation. */
    private <T> void registerGauge(String name, T state, ToDoubleFunction<T> fn, String description) {
        try {
            Gauge.builder(name, state, fn).strongReference(true).description(description).register(registry);
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to register Ja observability gauge {}", name, failure);
        }
    }

    /** Runs a metric recording action only when enabled, isolating runtime registry failures. */
    private void safely(String label, Runnable action) {
        if (!metricsEnabled) {
            return;
        }
        try {
            action.run();
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to record Ja {} metrics", label, failure);
        }
    }

    /** Increments the active run gauge after an INIT -> ACTIVE transition. */
    public void activateRun() {
        increment(activeRuns);
    }

    /** Decrements the active run gauge after an ACTIVE -> WAITING transition. */
    public void suspendRun() {
        decrement(activeRuns);
        increment(waitingRuns);
    }

    /** Moves a run from waiting back to active after WAITING -> ACTIVE. */
    public void resumeRun() {
        decrement(waitingRuns);
        increment(activeRuns);
    }

    /** Releases an active run slot exactly once at terminal state. */
    public void completeActiveRun() {
        decrement(activeRuns);
    }

    /** Releases a waiting run slot exactly once at terminal state. */
    public void completeWaitingRun() {
        decrement(waitingRuns);
    }

    /** Returns the current non-negative active run count. */
    public long activeRuns() {
        return activeRuns.get();
    }

    /** Returns the current non-negative waiting run count. */
    public long waitingRuns() {
        return waitingRuns.get();
    }

    /** Seeds the waiting gauge from a durable restart snapshot; negative counts clamp to zero. */
    public void initializeWaitingRuns(long count) {
        waitingRuns.set(Math.max(0L, count));
    }

    /** Records a terminal run outcome and its active execution duration. */
    public void recordRun(String outcome, Duration duration) {
        safely("run", () -> {
            String normalized = tags.outcome(outcome);
            incrementCounter(MeterKey.of(RUN, "outcome", normalized), "Terminal agent runs by outcome");
            recordTimer(
                    MeterKey.of(RUN_DURATION, "outcome", normalized),
                    "Active agent run execution time excluding suspension waits",
                    duration);
        });
    }

    /** Records one completed turn, its outcome, and active execution duration. */
    public void recordTurn(String outcome, Duration duration) {
        safely("turn", () -> {
            String normalized = tags.outcome(outcome);
            incrementCounter(MeterKey.of(TURN, "outcome", normalized), "Completed agent turns by outcome");
            recordTimer(MeterKey.of(TURN_DURATION, "outcome", normalized), "Agent turn execution time", duration);
        });
    }

    /**
     * Records one logical model request with its duration and six independent token dimensions.
     * Subset tokens (reasoning/cache) are never added into total; zero fields are skipped.
     */
    public void recordModelCall(String provider, String api, String outcome, Duration duration, Usage usage) {
        safely("model", () -> {
            String p = tags.provider(provider);
            String a = tags.api(api);
            String o = tags.outcome(outcome);
            incrementCounter(
                    MeterKey.of(MODEL_CALL, "provider", p, "api", a, "outcome", o),
                    "Logical model calls by provider, api, and outcome");
            recordTimer(
                    MeterKey.of(MODEL_DURATION, "provider", p, "api", a, "outcome", o),
                    "Logical model call duration",
                    duration);
            emitUsage(usage, (kind, amount) -> recordToken(p, kind, amount));
        });
    }

    /** Records one draft reset event bucketed by a bounded reset reason. */
    public void recordDraftReset(String reason) {
        safely("draft reset", () -> incrementCounter(
                MeterKey.of(DRAFT_RESET, "reason", tags.draftResetReason(reason)),
                "Model draft resets before retry attempts by reason bucket"));
    }

    /** Records one non-zero token dimension for a normalized provider. */
    private void recordToken(String provider, String kind, long amount) {
        try {
            incrementCounter(
                    MeterKey.of(MODEL_TOKENS, "provider", provider, "kind", kind),
                    "Model tokens by provider and usage kind",
                    (double) amount);
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to record Ja token metric", failure);
        }
    }

    /** Records one completed tool call with normalized tool name, outcome, and duration. */
    public void recordToolCall(String toolName, String outcome, Duration duration) {
        safely("tool", () -> {
            String t = tags.tool(toolName);
            String o = tags.outcome(outcome);
            incrementCounter(MeterKey.of(TOOL_CALL, "tool", t, "outcome", o), "Tool calls by allowlisted tool and outcome");
            recordTimer(MeterKey.of(TOOL_DURATION, "tool", t, "outcome", o), "Tool call duration", duration);
        });
    }

    /** Records one tool call transitioning to {@code OUTCOME_UNKNOWN}. */
    public void recordToolOutcomeUnknown(String toolName) {
        safely("unknown tool outcome", () -> incrementCounter(
                MeterKey.of(TOOL_OUTCOME_UNKNOWN, "tool", tags.tool(toolName)),
                "Tool calls entering OUTCOME_UNKNOWN by allowlisted tool"));
    }

    /** Records one operator resolution of an unknown tool outcome. */
    public void recordToolOutcomeResolved(OutcomeDisposition disposition) {
        safely("resolved tool outcome", () -> incrementCounter(
                MeterKey.of(TOOL_OUTCOME_RESOLVED, "disposition", tags.disposition(disposition)),
                "Resolved unknown tool outcomes by disposition"));
    }

    /** Records one opened suspension item, also incrementing approval metrics for approval items. */
    public void recordSuspensionOpened(SuspensionKind kind, String approvalToolName) {
        safely("suspension opened", () -> {
            incrementCounter(
                    MeterKey.of(SUSPENSION_OPENED, "kind", tags.suspensionKind(kind)),
                    "Opened suspension items by kind");
            if (kind == SuspensionKind.APPROVAL) {
                recordApprovalRequested(approvalToolName);
            }
        });
    }

    /** Records one resolved suspension item, also incrementing approval metrics for approval items. */
    public void recordSuspensionItemResolved(SuspensionItem item, Duration waitDuration) {
        if (item != null) {
            recordSuspensionItemResolved(item.kind(), item.state(), waitDuration);
        }
    }

    /** Records one resolved suspension item by kind, item state, and wait duration. */
    public void recordSuspensionItemResolved(SuspensionKind kind, ItemState state, Duration waitDuration) {
        safely("suspension resolution", () -> {
            String normalizedKind = tags.suspensionKind(kind);
            String normalizedDecision = tags.decision(kind, state);
            Duration boundedWait = nonNegative(waitDuration);
            incrementCounter(
                    MeterKey.of(SUSPENSION_RESOLVED, "kind", normalizedKind, "decision", normalizedDecision),
                    "Resolved suspension items by kind and decision");
            recordTimer(
                    MeterKey.of(SUSPENSION_WAIT_DURATION, "kind", normalizedKind, "decision", normalizedDecision),
                    "Suspension item wait duration by kind and decision",
                    boundedWait);
            if (kind == SuspensionKind.APPROVAL) {
                recordApprovalResolved(normalizedDecision, boundedWait);
            }
        });
    }

    /** Records one approval request against its allowlisted tool tag. */
    public void recordApprovalRequested(String toolName) {
        safely("approval request", () -> incrementCounter(
                MeterKey.of(APPROVAL_REQUESTED, "tool", tags.tool(toolName)),
                "Approval requests by allowlisted tool"));
    }

    /** Records one resolved approval with its normalized decision and waiting duration. */
    public void recordApprovalResolved(String decision, Duration waitDuration) {
        safely("approval resolution", () -> {
            String normalized = tags.decision(decision);
            incrementCounter(MeterKey.of(APPROVAL_RESOLVED, "decision", normalized), "Resolved approvals by decision");
            recordTimer(
                    MeterKey.of(APPROVAL_WAIT_DURATION, "decision", normalized),
                    "Approval wait duration by decision",
                    waitDuration);
        });
    }

    /**
     * Records a budget update and optional positive incremental cost in major currency units.
     * Absent pricing never fabricates a synthetic USD series.
     */
    public void recordBudgetUpdated(boolean unknownUsagePresent, String currency, BigDecimal costDelta) {
        safely("budget", () -> {
            incrementCounter(
                    MeterKey.of(BUDGET_UPDATED, "unknown_usage", Boolean.toString(unknownUsagePresent)),
                    "Run budget accounting updates by unknown usage presence");
            if (currency != null && costDelta != null && costDelta.signum() > 0) {
                incrementCounter(
                        MeterKey.of(BUDGET_COST, "currency", tags.currency(currency)),
                        "Estimated run cost in major currency units",
                        "major",
                        costDelta.doubleValue());
            }
        });
    }

    /** Records one {@code LoopGuard} intervention tagged by its bounded action vocabulary. */
    public void recordLoopGuardTriggered(String action) {
        safely("loop guard", () -> incrementCounter(
                MeterKey.of(LOOP_GUARD_TRIGGERED, "action", tags.loopGuardAction(action)),
                "LoopGuard interventions by action"));
    }

    /** Records one structured-output correction request by normalized strategy and reason bucket. */
    public void recordOutputCorrection(String strategy, String reason) {
        safely("output correction", () -> incrementCounter(
                MeterKey.of(OUTPUT_CORRECTION, "strategy", tags.strategy(strategy), "reason", tags.reason(reason)),
                "Structured output corrections by strategy and reason bucket"));
    }

    /** Records one delegated child-run terminal outcome. */
    public void recordSubRun(String outcome) {
        safely("subrun", () -> incrementCounter(
                MeterKey.of(SUBRUN, "outcome", tags.outcome(outcome)),
                "Delegated child runs by outcome"));
    }

    /**
     * Records a compaction outcome across all four terminal statuses ({@code APPLIED},
     * {@code SKIPPED}, {@code FAILED}, {@code CANCELLED}), preserving duration and summary tokens.
     */
    public void recordCompactionEnded(
            String trigger,
            String strategy,
            CompactionStatus status,
            long tokensBefore,
            long tokensAfter,
            Duration duration,
            Usage summaryUsage) {
        recordCompactionOutcome(
                trigger,
                strategy,
                status == CompactionStatus.APPLIED,
                tags.compactionStatus(status),
                Math.max(0L, tokensBefore - tokensAfter),
                duration,
                summaryUsage);
    }

    /**
     * Records a completed manual compaction attempt through {@link OperationalMetrics}. The
     * {@code provider} argument is intentionally excluded to keep existing compaction cardinality.
     */
    @Override
    public void recordCompactionEnded(
            String provider,
            String trigger,
            String status,
            String summarySource,
            long tokensSaved,
            long durationMs,
            long summaryInputTokens,
            long summaryOutputTokens) {
        CompactionStatus parsedStatus = parseCompactionStatus(status);
        String normalizedOutcome = parsedStatus != null
                ? tags.compactionStatus(parsedStatus)
                : (status == null || status.isBlank() ? LowCardinalityTags.UNKNOWN : LowCardinalityTags.OTHER);
        long input = Math.max(0L, summaryInputTokens);
        long output = Math.max(0L, summaryOutputTokens);
        long total = Long.MAX_VALUE - input < output ? Long.MAX_VALUE : input + output;
        Usage summaryUsage = (input > 0L || output > 0L)
                ? new Usage(input, output, 0L, 0L, 0L, total)
                : null;
        recordCompactionOutcome(
                trigger,
                summarySource,
                parsedStatus == CompactionStatus.APPLIED,
                normalizedOutcome,
                Math.max(0L, tokensSaved),
                durationMs < 0L ? Duration.ZERO : Duration.ofMillis(durationMs),
                summaryUsage);
    }

    /** Shared guarded emitter for compaction counters, token savings, duration, and summary tokens. */
    private void recordCompactionOutcome(
            String trigger,
            String strategy,
            boolean applied,
            String normalizedOutcome,
            long tokensSaved,
            Duration duration,
            Usage summaryUsage) {
        safely("compaction outcome", () -> {
            String t = tags.compactionTrigger(trigger);
            String s = tags.compactionStrategy(strategy);
            incrementCounter(
                    MeterKey.of(COMPACTIONS_TOTAL, "trigger", t, "strategy", s, "outcome", normalizedOutcome),
                    "Context compaction attempts by trigger, strategy, and outcome");
            if (applied) {
                incrementCounter(
                        MeterKey.of(COMPACTIONS_TOKENS_SAVED, "trigger", t, "strategy", s),
                        "Estimated tokens saved by applied context compactions",
                        (double) Math.max(0L, tokensSaved));
            }
            if (duration != null) {
                recordTimer(
                        MeterKey.of(COMPACTIONS_DURATION, "trigger", t, "strategy", s),
                        "Context compaction duration",
                        duration);
            }
            emitUsage(summaryUsage, (kind, amount) -> recordCompactionSummaryToken(t, s, kind, amount));
        });
    }

    /** Parses a compaction status label without throwing on unrecognized or blank inputs. */
    private static CompactionStatus parseCompactionStatus(String status) {
        if (status == null || status.isBlank()) {
            return null;
        }
        return switch (status.trim().toUpperCase(Locale.ROOT)) {
            case "APPLIED" -> CompactionStatus.APPLIED;
            case "SKIPPED" -> CompactionStatus.SKIPPED;
            case "FAILED" -> CompactionStatus.FAILED;
            case "CANCELLED", "CANCELED" -> CompactionStatus.CANCELLED;
            default -> null;
        };
    }

    /** Records one committed compaction boundary without mixing summary tokens into turn billing. */
    public void recordCompactionApplied(
            String trigger,
            String strategy,
            long tokensBefore,
            long tokensAfter,
            Duration duration,
            Usage summaryUsage) {
        recordCompactionEnded(trigger, strategy, CompactionStatus.APPLIED, tokensBefore, tokensAfter, duration, summaryUsage);
    }

    /** Records one failed compaction attempt under the bounded compaction counter. */
    public void recordCompactionFailed(String trigger, String strategy) {
        recordCompactionEnded(trigger, strategy, CompactionStatus.FAILED, 0L, 0L, null, null);
    }

    /** Records one context utilization ratio sample grouped by estimate provenance. */
    public void recordContextUsage(String source, double utilizationRatio) {
        if (!Double.isFinite(utilizationRatio) || utilizationRatio < 0.0) {
            return;
        }
        safely("context usage", () -> {
            MeterKey key = MeterKey.of(CONTEXT_UTILIZATION, "source", tags.estimateSource(source));
            DistributionSummary summary = summaryCache.get(key);
            if (summary == null) {
                DistributionSummary.Builder builder = DistributionSummary.builder(key.name())
                        .description("Context input token utilization ratio by estimate source");
                key.applyTo(builder::tag);
                DistributionSummary registered = builder.register(registry);
                if (summaryCache.size() < MAX_CACHED_METERS) {
                    DistributionSummary existing = summaryCache.putIfAbsent(key, registered);
                    summary = existing != null ? existing : registered;
                } else {
                    summary = registered;
                }
            }
            summary.record(utilizationRatio);
        });
    }

    /** Emits each positive token dimension of {@code usage} to the supplied consumer. */
    private static void emitUsage(Usage usage, BiConsumer<String, Long> emitter) {
        if (usage == null) {
            return;
        }
        emitPositive(emitter, "input", usage.inputTokens());
        emitPositive(emitter, "output", usage.outputTokens());
        emitPositive(emitter, "cache_read", usage.cacheReadTokens());
        emitPositive(emitter, "cache_write", usage.cacheWriteTokens());
        emitPositive(emitter, "reasoning", usage.reasoningTokens());
        emitPositive(emitter, "total", usage.totalTokens());
    }

    private static void emitPositive(BiConsumer<String, Long> emitter, String kind, long amount) {
        if (amount > 0L) {
            emitter.accept(kind, amount);
        }
    }

    /** Records one non-zero compaction summary token dimension separately from turn model usage. */
    private void recordCompactionSummaryToken(String trigger, String strategy, String kind, long amount) {
        try {
            incrementCounter(
                    MeterKey.of(COMPACTIONS_SUMMARY_TOKENS, "trigger", trigger, "strategy", strategy, "kind", kind),
                    "Tokens consumed by compaction summarization",
                    (double) amount);
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to record Ja compaction summary token metric", failure);
        }
    }

    /** Resolves a cached {@link Counter} or registers it outside any map lock to avoid poisoning. */
    private Counter counter(MeterKey key, String description, String baseUnit) {
        Counter cached = counterCache.get(key);
        if (cached != null) {
            return cached;
        }
        Counter.Builder builder = Counter.builder(key.name()).description(description);
        if (baseUnit != null) {
            builder.baseUnit(baseUnit);
        }
        key.applyTo(builder::tag);
        Counter registered = builder.register(registry);
        if (counterCache.size() < MAX_CACHED_METERS) {
            Counter existing = counterCache.putIfAbsent(key, registered);
            if (existing != null) {
                return existing;
            }
        }
        return registered;
    }

    private void incrementCounter(MeterKey key, String description) {
        incrementCounter(key, description, null, 1.0);
    }

    private void incrementCounter(MeterKey key, String description, double amount) {
        incrementCounter(key, description, null, amount);
    }

    /** Increments a cached counter with optional base unit, evicting the handle on failure. */
    private void incrementCounter(MeterKey key, String description, String baseUnit, double amount) {
        Counter counter = counter(key, description, baseUnit);
        try {
            counter.increment(amount);
        } catch (RuntimeException failure) {
            counterCache.remove(key, counter);
            throw failure;
        }
    }

    /** Resolves a cached {@link Timer} or registers it outside any map lock to avoid poisoning. */
    private Timer timer(MeterKey key, String description) {
        Timer cached = timerCache.get(key);
        if (cached != null) {
            return cached;
        }
        Timer.Builder builder = Timer.builder(key.name()).description(description);
        if (histogramEnabled) {
            builder.publishPercentileHistogram();
        }
        key.applyTo(builder::tag);
        Timer registered = builder.register(registry);
        if (timerCache.size() < MAX_CACHED_METERS) {
            Timer existing = timerCache.putIfAbsent(key, registered);
            if (existing != null) {
                return existing;
            }
        }
        return registered;
    }

    /** Records a non-negative duration on a cached timer and evicts the handle on failure. */
    private void recordTimer(MeterKey key, String description, Duration duration) {
        Timer timer = timer(key, description);
        try {
            timer.record(nonNegative(duration));
        } catch (RuntimeException failure) {
            timerCache.remove(key, timer);
            throw failure;
        }
    }

    /** Clamps null or negative durations to zero so Micrometer never rejects a sample. */
    private static Duration nonNegative(Duration duration) {
        return duration == null || duration.isNegative() ? Duration.ZERO : duration;
    }

    /** Saturating increment preventing overflow from corrupting gauge display. */
    private static void increment(AtomicLong value) {
        value.updateAndGet(current -> current == Long.MAX_VALUE ? current : current + 1L);
    }

    /** Saturating decrement preventing late or duplicate callbacks from driving gauges negative. */
    private static void decrement(AtomicLong value) {
        value.updateAndGet(current -> current > 0L ? current - 1L : 0L);
    }

    private static void bindInt(GaugeState state, IntSupplier countSupplier) {
        state.bind(countSupplier == null ? null : countSupplier::getAsInt);
    }

    /** Records one failed execution lease renewal attempt without high-cardinality tags. */
    @Override
    public void recordLeaseRenewFailure() {
        safely("lease renewal failure", () -> incrementCounter(
                MeterKey.of(LEASE_RENEW_FAILURES),
                "Failed execution lease renewal attempts"));
    }

    @Override
    public void recordRecoveryScan(int scanned, int recovered) {
        recordRecoveryScan(scanned, recovered, Duration.ZERO);
    }

    @Override
    public void recordRecoveryScan(int scanned, int recovered, Duration duration) {
        recoveryBacklog.setIfUnbound(Math.max(0L, (long) Math.max(0, scanned) - (long) Math.max(0, recovered)));
        recordRecoveryScan(duration);
    }

    /** Aligns the unbound backlog gauge with {@code RunRecoveryScanner.lastBacklogCount()}. */
    @Override
    public void recordRecoveryScan(int scanned, int recovered, int skipped, Duration duration) {
        recoveryBacklog.setIfUnbound(Math.max(0L, skipped));
        recordRecoveryScan(duration);
    }

    /** Records the wall-clock duration of one run recovery scan pass. */
    public void recordRecoveryScan(Duration duration) {
        safely("recovery scan", () -> recordTimer(
                MeterKey.of(RECOVERY_SCAN_DURATION),
                "Run recovery scan pass duration",
                duration));
    }

    /** Records one run recovery scan pass duration and updates the recovery backlog gauge. */
    public void recordRecoveryScan(Duration duration, long backlog) {
        setRecoveryBacklog(backlog);
        recordRecoveryScan(duration);
    }

    public void setRecoveryBacklog(long backlog) {
        recoveryBacklog.set(backlog);
    }

    @Override
    public void bindRecoveryBacklog(IntSupplier countSupplier) {
        bindInt(recoveryBacklog, countSupplier);
    }

    public void bindRecoveryBacklog(LongSupplier backlogSupplier) {
        recoveryBacklog.bind(backlogSupplier);
    }

    public long recoveryBacklog() {
        return recoveryBacklog.get();
    }

    @Override
    public void recordAdmissionWait(Duration duration) {
        recordAdmissionWait(duration, true);
    }

    /**
     * Records admission wait using the fixed binary vocabulary ({@code success}/{@code rejected}),
     * intentionally bypassing {@link LowCardinalityTags#outcome(String)} which maps rejected to denied.
     */
    @Override
    public void recordAdmissionWait(Duration waitDuration, boolean admitted) {
        recordAdmissionWaitTag(admitted ? LowCardinalityTags.SUCCESS : "rejected", waitDuration);
    }

    /** Records run admission wait time tagged only by the bounded {@code outcome} vocabulary. */
    public void recordAdmissionWait(String outcome, Duration duration) {
        recordAdmissionWaitTag(tags.outcome(outcome), duration);
    }

    private void recordAdmissionWaitTag(String boundedOutcome, Duration duration) {
        safely("admission wait", () -> recordTimer(
                MeterKey.of(ADMISSION_WAIT, "outcome", boundedOutcome),
                "Time spent waiting for execution admission by outcome",
                duration));
    }

    public void setActiveSseSubscriptions(long count) {
        activeSseSubscriptions.set(count);
    }

    @Override
    public void bindActiveSseSubscriptions(IntSupplier countSupplier) {
        bindInt(activeSseSubscriptions, countSupplier);
    }

    public void bindActiveSseSubscriptions(LongSupplier activeSupplier) {
        activeSseSubscriptions.bind(activeSupplier);
    }

    public long activeSseSubscriptions() {
        return activeSseSubscriptions.get();
    }

    public void setActiveMcpSessions(long count) {
        activeMcpSessions.set(count);
    }

    @Override
    public void bindActiveMcpSessions(IntSupplier countSupplier) {
        bindInt(activeMcpSessions, countSupplier);
    }

    public void bindActiveMcpSessions(LongSupplier activeSupplier) {
        activeMcpSessions.bind(activeSupplier);
    }

    public long activeMcpSessions() {
        return activeMcpSessions.get();
    }

    public void setActiveSandboxContainers(long count) {
        activeSandboxContainers.set(count);
    }

    @Override
    public void bindActiveSandboxContainers(IntSupplier countSupplier) {
        bindInt(activeSandboxContainers, countSupplier);
    }

    public void bindActiveSandboxContainers(LongSupplier activeSupplier) {
        activeSandboxContainers.bind(activeSupplier);
    }

    public long activeSandboxContainers() {
        return activeSandboxContainers.get();
    }

    /** Returns a lowercase snapshot useful for assertions and diagnostics. */
    public String normalizedProvider(String provider) {
        return tags.provider(provider).toLowerCase(Locale.ROOT);
    }

    /**
     * Fixed-arity meter cache key holding the metric name and up to three normalized tag pairs so
     * hot-path lookups avoid allocating {@link Counter.Builder}/{@link Timer.Builder} instances.
     */
    private record MeterKey(String name, String k1, String v1, String k2, String v2, String k3, String v3) {
        static MeterKey of(String name) {
            return new MeterKey(name, null, null, null, null, null, null);
        }

        static MeterKey of(String name, String k1, String v1) {
            return new MeterKey(name, k1, v1, null, null, null, null);
        }

        static MeterKey of(String name, String k1, String v1, String k2, String v2) {
            return new MeterKey(name, k1, v1, k2, v2, null, null);
        }

        static MeterKey of(String name, String k1, String v1, String k2, String v2, String k3, String v3) {
            return new MeterKey(name, k1, v1, k2, v2, k3, v3);
        }

        void applyTo(BiConsumer<String, String> tagger) {
            if (k1 != null) {
                tagger.accept(k1, v1);
            }
            if (k2 != null) {
                tagger.accept(k2, v2);
            }
            if (k3 != null) {
                tagger.accept(k3, v3);
            }
        }
    }

    /** Thread-safe gauge backing value supporting direct updates and optional live suppliers. */
    private static final class GaugeState {
        private final AtomicLong value = new AtomicLong();
        private final AtomicReference<LongSupplier> supplier = new AtomicReference<>();

        private void set(long count) {
            supplier.set(null);
            value.set(Math.max(0L, count));
        }

        /** Updates push-mode value without clearing an explicitly bound live supplier. */
        private void setIfUnbound(long count) {
            if (supplier.get() == null) {
                value.set(Math.max(0L, count));
            }
        }

        private void bind(LongSupplier source) {
            supplier.set(source);
        }

        private long get() {
            LongSupplier source = supplier.get();
            if (source == null) {
                return value.get();
            }
            try {
                return Math.max(0L, source.getAsLong());
            } catch (RuntimeException failure) {
                LOGGER.debug("Failed to read Ja observability gauge supplier", failure);
                return 0L;
            }
        }

        private double doubleValue() {
            return (double) get();
        }
    }
}
