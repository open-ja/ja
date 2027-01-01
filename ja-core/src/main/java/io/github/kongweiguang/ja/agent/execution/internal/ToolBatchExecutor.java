/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.internal.NamedVirtualThreadFactory;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.DefaultToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolOutcomeUnknownException;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolResultProjections;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.TraceContext;
import io.github.kongweiguang.ja.agent.trace.TraceScope;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Unified tool-batch executor operating directly on frozen {@link ToolIntent} records under
 * {@link ToolExecutionPolicy}, optional admission permits, and {@link ExecutionTraceBridge}.
 *
 * <p>Each invocation runs with an independent linked {@link CancellationTokenSource} and a single
 * {@link AtomicInteger} execution gate so invocation admission is mutually exclusive with timeout
 * closure. On timeout or mid-flight cancellation, read-only or {@code SAFE} tools settle as
 * {@code FAILED}, while side-effecting tools transition to {@code OUTCOME_UNKNOWN} for human
 * reconciliation.
 *
 * @author kongweiguang
 */
public final class ToolBatchExecutor {
    private static final Logger LOGGER = LoggerFactory.getLogger(ToolBatchExecutor.class);
    private static final String ABORTED_MESSAGE = "Operation aborted";
    private static final int MAX_ERROR_CHARS = 4_096;
    private static final int GATE_PENDING = 0;
    private static final int GATE_INVOKING = 1;
    private static final int GATE_CLOSED_BEFORE_INVOKE = 2;
    private static final int GATE_COMPLETED_AFTER_INVOKE = 3;

    private final ToolOutputProjector outputProjector;
    private final ApprovalPolicy approvalPolicy;
    private final List<AgentMiddleware> middlewares;
    private final ExecutionTraceBridge traceBridge;
    private final BiFunction<RunKey, CancellationToken, AutoCloseable> permitSupplier;
    private final DeadlineAwarePermitSupplier deadlineAwarePermitSupplier;
    private final Clock clock;

    /** Creates an executor with default output projection, approval policy, no-op trace, and UTC clock. */
    public ToolBatchExecutor() {
        this(new DefaultToolOutputProjector(), ApprovalPolicy.defaults(), List.of(),
                ExecutionTraceBridge.noop(), null, Clock.systemUTC());
    }

    /** Creates an executor with explicit projection, middleware, tracing, permits, and clock. */
    public ToolBatchExecutor(
            ToolOutputProjector outputProjector,
            ApprovalPolicy approvalPolicy,
            List<AgentMiddleware> middlewares,
            ExecutionTraceBridge traceBridge,
            BiFunction<RunKey, CancellationToken, AutoCloseable> permitSupplier,
            Clock clock) {
        this(outputProjector, approvalPolicy, middlewares, traceBridge, permitSupplier, clock, null);
    }

    /** Creates an executor with an optional deadline-aware admission path. */
    public ToolBatchExecutor(
            ToolOutputProjector outputProjector,
            ApprovalPolicy approvalPolicy,
            List<AgentMiddleware> middlewares,
            ExecutionTraceBridge traceBridge,
            BiFunction<RunKey, CancellationToken, AutoCloseable> permitSupplier,
            Clock clock,
            DeadlineAwarePermitSupplier deadlineAwarePermitSupplier) {
        this.outputProjector = Objects.requireNonNull(outputProjector, "outputProjector");
        this.approvalPolicy = Objects.requireNonNull(approvalPolicy, "approvalPolicy");
        this.middlewares = List.copyOf(Objects.requireNonNull(middlewares, "middlewares"));
        this.traceBridge = traceBridge == null ? ExecutionTraceBridge.noop() : traceBridge;
        this.permitSupplier = permitSupplier == null ? (runKey, token) -> () -> {
            // Optional admission permit omitted.
        } : permitSupplier;
        this.deadlineAwarePermitSupplier = deadlineAwarePermitSupplier;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Executes eligible frozen intents with a simple event consumer. */
    public BatchOutcome execute(
            RunKey runKey, List<ToolIntent> intents, ToolCatalog tools, ToolExecutionPolicy policy,
            CancellationToken cancellation, boolean authorized, Consumer<AgentEvent> eventConsumer,
            IntentLifecycleListener lifecycle) {
        return execute(runKey, intents, tools, policy, cancellation, authorized,
                eventConsumer, lifecycle, approvalPolicy);
    }

    /** Executes eligible frozen intents with a per-run approval policy and simple event consumer. */
    public BatchOutcome execute(
            RunKey runKey, List<ToolIntent> intents, ToolCatalog tools, ToolExecutionPolicy policy,
            CancellationToken cancellation, boolean authorized, Consumer<AgentEvent> eventConsumer,
            IntentLifecycleListener lifecycle, ApprovalPolicy effectiveApprovalPolicy) {
        Consumer<AgentEvent> events = eventConsumer == null ? event -> {
            // Event observer omitted.
        } : eventConsumer;
        return execute(runKey, intents, tools, policy, cancellation, authorized,
                (event, ignoredCursor) -> events.accept(event), lifecycle, Optional::empty,
                effectiveApprovalPolicy);
    }

    /** Executes eligible frozen intents forwarding committed journal cursors. */
    public BatchOutcome execute(
            RunKey runKey, List<ToolIntent> intents, ToolCatalog tools, ToolExecutionPolicy policy,
            CancellationToken cancellation, boolean authorized,
            BiConsumer<AgentEvent, Long> eventConsumer, IntentLifecycleListener lifecycle) {
        return execute(runKey, intents, tools, policy, cancellation, authorized,
                eventConsumer, lifecycle, Optional::empty, approvalPolicy);
    }

    /** Executes with a per-run approval policy and journal-cursor-aware events. */
    public BatchOutcome execute(
            RunKey runKey, List<ToolIntent> intents, ToolCatalog tools, ToolExecutionPolicy policy,
            CancellationToken cancellation, boolean authorized,
            BiConsumer<AgentEvent, Long> eventConsumer, IntentLifecycleListener lifecycle,
            ApprovalPolicy effectiveApprovalPolicy) {
        return execute(runKey, intents, tools, policy, cancellation, authorized,
                eventConsumer, lifecycle, Optional::empty, effectiveApprovalPolicy);
    }

    /** Executes eligible intents using the remaining run deadline to bound admission and invocation waits. */
    public BatchOutcome execute(
            RunKey runKey, List<ToolIntent> intents, ToolCatalog tools, ToolExecutionPolicy policy,
            CancellationToken cancellation, boolean authorized,
            BiConsumer<AgentEvent, Long> eventConsumer, IntentLifecycleListener lifecycle,
            Supplier<Optional<Duration>> remainingDeadline) {
        return execute(runKey, intents, tools, policy, cancellation, authorized,
                eventConsumer, lifecycle, remainingDeadline, approvalPolicy);
    }

    /**
     * Executes a batch with the exact per-run approval policy used during preflight so concurrent
     * runs on the shared executor never leak approval revisions or timeouts into one another.
     */
    public BatchOutcome execute(
            RunKey runKey,
            List<ToolIntent> intents,
            ToolCatalog tools,
            ToolExecutionPolicy policy,
            CancellationToken cancellation,
            boolean authorized,
            BiConsumer<AgentEvent, Long> eventConsumer,
            IntentLifecycleListener lifecycle,
            Supplier<Optional<Duration>> remainingDeadline,
            ApprovalPolicy effectiveApprovalPolicy) {
        ApprovalPolicy activePolicy =
                effectiveApprovalPolicy == null ? this.approvalPolicy : effectiveApprovalPolicy;
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(intents, "intents");
        Objects.requireNonNull(tools, "tools");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(cancellation, "cancellation");
        BiConsumer<AgentEvent, Long> events = eventConsumer == null ? (event, cursor) -> {
            // Event observer omitted.
        } : eventConsumer;
        IntentLifecycleListener listener =
                lifecycle == null ? IntentLifecycleListener.noop() : lifecycle;
        Supplier<Optional<Duration>> deadlineSupplier =
                remainingDeadline == null ? Optional::empty : remainingDeadline;
        List<ToolIntent> ordered = new ArrayList<>(intents);
        ordered.sort(Comparator.comparingInt(ToolIntent::callIndex));
        List<Plan> plans = new ArrayList<>(ordered.size());
        for (ToolIntent intent : ordered) {
            plans.add(buildPlan(intent, tools, policy, authorized, activePolicy));
        }
        boolean parallel = policy.mode() == ToolExecutionMode.PARALLEL
                && plans.stream().filter(Plan::isExecutable)
                        .allMatch(plan -> plan.tool().executionMode() == ToolExecutionMode.PARALLEL);
        List<CompletedCall> completed = parallel
                ? executeParallel(runKey, plans, policy, cancellation, events, listener, deadlineSupplier)
                : executeSequential(runKey, plans, policy, cancellation, events, listener, deadlineSupplier);
        completed.sort(Comparator.comparingInt(call -> call.updatedIntent().callIndex()));
        return toBatchOutcome(completed);
    }

    /**
     * Closes every visible tool call from a truncated, aborted, or errored assistant message
     * without dispatching tool code or emitting live events; callers persist first and emit later.
     */
    public BatchOutcome failNotExecuted(
            RunKey runKey, AssistantMessage assistantMessage, String reason) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(assistantMessage, "assistantMessage");
        Objects.requireNonNull(reason, "reason");
        Instant now = clock.instant();
        List<ToolCall> calls = assistantMessage.toolCalls();
        List<CompletedCall> completed = new ArrayList<>(calls.size());
        for (int index = 0; index < calls.size(); index++) {
            ToolCall call = calls.get(index);
            String message = safeError("Tool call '" + call.name() + "': " + reason);
            ToolResult result = ToolResult.error(message);
            String executionKey =
                    ToolBatchPreflight.computeExecutionKey(runKey, "unexecuted", index, call.id());
            ToolIntent intent = RunCommitSupport.newIntent(
                    runKey, "unexecuted", index, call.id(), call.name(), call.arguments(),
                    "unexecuted", ReplayPolicy.NEVER, executionKey, ToolIntentState.CANCELLED,
                    result, "runtime", message, now, ToolOrigin.local());
            completed.add(completedCall(intent, null, result, true, now, result.duration()));
        }
        return toBatchOutcome(completed);
    }

    /** Classifies each intent as reusable, rejected, unknown, or eligible for dispatch. */
    private Plan buildPlan(
            ToolIntent intent, ToolCatalog tools, ToolExecutionPolicy policy,
            boolean authorized, ApprovalPolicy approvalPolicy) {
        AgentTool tool = tools.find(intent.toolName()).orElse(null);
        ToolIntentState state = intent.state();
        if (state.isTerminal()) {
            ToolResult existing = intent.effectiveProjectedResult() != null
                    ? intent.effectiveProjectedResult()
                    : ToolResult.error("Tool intent closed without stored result");
            return Plan.alreadyResolved(intent, tool, existing);
        }
        if (state == ToolIntentState.OUTCOME_UNKNOWN) {
            return Plan.outcomeUnknown(
                    intent, tool, "Tool outcome is unknown; automatic replay is blocked");
        }
        // Check RUNNING before tool presence so an in-flight missing tool settles safely as
        // OUTCOME_UNKNOWN instead of triggering an illegal RUNNING -> REJECTED transition.
        if (state == ToolIntentState.RUNNING) {
            if (tool == null) {
                return Plan.outcomeUnknown(intent, null, "In-flight tool '" + intent.toolName()
                        + "' is no longer registered; manual reconciliation required");
            }
            String fingerprint = ToolBatchPreflight.computeToolFingerprint(tool, approvalPolicy);
            boolean originMatches = Objects.equals(intent.origin(), tool.origin());
            if (intent.attempt() <= policy.maxReplayAttempts()
                    && originMatches
                    && intent.canSafeReplay(tool.flags().replayPolicy(), fingerprint, authorized)) {
                return Plan.executable(intent, tool, intent.attempt() + 1);
            }
            return Plan.outcomeUnknown(intent, tool, originMatches
                    ? "In-flight tool cannot satisfy SAFE replay guards; manual reconciliation required"
                    : "In-flight tool origin changed since preflight; manual reconciliation required");
        }
        if (tool == null) {
            return Plan.preflightRejected(intent, null,
                    ToolResult.error(safeError("Tool '" + intent.toolName() + "' is no longer registered")),
                    ToolIntentState.REJECTED);
        }
        String fingerprint = ToolBatchPreflight.computeToolFingerprint(tool, approvalPolicy);
        if (!Objects.equals(intent.origin(), tool.origin())
                || !Objects.equals(intent.toolFingerprint(), fingerprint)) {
            return Plan.preflightRejected(intent, tool,
                    ToolResult.error(safeError("Tool definition or origin changed since preflight; tool not executed")),
                    ToolIntentState.REJECTED);
        }
        return Plan.executable(intent, tool, intent.attempt() + 1);
    }

    /** Executes parallel-safe calls bounded by {@link ToolExecutionPolicy#maxConcurrent()}. */
    private List<CompletedCall> executeParallel(
            RunKey runKey, List<Plan> plans, ToolExecutionPolicy policy,
            CancellationToken cancellation, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle, Supplier<Optional<Duration>> remainingDeadline) {
        Semaphore concurrencyGate = new Semaphore(Math.max(1, policy.maxConcurrent()));
        TraceContext callerTrace = traceBridge.capture();
        AtomicBoolean batchAbortedByFence = new AtomicBoolean();
        CancellationTokenSource batchCancellation = new CancellationTokenSource();
        AutoCloseable parentReg = cancellation.onCancel(
                () -> batchCancellation.cancel(cancellation.reason()));
        ExecutorService executor = new ThreadPoolExecutor(
                0, Math.max(1, plans.size()), 1L, TimeUnit.SECONDS, new SynchronousQueue<>(),
                new NamedVirtualThreadFactory("ja-tool-" + runKey.runId() + "-"));
        boolean failFastShutdown = false;
        try {
            ExecutorCompletionService<CompletedCall> completionService =
                    new ExecutorCompletionService<>(executor);
            List<Future<CompletedCall>> futures = new ArrayList<>(plans.size());
            Map<Future<CompletedCall>, Plan> futurePlans = new IdentityHashMap<>(plans.size());
            for (Plan plan : plans) {
                Future<CompletedCall> future = !plan.isExecutable()
                        ? completionService.submit(() -> finalizeNonExecuted(runKey, plan, events, lifecycle))
                        : completionService.submit(() -> executeWithGate(
                                runKey, plan, policy, batchCancellation, batchAbortedByFence,
                                callerTrace, concurrencyGate, events, lifecycle, remainingDeadline));
                futures.add(future);
                futurePlans.put(future, plan);
            }
            List<CompletedCall> completed = new ArrayList<>(plans.size());
            RuntimeException fatalAbort = null;
            List<JaException> budgetExceededErrors = new ArrayList<>(0);
            for (int index = 0; index < plans.size(); index++) {
                Future<CompletedCall> future;
                try {
                    future = completionService.take();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    failFastShutdown = true;
                    cancelPendingFutures(batchCancellation, futures,
                            "Interrupted while awaiting parallel tool batch");
                    throw JaException.cancelled("Interrupted while awaiting parallel tool batch", error);
                }
                Plan plan = futurePlans.get(future);
                try {
                    completed.add(awaitFuture(
                            runKey, plan, future, batchCancellation, batchAbortedByFence, events, lifecycle));
                } catch (IntentFenceLostException | IntentPersistenceException | SessionConflictException error) {
                    fatalAbort = error;
                    failFastShutdown = true;
                    batchAbortedByFence.set(true);
                    cancelPendingFutures(batchCancellation, futures, abortReason(error));
                    break;
                } catch (JaException error) {
                    if (error.errorCode() != JaErrorCode.BUDGET_EXCEEDED) {
                        failFastShutdown = true;
                        throw error;
                    }
                    if (budgetExceededErrors.isEmpty()) {
                        budgetExceededErrors.add(error);
                    }
                    completed.add(closeBeforeDispatch(runKey, plan, error.getMessage(), false, events, lifecycle));
                }
            }
            if (fatalAbort != null) {
                throw fatalAbort;
            }
            if (!budgetExceededErrors.isEmpty() && !hasUnknownOutcome(completed)) {
                throw budgetExceededErrors.getFirst();
            }
            return completed;
        } finally {
            shutdownExecutor(executor, failFastShutdown);
            RunSupport.closeQuietly(parentReg, "parent cancellation registration");
            batchCancellation.close();
        }
    }

    /** Executes eligible intents sequentially, checking the deadline before each dispatch. */
    private List<CompletedCall> executeSequential(
            RunKey runKey, List<Plan> plans, ToolExecutionPolicy policy,
            CancellationToken cancellation, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle, Supplier<Optional<Duration>> remainingDeadline) {
        TraceContext callerTrace = traceBridge.capture();
        AtomicBoolean batchAbortedByFence = new AtomicBoolean();
        List<CompletedCall> completed = new ArrayList<>(plans.size());
        for (int index = 0; index < plans.size(); index++) {
            Plan plan = plans.get(index);
            try {
                if (!plan.isExecutable()) {
                    completed.add(finalizeNonExecuted(runKey, plan, events, lifecycle));
                    continue;
                }
                requireRemainingDeadline(remainingDeadline);
                completed.add(executeExecutable(runKey, plan, policy, cancellation,
                        batchAbortedByFence, callerTrace, events, lifecycle, remainingDeadline));
            } catch (JaException error) {
                if (error.errorCode() != JaErrorCode.BUDGET_EXCEEDED) {
                    throw error;
                }
                for (int remainingIndex = index; remainingIndex < plans.size(); remainingIndex++) {
                    Plan remainingPlan = plans.get(remainingIndex);
                    completed.add(remainingPlan.isExecutable()
                            ? closeBeforeDispatch(runKey, remainingPlan, error.getMessage(), false, events, lifecycle)
                            : finalizeNonExecuted(runKey, remainingPlan, events, lifecycle));
                }
                if (!hasUnknownOutcome(completed)) {
                    throw error;
                }
                return completed;
            }
        }
        return completed;
    }

    /** Acquires the batch concurrency semaphore within the remaining run deadline. */
    private CompletedCall executeWithGate(
            RunKey runKey, Plan plan, ToolExecutionPolicy policy,
            CancellationTokenSource batchCancellation, AtomicBoolean batchAbortedByFence,
            TraceContext callerTrace, Semaphore concurrencyGate,
            BiConsumer<AgentEvent, Long> events, IntentLifecycleListener lifecycle,
            Supplier<Optional<Duration>> remainingDeadline) {
        try {
            Optional<Duration> remaining = requireRemainingDeadline(remainingDeadline);
            if (remaining.isEmpty()) {
                concurrencyGate.acquire();
            } else if (!concurrencyGate.tryAcquire(
                    RunSupport.timeoutNanos(remaining.get()), TimeUnit.NANOSECONDS)) {
                throw JaException.budgetExceeded("Run deadline exceeded waiting for tool batch admission");
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return abortedOrClosed(runKey, plan, batchAbortedByFence, ABORTED_MESSAGE, events, lifecycle);
        }
        try {
            if (batchAbortedByFence.get()) {
                return lateDroppedPlaceholder(plan.intent(), plan.tool(), clock.instant());
            }
            return executeExecutable(runKey, plan, policy, batchCancellation,
                    batchAbortedByFence, callerTrace, events, lifecycle, remainingDeadline);
        } catch (IntentFenceLostException | IntentPersistenceException | SessionConflictException abort) {
            // Set the abort flag and cancel the shared batch token BEFORE releasing the
            // semaphore so queued sibling tasks wake up observing aborted state and never dispatch.
            batchAbortedByFence.set(true);
            batchCancellation.cancel(abortReason(abort));
            throw abort;
        } finally {
            concurrencyGate.release();
        }
    }

    /** Finalizes reused, rejected, or already-unknown intents without running tool code. */
    private CompletedCall finalizeNonExecuted(
            RunKey runKey, Plan plan, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        ToolIntent intent = plan.intent();
        Instant now = clock.instant();
        if (plan.kind() == PlanKind.OUTCOME_UNKNOWN) {
            String reason = safeError(plan.unknownReason());
            ToolIntent updated = intent.state() == ToolIntentState.OUTCOME_UNKNOWN
                    ? intent
                    : RunCommitSupport.withValidatedState(
                            intent, ToolIntentState.OUTCOME_UNKNOWN, intent.attempt(), null, null, now);
            if (intent.state() != ToolIntentState.OUTCOME_UNKNOWN) {
                emitOutcomeUnknown(events, lifecycle, runKey, updated, reason);
            }
            ToolResult placeholder = ToolResult.error(JaErrorCode.RUN_OUTCOME_UNKNOWN.code() + ": " + reason);
            return completedCall(updated, plan.tool(), placeholder, true, now, Duration.ZERO);
        }
        if (plan.kind() == PlanKind.PREFLIGHT_REJECTED) {
            return finishWithOutcome(events, lifecycle, runKey, intent, plan.tool(),
                    plan.targetErrorState(), plan.immediateResult(), plan.immediateResult(), now);
        }
        ToolResult existing = plan.immediateResult();
        return completedCall(intent, plan.tool(), existing, existing.isError(), now, existing.duration());
    }

    /** Closes an executable intent that failed admission or was cancelled before dispatch. */
    private CompletedCall closeBeforeDispatch(
            RunKey runKey, Plan plan, String reason, boolean cancelled,
            BiConsumer<AgentEvent, Long> events, IntentLifecycleListener lifecycle) {
        ToolIntent intent = plan.intent();
        if (intent.state() == ToolIntentState.RUNNING) {
            return cancelled
                    ? handleCancellation(runKey, intent, plan.tool(), Duration.ZERO, false, events, lifecycle)
                    : markOutcomeUnknown(runKey, intent, plan.tool(), reason, Duration.ZERO,
                            clock.instant(), events, lifecycle);
        }
        ToolResult error = ToolResult.error(safeError(reason));
        ToolIntentState targetState = cancelled ? ToolIntentState.CANCELLED : ToolIntentState.FAILED;
        return finishWithOutcome(events, lifecycle, runKey, intent, plan.tool(),
                targetState, error, error, clock.instant());
    }

    /**
     * Executes one eligible intent with linked cancellation, deadline-bounded admission and
     * invocation waits, and outcome persistence outside the timeout wait so store failures propagate.
     */
    private CompletedCall executeExecutable(
            RunKey runKey, Plan plan, ToolExecutionPolicy policy,
            CancellationToken parentCancellation, AtomicBoolean batchAbortedByFence,
            TraceContext callerTrace, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle, Supplier<Optional<Duration>> remainingDeadline) {
        if (parentCancellation.isCancelled()) {
            return abortedOrClosed(runKey, plan, batchAbortedByFence, ABORTED_MESSAGE, events, lifecycle);
        }
        AgentTool tool = plan.tool();
        ToolIntent intent = plan.intent();
        Duration admissionWait = requireRemainingDeadline(remainingDeadline).orElse(null);
        int nextAttempt = plan.nextAttempt();
        CancellationTokenSource toolCancellation = new CancellationTokenSource();
        CompletableFuture<ToolResult> outcome = new CompletableFuture<>();
        CompletableFuture<Duration> invocationTimeoutReady = new CompletableFuture<>();
        AutoCloseable parentRegistration = parentCancellation.onCancel(() -> {
            toolCancellation.cancel("Parent cancelled: " + parentCancellation.reason());
            outcome.completeExceptionally(JaException.cancelled(parentCancellation.reason()));
            invocationTimeoutReady.completeExceptionally(JaException.cancelled(parentCancellation.reason()));
        });
        PermitHolder permitHolder = new PermitHolder();
        try {
            try {
                AutoCloseable acquired = deadlineAwarePermitSupplier == null
                        ? permitSupplier.apply(runKey, toolCancellation)
                        : deadlineAwarePermitSupplier.acquire(runKey, toolCancellation, admissionWait);
                if (!permitHolder.attach(acquired)) {
                    RunSupport.closeQuietly(acquired, "tool admission permit");
                }
            } catch (Throwable admissionError) {
                Throwable cause = RunSupport.unwrap(admissionError);
                if (batchAbortedByFence.get()) {
                    return lateDroppedPlaceholder(intent, tool, clock.instant());
                }
                if (cause instanceof JaException ja && ja.errorCode() == JaErrorCode.BUDGET_EXCEEDED) {
                    throw ja;
                }
                boolean cancelled = parentCancellation.isCancelled()
                        || cause instanceof CancellationException
                        || (cause instanceof JaException ja && ja.errorCode() == JaErrorCode.CANCELLED);
                String message = cancelled ? ABORTED_MESSAGE : "Tool admission rejected: " + safeMessage(cause);
                return closeBeforeDispatch(runKey, plan, message, cancelled, events, lifecycle);
            }
            if (parentCancellation.isCancelled() || batchAbortedByFence.get()) {
                return abortedOrClosed(runKey, plan, batchAbortedByFence, ABORTED_MESSAGE, events, lifecycle);
            }
            requireRemainingDeadline(remainingDeadline);

            ToolIntent runningIntent = RunCommitSupport.copyIntent(
                    intent, ToolIntentState.RUNNING, nextAttempt, null, null, clock.instant());
            try {
                lifecycle.onRunning(runningIntent, nextAttempt);
            } catch (JaException error) {
                if (error.errorCode() == JaErrorCode.CANCELLED) {
                    String cancelReason = RunSupport.defaultReason(error.getMessage(), ABORTED_MESSAGE);
                    return closeBeforeDispatch(runKey, plan, cancelReason, true, events, lifecycle);
                }
                throw error;
            }

            AtomicInteger executionGate = new AtomicInteger(GATE_PENDING);
            AtomicBoolean deadlineBoundTimeout = new AtomicBoolean();
            AtomicReference<Thread> invokeThread = new AtomicReference<>();
            ToolUpdateSink updates = partial -> publishUpdate(
                    runKey, runningIntent, tool, toolCancellation, partial, executionGate, events);
            ToolCallContext callContext = new ToolCallContext(
                    runKey.sessionKey(), runKey, runningIntent.toolCallId(),
                    runningIntent.executionKey(), nextAttempt, toolCancellation, updates);

            events.accept(new AgentEvent.ToolExecutionStart(
                    runKey, runningIntent.toolCallId(), runningIntent.toolName(),
                    runningIntent.executionKey(), nextAttempt, runningIntent.arguments()), null);

            long startedAt = System.nanoTime();
            Duration initialTimeout = resolveInvocationTimeout(
                    remainingDeadline, policy.timeout(), deadlineBoundTimeout);
            if (initialTimeout == null) {
                return failBeforeInvocation(runKey, runningIntent, tool, JaErrorCode.BUDGET_EXCEEDED,
                        "Run deadline expired before tool invocation",
                        RunSupport.elapsedSince(startedAt), events, lifecycle);
            }
            AtomicReference<Duration> effectiveTimeout = new AtomicReference<>(initialTimeout);

            ToolResult rawResult = null;
            Throwable waitFailure = null;
            boolean closedBeforeInvoke = false;
            boolean wonGate = false;
            try {
                // Run tool.execute(...) on a dedicated virtual thread so synchronous blocking
                // cannot delay timeout enforcement or cancellation.
                Thread started = Thread.ofVirtual()
                        .name("ja-tool-invoke-" + runningIntent.toolCallId())
                        .start(() -> invokeTool(
                                tool, callContext, runningIntent, toolCancellation, updates,
                                executionGate, callerTrace, remainingDeadline, policy.timeout(),
                                deadlineBoundTimeout, effectiveTimeout, invocationTimeoutReady,
                                outcome, permitHolder));
                invokeThread.set(started);
                long waitStartNanos = System.nanoTime();
                long initialTimeoutNanos = RunSupport.timeoutNanos(initialTimeout);
                Duration invocationTimeout = invocationTimeoutReady.get(
                        initialTimeoutNanos, TimeUnit.NANOSECONDS);
                long elapsedNanos = Math.max(0L, System.nanoTime() - waitStartNanos);
                long invocationTimeoutNanos = RunSupport.timeoutNanos(invocationTimeout);
                long remainingNanos = Math.max(0L, invocationTimeoutNanos - elapsedNanos);
                rawResult = outcome.get(remainingNanos, TimeUnit.NANOSECONDS);
                closedBeforeInvoke = executionGate.compareAndSet(GATE_PENDING, GATE_CLOSED_BEFORE_INVOKE);
                wonGate = closedBeforeInvoke
                        || executionGate.compareAndSet(GATE_INVOKING, GATE_COMPLETED_AFTER_INVOKE);
            } catch (Throwable error) {
                waitFailure = RunSupport.unwrap(error);
                closedBeforeInvoke = executionGate.compareAndSet(GATE_PENDING, GATE_CLOSED_BEFORE_INVOKE);
                wonGate = closedBeforeInvoke
                        || executionGate.compareAndSet(GATE_INVOKING, GATE_COMPLETED_AFTER_INVOKE);
                if (waitFailure instanceof TimeoutException) {
                    toolCancellation.cancel(deadlineBoundTimeout.get()
                            ? "Run budget deadline exceeded after " + effectiveTimeout.get()
                            : "Tool timed out after " + effectiveTimeout.get());
                } else if (waitFailure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    toolCancellation.cancel("Tool interrupted");
                }
            } finally {
                executionGate.compareAndSet(GATE_PENDING, GATE_CLOSED_BEFORE_INVOKE);
                executionGate.compareAndSet(GATE_INVOKING, GATE_COMPLETED_AFTER_INVOKE);
                permitHolder.release();
                if (waitFailure instanceof TimeoutException
                        || waitFailure instanceof InterruptedException
                        || parentCancellation.isCancelled()) {
                    Thread started = invokeThread.get();
                    if (started != null) {
                        started.interrupt();
                    }
                }
            }
            if (waitFailure instanceof IntentFenceLostException fenceLost) {
                batchAbortedByFence.set(true);
                throw fenceLost;
            }
            if (!wonGate || batchAbortedByFence.get()) {
                return lateDroppedPlaceholder(runningIntent, tool, clock.instant());
            }
            Duration duration = RunSupport.elapsedSince(startedAt);
            if (closedBeforeInvoke
                    && (waitFailure instanceof TimeoutException
                            || (waitFailure instanceof JaException ja
                                    && ja.errorCode() == JaErrorCode.BUDGET_EXCEEDED))) {
                JaErrorCode code = deadlineBoundTimeout.get() || waitFailure instanceof JaException
                        ? JaErrorCode.BUDGET_EXCEEDED
                        : JaErrorCode.TOOL_TIMEOUT;
                return failBeforeInvocation(runKey, runningIntent, tool, code,
                        "Tool did not start before " + code.code() + " deadline",
                        duration, events, lifecycle);
            }
            if (waitFailure == null) {
                return finalizeCompletedTool(runKey, runningIntent, tool, callContext,
                        rawResult.withDuration(duration), events, lifecycle);
            }
            if (waitFailure instanceof TimeoutException) {
                return handleTimeout(runKey, runningIntent, tool, effectiveTimeout.get(), duration,
                        deadlineBoundTimeout.get(), events, lifecycle);
            }
            if (waitFailure instanceof ToolOutcomeUnknownException) {
                return markOutcomeUnknown(runKey, runningIntent, tool, safeMessage(waitFailure),
                        duration, clock.instant(), events, lifecycle);
            }
            if (parentCancellation.isCancelled()
                    || waitFailure instanceof CancellationException
                    || waitFailure instanceof InterruptedException) {
                return handleCancellation(runKey, runningIntent, tool, duration,
                        !closedBeforeInvoke, events, lifecycle);
            }
            ToolResult errorResult = ToolResult.error(
                    safeError("Tool execution failed: " + safeMessage(waitFailure))).withDuration(duration);
            return finalizeCompletedTool(
                    runKey, runningIntent, tool, callContext, errorResult, events, lifecycle);
        } finally {
            RunSupport.closeQuietly(parentRegistration, "parent cancellation registration");
            permitHolder.release();
            toolCancellation.close();
        }
    }

    /** Executes the tool call inside the caller's trace scope under the exclusive invocation gate. */
    private void invokeTool(
            AgentTool tool, ToolCallContext callContext, ToolIntent runningIntent,
            CancellationTokenSource toolCancellation, ToolUpdateSink updates,
            AtomicInteger executionGate, TraceContext callerTrace,
            Supplier<Optional<Duration>> remainingDeadline, Duration policyTimeout,
            AtomicBoolean deadlineBoundTimeout, AtomicReference<Duration> effectiveTimeout,
            CompletableFuture<Duration> invocationTimeoutReady,
            CompletableFuture<ToolResult> outcome, PermitHolder permitHolder) {
        try (TraceScope ignored = traceBridge.activate(callerTrace)) {
            if (toolCancellation.isCancelled() || isExecutionGateClosed(executionGate)) {
                invocationTimeoutReady.completeExceptionally(
                        new CancellationException("Tool invocation cancelled before start"));
                return;
            }
            Duration freshTimeout = resolveInvocationTimeout(
                    remainingDeadline, policyTimeout, deadlineBoundTimeout);
            if (freshTimeout == null) {
                JaException expired = JaException.budgetExceeded(
                        "Run deadline expired before tool invocation");
                invocationTimeoutReady.completeExceptionally(expired);
                outcome.completeExceptionally(expired);
                return;
            }
            effectiveTimeout.set(freshTimeout);
            invocationTimeoutReady.complete(freshTimeout);
            requireRemainingDeadline(remainingDeadline);
            if (toolCancellation.isCancelled()
                    || !executionGate.compareAndSet(GATE_PENDING, GATE_INVOKING)) {
                return;
            }
            CompletionStage<ToolResult> stage = tool.execute(
                    callContext, runningIntent.arguments(), toolCancellation, updates);
            if (stage == null) {
                permitHolder.release();
                if (!isExecutionGateClosed(executionGate)) {
                    outcome.completeExceptionally(
                            JaException.internalError("Tool returned a null CompletionStage", null));
                }
                return;
            }
            stage.whenComplete((result, error) -> {
                permitHolder.release();
                if (isExecutionGateClosed(executionGate)) {
                    return;
                }
                if (error != null) {
                    outcome.completeExceptionally(RunSupport.unwrap(error));
                } else if (result == null) {
                    outcome.completeExceptionally(
                            JaException.internalError("Tool returned a null result", null));
                } else {
                    outcome.complete(result);
                }
            });
        } catch (Throwable error) {
            permitHolder.release();
            Throwable unwrapped = RunSupport.unwrap(error);
            invocationTimeoutReady.completeExceptionally(unwrapped);
            if (!isExecutionGateClosed(executionGate)) {
                outcome.completeExceptionally(unwrapped);
            }
        }
    }

    /** Records a failed intent when deadline or timeout prevents tool code from starting. */
    private CompletedCall failBeforeInvocation(
            RunKey runKey, ToolIntent runningIntent, AgentTool tool, JaErrorCode errorCode,
            String reason, Duration duration, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        ToolResult failedResult = ToolResult.error(errorCode.code() + ": " + safeError(reason))
                .withDuration(duration);
        return finishWithOutcome(events, lifecycle, runKey, runningIntent, tool,
                ToolIntentState.FAILED, failedResult, failedResult, clock.instant());
    }

    /** Classifies timeouts: read-only or {@code SAFE} tools fail; side-effecting become unknown. */
    private CompletedCall handleTimeout(
            RunKey runKey, ToolIntent runningIntent, AgentTool tool, Duration timeout,
            Duration duration, boolean deadlineBoundTimeout, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        Instant now = clock.instant();
        JaErrorCode errorCode = deadlineBoundTimeout ? JaErrorCode.BUDGET_EXCEEDED : JaErrorCode.TOOL_TIMEOUT;
        String message = errorCode.code() + ": Tool '" + runningIntent.toolName() + "' timed out after " + timeout;
        if (isSafeSideEffect(tool)) {
            ToolResult failedResult = ToolResult.error(safeError(message)).withDuration(duration);
            return finishWithOutcome(events, lifecycle, runKey, runningIntent, tool,
                    ToolIntentState.FAILED, failedResult, failedResult, now);
        }
        return markOutcomeUnknown(runKey, runningIntent, tool, message, duration, now, events, lifecycle);
    }

    /** Classifies mid-flight cancellation using the same safe-vs-unknown side-effect boundary. */
    private CompletedCall handleCancellation(
            RunKey runKey, ToolIntent runningIntent, AgentTool tool, Duration duration,
            boolean invoked, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        Instant now = clock.instant();
        if (!invoked || isSafeSideEffect(tool)) {
            ToolResult failedResult = ToolResult.error(ABORTED_MESSAGE).withDuration(duration);
            return finishWithOutcome(events, lifecycle, runKey, runningIntent, tool,
                    ToolIntentState.FAILED, failedResult, failedResult, now);
        }
        return markOutcomeUnknown(runKey, runningIntent, tool,
                ABORTED_MESSAGE + "; the running tool outcome may be unknown",
                duration, now, events, lifecycle);
    }

    /** Transitions an in-flight intent to {@code OUTCOME_UNKNOWN} and emits the milestone event. */
    private static CompletedCall markOutcomeUnknown(
            RunKey runKey, ToolIntent runningIntent, AgentTool tool, String reason,
            Duration duration, Instant now, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        String safeReason = safeError(reason);
        ToolIntent unknownIntent = RunCommitSupport.withValidatedState(
                runningIntent, ToolIntentState.OUTCOME_UNKNOWN, runningIntent.attempt(), null, null, now);
        emitOutcomeUnknown(events, lifecycle, runKey, unknownIntent, safeReason);
        ToolResult placeholder = ToolResult.error(
                JaErrorCode.RUN_OUTCOME_UNKNOWN.code() + ": " + safeReason).withDuration(duration);
        return completedCall(unknownIntent, tool, placeholder, true, now, duration);
    }

    /**
     * Applies post-call middleware and output projection without allowing processing failures to
     * overwrite confirmed business execution facts or {@link ToolIntentState#SUCCEEDED}.
     */
    private CompletedCall finalizeCompletedTool(
            RunKey runKey, ToolIntent runningIntent, AgentTool tool, ToolCallContext callContext,
            ToolResult rawResult, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        Duration duration = rawResult.duration();
        ToolResult timedRawResult = rawResult.withDuration(duration);
        ToolResult afterMiddleware = timedRawResult;
        boolean middlewareFailed = false;
        try {
            for (AgentMiddleware middleware : middlewares) {
                afterMiddleware = Objects.requireNonNull(
                        middleware.afterToolCall(callContext, tool, runningIntent.arguments(), afterMiddleware),
                        "afterToolCall result");
            }
        } catch (IntentFenceLostException | IntentPersistenceException | SessionConflictException fatal) {
            throw fatal;
        } catch (RuntimeException error) {
            middlewareFailed = true;
            // Omit error.getMessage() so sensitive receipt fragments never leak into logs or model output.
            LOGGER.warn("Tool afterToolCall middleware failed after confirmed {} outcome for tool '{}' "
                            + "(executionKey={}, errorType={})",
                    timedRawResult.isError() ? "FAILED" : "SUCCEEDED",
                    runningIntent.toolName(), runningIntent.executionKey(), error.getClass().getSimpleName());
        }
        ToolResult projectedResult = middlewareFailed
                ? ToolResultProjections.safeDiagnosticResult(
                        runningIntent.executionKey(), timedRawResult.isError(),
                        timedRawResult.terminate(), duration)
                : ToolResultProjections.projectSafely(
                        outputProjector, callContext, tool, runningIntent.toolName(),
                        runningIntent.executionKey(), afterMiddleware).projectedResult().withDuration(duration);
        // Derive durable intent state strictly from the raw tool outcome.
        // Preserve the unprojected receipt for custom redacting projectors; only replace the stored
        // body when OffloadingToolOutputProjector has already persisted the full output to storage.
        boolean offloadedToStore = !middlewareFailed
                && projectedResult.details() != null
                && projectedResult.details().get("offload") instanceof Map<?, ?>;
        ToolResult durableResult = middlewareFailed
                ? timedRawResult
                : (offloadedToStore ? projectedResult : afterMiddleware);
        ToolIntentState terminalState =
                timedRawResult.isError() ? ToolIntentState.FAILED : ToolIntentState.SUCCEEDED;
        return finishWithOutcome(events, lifecycle, runKey, runningIntent, tool,
                terminalState, durableResult, projectedResult, clock.instant());
    }

    /** Publishes projected live updates only while the execution gate remains open. */
    private void publishUpdate(
            RunKey runKey, ToolIntent intent, AgentTool tool, CancellationToken cancellation,
            ToolResult partial, AtomicInteger executionGate, BiConsumer<AgentEvent, Long> events) {
        if (partial == null || isExecutionGateClosed(executionGate)) {
            return;
        }
        try {
            ToolCallContext context = new ToolCallContext(
                    runKey.sessionKey(), runKey, intent.toolCallId(), intent.executionKey(),
                    intent.attempt(), cancellation, ToolUpdateSink.noop());
            ToolResult projected = outputProjector.project(context, tool, partial);
            if (projected != null && !isExecutionGateClosed(executionGate)) {
                events.accept(new AgentEvent.ToolExecutionUpdate(
                        runKey, intent.toolCallId(), intent.toolName(), projected), null);
            }
        } catch (RuntimeException error) {
            LOGGER.warn("Tool update projection failed for {}: {}", intent.toolName(), safeMessage(error));
        }
    }

    /** Awaits one parallel future while propagating fence, store, and budget failures cleanly. */
    private CompletedCall awaitFuture(
            RunKey runKey, Plan plan, Future<CompletedCall> future, CancellationToken cancellation,
            AtomicBoolean batchAbortedByFence, BiConsumer<AgentEvent, Long> events,
            IntentLifecycleListener lifecycle) {
        try {
            return future.get();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return abortedOrClosed(runKey, plan, batchAbortedByFence, ABORTED_MESSAGE, events, lifecycle);
        } catch (ExecutionException | CancellationException error) {
            Throwable cause = RunSupport.unwrap(error);
            if (cause instanceof IntentFenceLostException fenceLost) {
                throw fenceLost;
            }
            if (cause instanceof IntentPersistenceException persistenceFailure) {
                throw persistenceFailure;
            }
            if (cause instanceof SessionConflictException conflict) {
                throw conflict;
            }
            if (cause instanceof JaException ja && ja.errorCode() == JaErrorCode.BUDGET_EXCEEDED) {
                throw ja;
            }
            if (batchAbortedByFence.get()) {
                return lateDroppedPlaceholder(plan.intent(), plan.tool(), clock.instant());
            }
            if (cancellation.isCancelled()) {
                return closeBeforeDispatch(runKey, plan, ABORTED_MESSAGE, true, events, lifecycle);
            }
            ToolResult failed = ToolResult.error(safeError("Tool execution failed: " + safeMessage(cause)));
            return finishWithOutcome(events, lifecycle, runKey, plan.intent(), plan.tool(),
                    ToolIntentState.FAILED, failed, failed, clock.instant());
        }
    }

    /** Cancels the batch token and interrupts all queued or running parallel futures. */
    private static void cancelPendingFutures(
            CancellationTokenSource batchCancellation, List<Future<CompletedCall>> futures, String reason) {
        batchCancellation.cancel(reason);
        for (Future<CompletedCall> pending : futures) {
            pending.cancel(true);
        }
    }

    /** Shuts down the batch executor, failing fast on fence loss or interruption. */
    private static void shutdownExecutor(ExecutorService executor, boolean failFastShutdown) {
        if (failFastShutdown) {
            // Fail fast on fence loss/interruption rather than hanging indefinitely in executor.close().
            executor.shutdownNow();
            try {
                executor.awaitTermination(250L, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return;
        }
        executor.shutdown();
        try {
            boolean terminated = false;
            while (!terminated) {
                terminated = executor.awaitTermination(1L, TimeUnit.MINUTES);
            }
        } catch (InterruptedException ignored) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /** Returns a discarded placeholder after fence abort or closes the intent before dispatch. */
    private CompletedCall abortedOrClosed(
            RunKey runKey, Plan plan, AtomicBoolean batchAbortedByFence, String reason,
            BiConsumer<AgentEvent, Long> events, IntentLifecycleListener lifecycle) {
        return batchAbortedByFence.get()
                ? lateDroppedPlaceholder(plan.intent(), plan.tool(), clock.instant())
                : closeBeforeDispatch(runKey, plan, reason, true, events, lifecycle);
    }

    /** Clamps {@code policyTimeout} to the remaining run deadline, returning {@code null} if expired. */
    private static Duration resolveInvocationTimeout(
            Supplier<Optional<Duration>> remainingDeadline,
            Duration policyTimeout,
            AtomicBoolean deadlineBoundTimeout) {
        Optional<Duration> remaining = readRemainingDeadline(remainingDeadline);
        if (remaining.isPresent() && (remaining.get().isZero() || remaining.get().isNegative())) {
            return null;
        }
        if (remaining.isPresent() && remaining.get().compareTo(policyTimeout) <= 0) {
            deadlineBoundTimeout.set(true);
            return remaining.get();
        }
        return policyTimeout;
    }

    /** Reads the latest run deadline and rejects dispatch once it has expired. */
    private static Optional<Duration> requireRemainingDeadline(
            Supplier<Optional<Duration>> remainingDeadline) {
        Optional<Duration> remaining = readRemainingDeadline(remainingDeadline);
        if (remaining.isPresent() && (remaining.get().isZero() || remaining.get().isNegative())) {
            throw JaException.budgetExceeded("Run deadline exceeded before tool dispatch");
        }
        return remaining;
    }

    /** Treats an absent supplier result as no deadline for standalone executor callers. */
    private static Optional<Duration> readRemainingDeadline(
            Supplier<Optional<Duration>> remainingDeadline) {
        Optional<Duration> remaining = remainingDeadline.get();
        return remaining == null ? Optional.empty() : remaining;
    }

    /** Persists a validated terminal intent transition, emits {@code ToolExecutionEnd}, and wraps result. */
    private static CompletedCall finishWithOutcome(
            BiConsumer<AgentEvent, Long> events, IntentLifecycleListener lifecycle,
            RunKey runKey, ToolIntent intent, AgentTool tool, ToolIntentState targetState,
            ToolResult rawResult, ToolResult projectedResult, Instant now) {
        ToolIntent updated = RunCommitSupport.withValidatedState(
                intent, targetState, intent.attempt(), rawResult, projectedResult, now);
        JournalEventDraft draft = RunCommitSupport.toolExecutionEndDraft(updated, projectedResult);
        CommitResult committed = lifecycle.onOutcome(updated, List.of(draft));
        events.accept(new AgentEvent.ToolExecutionEnd(
                runKey, updated.toolCallId(), updated.toolName(),
                updated.executionKey(), projectedResult),
                RunCommitSupport.cursorForEvent(committed, "tool.execution_end"));
        return completedCall(updated, tool, projectedResult,
                projectedResult.isError(), now, projectedResult.duration());
    }

    /** Persists an {@code OUTCOME_UNKNOWN} transition and emits its canonical milestone event. */
    private static void emitOutcomeUnknown(
            BiConsumer<AgentEvent, Long> events, IntentLifecycleListener lifecycle,
            RunKey runKey, ToolIntent unknownIntent, String reason) {
        JournalEventDraft draft = RunTransitionRules.toolOutcomeUnknownDraft(
                unknownIntent.batchId(), unknownIntent.callIndex(), unknownIntent.toolCallId(),
                unknownIntent.toolName(), unknownIntent.executionKey(), reason);
        CommitResult committed = lifecycle.onOutcome(unknownIntent, List.of(draft));
        events.accept(new AgentEvent.ToolOutcomeUnknown(
                runKey, unknownIntent.batchId(), unknownIntent.callIndex(),
                unknownIntent.toolCallId(), unknownIntent.toolName(),
                unknownIntent.executionKey(), reason),
                RunCommitSupport.cursorForEvent(committed, "tool.outcome_unknown"));
    }

    /** Pairs an updated intent with its model-facing {@link ToolResultMessage}. */
    private static CompletedCall completedCall(
            ToolIntent intent, AgentTool tool, ToolResult result,
            boolean isError, Instant now, Duration duration) {
        return new CompletedCall(
                intent, tool, result,
                RunCommitSupport.toolResultMessage(intent, result, isError, now, duration));
    }

    /** Returns whether timeout or completion has closed the tool invocation gate. */
    private static boolean isExecutionGateClosed(AtomicInteger executionGate) {
        int state = executionGate.get();
        return state == GATE_CLOSED_BEFORE_INVOKE || state == GATE_COMPLETED_AFTER_INVOKE;
    }

    /** Returns whether any completed call transitioned to {@code OUTCOME_UNKNOWN}. */
    private static boolean hasUnknownOutcome(List<CompletedCall> completed) {
        return completed.stream()
                .anyMatch(call -> call.updatedIntent().state() == ToolIntentState.OUTCOME_UNKNOWN);
    }

    /** Assembles the immutable original-order batch outcome and computes termination hints. */
    private static BatchOutcome toBatchOutcome(List<CompletedCall> completed) {
        List<ToolResultMessage> messages = completed.stream().map(CompletedCall::message).toList();
        List<ToolIntent> intents = completed.stream().map(CompletedCall::updatedIntent).toList();
        List<ToolResult> results = completed.stream().map(CompletedCall::result).toList();
        boolean hasOutcomeUnknown =
                intents.stream().anyMatch(intent -> intent.state() == ToolIntentState.OUTCOME_UNKNOWN);
        boolean terminate = !hasOutcomeUnknown
                && !completed.isEmpty()
                && completed.stream().allMatch(call -> call.result().terminate()
                        || (call.tool() != null && call.tool().flags().returnDirect()));
        return new BatchOutcome(messages, intents, results, terminate, hasOutcomeUnknown);
    }

    /** Returns whether a tool may settle as {@code FAILED} on timeout/cancel without unknown risk. */
    private static boolean isSafeSideEffect(AgentTool tool) {
        return tool.flags().readOnly() || tool.flags().replayPolicy() == ReplayPolicy.SAFE;
    }

    /** Placeholder guarding against duplicate completion after the timeout gate wins. */
    private static CompletedCall lateDroppedPlaceholder(ToolIntent intent, AgentTool tool, Instant now) {
        ToolResult result = ToolResult.error("Late tool result discarded after completion gate");
        return completedCall(intent, tool, result, true, now, Duration.ZERO);
    }

    /** Formats the cancellation reason for a parallel-batch abort exception. */
    private static String abortReason(RuntimeException error) {
        return (error instanceof IntentFenceLostException || error instanceof SessionConflictException)
                ? "Execution fence lost in parallel tool batch"
                : "Intent persistence failure in parallel tool batch";
    }

    /** Extracts a sanitized bounded error description. */
    private static String safeMessage(Throwable error) {
        return RunSupport.safeMessage(error, MAX_ERROR_CHARS);
    }

    /** Redacts and truncates diagnostic text before emission or persistence. */
    private static String safeError(String message) {
        return RunSupport.safeError(message, MAX_ERROR_CHARS);
    }

    /** Supplies a permit acquisition path that can apply the remaining run deadline to its wait. */
    @FunctionalInterface
    public interface DeadlineAwarePermitSupplier {
        /** Acquires a permit within an optional remaining run-budget duration. */
        AutoCloseable acquire(RunKey runKey, CancellationToken cancellation, Duration remainingWait);
    }

    /**
     * Durable intent-lifecycle callback hook allowing {@code RunEngine} to persist
     * {@code RecordToolIntentRunning} and {@code CommitToolIntentResult} around execution.
     *
     * @author kongweiguang
     */
    public interface IntentLifecycleListener {
        /** Called immediately before dispatching an intent with side-effect ownership. */
        void onRunning(ToolIntent runningIntent, int attempt);

        /** Called once when an intent reaches a terminal result or {@code OUTCOME_UNKNOWN}. */
        void onOutcome(ToolIntent updatedIntent);

        /**
         * Called once when an intent reaches a terminal result or {@code OUTCOME_UNKNOWN}, allowing
         * durable stores to append milestone drafts atomically and return committed cursors.
         */
        default CommitResult onOutcome(ToolIntent updatedIntent, List<JournalEventDraft> events) {
            onOutcome(updatedIntent);
            return null;
        }

        /** Returns a shared no-op listener for non-durable execution or unit tests. */
        static IntentLifecycleListener noop() {
            return NoopIntentLifecycleListener.INSTANCE;
        }
    }

    /** Signals that the owning worker lost its execution fence before dispatching a tool effect. */
    public static final class IntentFenceLostException extends RuntimeException {
        /** Creates a fence-loss signal with diagnostic context. */
        public IntentFenceLostException(String message) {
            super(message);
        }

        /** Creates a fence-loss signal preserving the underlying storage conflict. */
        public IntentFenceLostException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Signals that persisting a durable intent transition failed with a non-fence storage error. */
    public static final class IntentPersistenceException extends RuntimeException {
        /** Creates an intent-persistence failure signal with diagnostic context. */
        public IntentPersistenceException(String message) {
            super(message);
        }

        /** Creates an intent-persistence failure signal preserving the underlying storage error. */
        public IntentPersistenceException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Shared no-op lifecycle listener. */
    private enum NoopIntentLifecycleListener implements IntentLifecycleListener {
        INSTANCE;

        @Override
        public void onRunning(ToolIntent runningIntent, int attempt) {
            // Intentionally no-op.
        }

        @Override
        public void onOutcome(ToolIntent updatedIntent) {
            // Intentionally no-op.
        }
    }

    /** Immutable original-order outcome of executing one tool batch. */
    public record BatchOutcome(
            List<ToolResultMessage> messages,
            List<ToolIntent> intents,
            List<ToolResult> results,
            boolean terminate,
            boolean hasOutcomeUnknown) {
        /** Freezes all returned collections defensively. */
        public BatchOutcome {
            messages = List.copyOf(Objects.requireNonNull(messages, "messages"));
            intents = List.copyOf(Objects.requireNonNull(intents, "intents"));
            results = List.copyOf(Objects.requireNonNull(results, "results"));
        }
    }

    /** Per-intent execution disposition computed before workers launch. */
    private enum PlanKind {
        EXECUTABLE,
        ALREADY_RESOLVED,
        PREFLIGHT_REJECTED,
        OUTCOME_UNKNOWN
    }

    /** Immutable per-intent dispatch plan. */
    private record Plan(
            PlanKind kind, ToolIntent intent, AgentTool tool, ToolResult immediateResult,
            ToolIntentState targetErrorState, String unknownReason, int nextAttempt) {
        private static Plan executable(ToolIntent intent, AgentTool tool, int nextAttempt) {
            return new Plan(PlanKind.EXECUTABLE, intent, tool, null, null, null, nextAttempt);
        }

        private static Plan alreadyResolved(ToolIntent intent, AgentTool tool, ToolResult result) {
            return new Plan(PlanKind.ALREADY_RESOLVED, intent, tool, result, null, null, intent.attempt());
        }

        private static Plan preflightRejected(
                ToolIntent intent, AgentTool tool, ToolResult error, ToolIntentState errorState) {
            return new Plan(PlanKind.PREFLIGHT_REJECTED, intent, tool, error, errorState, null, intent.attempt());
        }

        private static Plan outcomeUnknown(ToolIntent intent, AgentTool tool, String reason) {
            return new Plan(PlanKind.OUTCOME_UNKNOWN, intent, tool, null, null, reason, intent.attempt());
        }

        private boolean isExecutable() {
            return kind == PlanKind.EXECUTABLE && tool != null;
        }
    }

    /** Correlated final outcome of one tool intent. */
    private record CompletedCall(
            ToolIntent updatedIntent, AgentTool tool, ToolResult result, ToolResultMessage message) {
    }

    /** Synchronized idempotent holder guaranteeing admission permits never leak across races. */
    private static final class PermitHolder {
        private AutoCloseable permit;
        private boolean closed;

        private synchronized boolean attach(AutoCloseable acquired) {
            if (closed) {
                return false;
            }
            this.permit = acquired;
            return true;
        }

        private void release() {
            AutoCloseable toClose;
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
                toClose = permit;
                permit = null;
            }
            RunSupport.closeQuietly(toClose, "tool admission permit");
        }
    }
}
