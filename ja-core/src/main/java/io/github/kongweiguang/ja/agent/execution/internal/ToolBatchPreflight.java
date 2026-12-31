/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.GuardrailDecision;
import io.github.kongweiguang.ja.agent.middleware.ToolGuardrail;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.AskUserTool;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Side-effect-free single-pass preflight evaluator that freezes every tool call of an assistant
 * turn into {@link ToolIntent} ledger rows and an optional unified {@link SuspensionBatch}.
 *
 * <p>Preflight evaluates every call in original assistant order without short-circuiting on earlier
 * suspension requests, ensuring a later explicit deny or invalid transform always takes precedence
 * over an earlier approval or input request. Zero tool side effects run during this phase.
 *
 * @author kongweiguang
 */
public final class ToolBatchPreflight {
    /** Reserved built-in tool name recognized when the caller delegates child-wait creation. */
    public static final String WAIT_SUBTASKS_TOOL = "wait_subtasks";
    private static final String ABORTED_MESSAGE = "Operation aborted";
    private static final String PREFLIGHT_ACTOR = "preflight";
    private static final int MAX_ERROR_CHARS = 4_096;

    private final JsonSchemaValidator schemaValidator;
    private final ApprovalPolicy approvalPolicy;
    private final List<ToolGuardrail> guardrails;
    private final List<AgentMiddleware> middlewares;
    private final Clock clock;
    private final BiFunction<RunKey, ToolCall, Optional<ChildWaitRequest>> childWaitResolver;

    /** Creates a preflight evaluator with default approval policy, UTC clock, and no child-wait delegation. */
    public ToolBatchPreflight(
            JsonSchemaValidator schemaValidator,
            List<ToolGuardrail> guardrails,
            List<AgentMiddleware> middlewares) {
        this(schemaValidator, ApprovalPolicy.defaults(), guardrails, middlewares,
                Clock.systemUTC(), (runKey, call) -> Optional.empty());
    }

    /** Creates a preflight evaluator with all policy, clock, and child-wait ports explicit. */
    public ToolBatchPreflight(
            JsonSchemaValidator schemaValidator,
            ApprovalPolicy approvalPolicy,
            List<ToolGuardrail> guardrails,
            List<AgentMiddleware> middlewares,
            Clock clock,
            Function<ToolCall, Optional<ChildWaitRequest>> childWaitResolver) {
        this(schemaValidator, approvalPolicy, guardrails, middlewares, clock,
                childWaitResolver == null
                        ? (runKey, call) -> Optional.empty()
                        : (runKey, call) -> childWaitResolver.apply(call));
    }

    /**
     * Creates a preflight evaluator whose child-wait resolver receives both the owning parent
     * {@link RunKey} and the validated {@link ToolCall}.
     */
    public static ToolBatchPreflight withScopedChildWait(
            JsonSchemaValidator schemaValidator,
            ApprovalPolicy approvalPolicy,
            List<ToolGuardrail> guardrails,
            List<AgentMiddleware> middlewares,
            Clock clock,
            BiFunction<RunKey, ToolCall, Optional<ChildWaitRequest>> childWaitResolver) {
        return new ToolBatchPreflight(
                schemaValidator, approvalPolicy, guardrails, middlewares, clock, childWaitResolver);
    }

    /** Private canonical constructor backing both unscoped and parent-scoped resolvers. */
    private ToolBatchPreflight(
            JsonSchemaValidator schemaValidator,
            ApprovalPolicy approvalPolicy,
            List<ToolGuardrail> guardrails,
            List<AgentMiddleware> middlewares,
            Clock clock,
            BiFunction<RunKey, ToolCall, Optional<ChildWaitRequest>> childWaitResolver) {
        this.schemaValidator = Objects.requireNonNull(schemaValidator, "schemaValidator");
        this.approvalPolicy = Objects.requireNonNull(approvalPolicy, "approvalPolicy");
        this.guardrails = List.copyOf(Objects.requireNonNull(guardrails, "guardrails"));
        this.middlewares = List.copyOf(Objects.requireNonNull(middlewares, "middlewares"));
        this.clock = Objects.requireNonNull(clock, "clock");
        this.childWaitResolver = childWaitResolver == null
                ? (runKey, call) -> Optional.empty()
                : childWaitResolver;
    }

    /** Freezes one assistant tool batch using a newly generated batch identifier. */
    public PreparedToolBatch prepare(
            RunKey runKey, RunProfileSnapshot profile, ToolCatalog tools,
            AssistantMessage assistant, CancellationToken cancellation) {
        return prepare(runKey, profile, tools, assistant, "batch-" + UUID.randomUUID(),
                null, cancellation, approvalPolicy, false, Set.of());
    }

    /** Freezes a generated-id batch using the supplied per-run approval policy. */
    public PreparedToolBatch prepare(
            RunKey runKey, RunProfileSnapshot profile, ToolCatalog tools,
            AssistantMessage assistant, CancellationToken cancellation,
            ApprovalPolicy effectiveApprovalPolicy) {
        return prepare(runKey, profile, tools, assistant, "batch-" + UUID.randomUUID(),
                null, cancellation, effectiveApprovalPolicy, false, Set.of());
    }

    /** Freezes one assistant tool batch under the supplied {@code batchId}. */
    public PreparedToolBatch prepare(
            RunKey runKey, RunProfileSnapshot profile, ToolCatalog tools,
            AssistantMessage assistant, String batchId, CancellationToken cancellation) {
        return prepare(runKey, profile, tools, assistant, batchId, null, cancellation,
                approvalPolicy, false, Set.of());
    }

    /** Freezes a named batch using the supplied per-run approval policy. */
    public PreparedToolBatch prepare(
            RunKey runKey, RunProfileSnapshot profile, ToolCatalog tools,
            AssistantMessage assistant, String batchId, CancellationToken cancellation,
            ApprovalPolicy effectiveApprovalPolicy) {
        return prepare(runKey, profile, tools, assistant, batchId, null, cancellation,
                effectiveApprovalPolicy, false, Set.of());
    }

    /** Freezes one assistant tool batch under the supplied {@code batchId} and optional turn allowlist. */
    public PreparedToolBatch prepare(
            RunKey runKey, RunProfileSnapshot profile, ToolCatalog tools,
            AssistantMessage assistant, String batchId, Set<String> allowedTurnTools,
            CancellationToken cancellation) {
        return prepare(runKey, profile, tools, assistant, batchId, allowedTurnTools, cancellation,
                approvalPolicy, false, Set.of());
    }

    /**
     * Freezes one batch with per-run approval policy and deferred tool search awareness while
     * keeping the policy invocation-scoped so concurrent runs never leak revisions or timeouts.
     */
    public PreparedToolBatch prepare(
            RunKey runKey,
            RunProfileSnapshot profile,
            ToolCatalog tools,
            AssistantMessage assistant,
            String batchId,
            Set<String> allowedTurnTools,
            CancellationToken cancellation,
            ApprovalPolicy effectiveApprovalPolicy,
            boolean toolSearchEnabled,
            Set<String> deferredCandidateTools) {
        ApprovalPolicy activePolicy =
                effectiveApprovalPolicy == null ? this.approvalPolicy : effectiveApprovalPolicy;
        Set<String> effectiveDeferredCandidates =
                deferredCandidateTools == null ? Set.of() : deferredCandidateTools;
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(tools, "tools");
        Objects.requireNonNull(assistant, "assistant");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(cancellation, "cancellation");
        if (batchId.isBlank()) {
            throw JaException.invalidArgument("batchId cannot be blank");
        }
        Instant now = clock.instant();
        List<ToolCall> toolCalls = assistant.toolCalls();
        List<ToolIntent> intents = new ArrayList<>(toolCalls.size());
        List<SuspensionItem> suspensionItems = new ArrayList<>();
        for (int callIndex = 0; callIndex < toolCalls.size(); callIndex++) {
            ToolCall call = toolCalls.get(callIndex);
            CallCtx ctx = new CallCtx(
                    runKey, batchId, callIndex, call,
                    computeExecutionKey(runKey, batchId, callIndex, call.id()), now);
            PreparedCall prepared = preflightCall(
                    ctx, profile, tools, allowedTurnTools, suspensionItems.size(),
                    cancellation, activePolicy, toolSearchEnabled, effectiveDeferredCandidates);
            intents.add(prepared.intent());
            if (prepared.suspensionItem() != null) {
                suspensionItems.add(prepared.suspensionItem());
            }
        }
        Optional<SuspensionBatch> suspensionBatch = suspensionItems.isEmpty()
                ? Optional.empty()
                : Optional.of(new SuspensionBatch(
                        batchId, runKey, 0L, SuspensionState.OPEN, suspensionItems, now, null));
        return new PreparedToolBatch(
                batchId, intents, suspensionBatch, activePolicy.policyRevision());
    }

    /** Computes the deterministic business idempotency key preserved across replays and handoffs. */
    public static String computeExecutionKey(
            RunKey runKey, String batchId, int callIndex, String toolCallId) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(toolCallId, "toolCallId");
        String material = runKey.tenantId() + "|" + runKey.userId() + "|" + runKey.sessionId()
                + "|" + runKey.runId() + "|" + batchId + "|" + callIndex + "|" + toolCallId;
        return RunSupport.sha256Hex(material);
    }

    /** Computes the deterministic SHA-256 fingerprint using {@code policy}'s approval rules. */
    public static String computeToolFingerprint(AgentTool tool, ApprovalPolicy policy) {
        Objects.requireNonNull(tool, "tool");
        Objects.requireNonNull(policy, "policy");
        return computeToolFingerprint(tool, policy.requiresApproval(tool), policy.policyRevision());
    }

    /** Computes the deterministic tool fingerprint using the tool's own approval flag. */
    public static String computeToolFingerprint(AgentTool tool) {
        Objects.requireNonNull(tool, "tool");
        return computeToolFingerprint(tool, tool.flags().requiresApproval(), null);
    }

    /** Shared canonical fingerprint calculation used by both preflight and execution checks. */
    private static String computeToolFingerprint(
            AgentTool tool, boolean requiresApproval, String policyRevision) {
        ToolDefinition definition = Objects.requireNonNull(tool.definition(), "tool.definition");
        ToolFlags flags = Objects.requireNonNull(tool.flags(), "tool.flags");
        ToolOrigin origin = Objects.requireNonNull(tool.origin(), "tool.origin");
        String schemaJson = JsonMaps.canonical(definition.parameters());
        String envFingerprint = tool.environmentFingerprint();
        String normalizedEnv = envFingerprint == null ? "" : envFingerprint;
        String normalizedPolicy = policyRevision == null ? "" : policyRevision;
        String material = definition.name() + "|origin:" + origin.canonicalKey()
                + "|" + schemaJson + "|" + flags.replayPolicy().name()
                + "|" + flags.readOnly() + "|" + requiresApproval
                + (normalizedPolicy.isEmpty() ? "" : "|policy:" + normalizedPolicy)
                + (normalizedEnv.isEmpty() ? "" : "|env:" + normalizedEnv);
        return RunSupport.sha256Hex(material);
    }

    /** Evaluates one call through ceilings, lookup, schema, guardrails, middleware, and suspension. */
    private PreparedCall preflightCall(
            CallCtx ctx, RunProfileSnapshot profile, ToolCatalog tools,
            Set<String> allowedTurnTools, int nextSuspensionOrdinal, CancellationToken cancellation,
            ApprovalPolicy approvalPolicy, boolean toolSearchEnabled,
            Set<String> deferredCandidateTools) {
        ToolCall call = ctx.call();
        if (cancellation.isCancelled()) {
            return ctx.resolved(call.arguments(), fallbackFingerprint(call.name()),
                    ReplayPolicy.NEVER, ToolIntentState.CANCELLED, ABORTED_MESSAGE, ToolOrigin.local());
        }
        AgentTool tool = resolveTool(tools, call.name());
        if (tool == null) {
            return handleMissingTool(ctx, profile, allowedTurnTools, nextSuspensionOrdinal, approvalPolicy);
        }
        ToolOrigin origin = Objects.requireNonNull(tool.origin(), "tool.origin");
        String fingerprint = computeToolFingerprint(tool, approvalPolicy);
        ReplayPolicy replayPolicy = tool.flags().replayPolicy();
        boolean builtInToolSearch = RunSupport.isBuiltInToolSearch(toolSearchEnabled, tool);
        if (!builtInToolSearch && !profile.permits(tool)) {
            return ctx.resolved(call.arguments(), fingerprint, ReplayPolicy.NEVER,
                    ToolIntentState.REJECTED,
                    safeError("Tool '" + call.name() + "' is not allowed by profile '" + profile.profileId() + "'"),
                    origin);
        }
        if (allowedTurnTools != null && !allowedTurnTools.contains(call.name())) {
            String message = toolSearchEnabled && tool.flags().deferred()
                    && profile.permits(tool) && deferredCandidateTools.contains(call.name())
                    ? safeError("Tool '" + call.name() + "' is deferred and not loaded yet. "
                            + "Call tool_search to discover and load it before invoking.")
                    : safeError("Tool '" + call.name() + "' is not allowed by the current turn plan");
            return ctx.resolved(call.arguments(), fingerprint, ReplayPolicy.NEVER,
                    ToolIntentState.REJECTED, message, origin);
        }
        if (call.hasArgumentsError()) {
            return ctx.resolved(call.arguments(), fingerprint, replayPolicy, ToolIntentState.FAILED,
                    safeError("Invalid tool arguments: " + call.argumentsError()), origin);
        }
        CallState state = new CallState(call.arguments());
        ToolCallContext callContext = new ToolCallContext(
                ctx.runKey().sessionKey(), ctx.runKey(), call.id(), ctx.executionKey(),
                0, cancellation, ToolUpdateSink.noop());
        try {
            PreparedCall initialError = validateArgs(ctx, tool, state.arguments, fingerprint, replayPolicy, origin);
            if (initialError != null) {
                return initialError;
            }
            PreparedCall hookRejection = evaluateHooks(ctx, tool, callContext, state, fingerprint, replayPolicy, origin);
            if (hookRejection != null) {
                return hookRejection;
            }
            PreparedCall finalError = validateArgs(ctx, tool, state.arguments, fingerprint, replayPolicy, origin);
            if (finalError != null) {
                return finalError;
            }
            return buildPreparedOutcome(
                    ctx, tool, callContext, state, fingerprint, replayPolicy,
                    nextSuspensionOrdinal, origin, approvalPolicy);
        } catch (RuntimeException error) {
            return ctx.resolved(state.arguments, fingerprint, replayPolicy, ToolIntentState.FAILED,
                    safeError("Tool preflight failed: " + safeMessage(error)), origin);
        }
    }

    /** Handles calls targeting unregistered tools, preserving built-in {@code wait_subtasks} delegation. */
    private PreparedCall handleMissingTool(
            CallCtx ctx, RunProfileSnapshot profile, Set<String> allowedTurnTools,
            int nextSuspensionOrdinal, ApprovalPolicy approvalPolicy) {
        ToolCall call = ctx.call();
        String fallbackFp = fallbackFingerprint(call.name());
        if (!profile.isToolAllowed(call.name())) {
            return ctx.resolved(call.arguments(), fallbackFp, ReplayPolicy.NEVER, ToolIntentState.REJECTED,
                    safeError("Tool '" + call.name() + "' is not allowed by profile '" + profile.profileId() + "'"),
                    ToolOrigin.local());
        }
        if (allowedTurnTools != null && !allowedTurnTools.contains(call.name())) {
            return ctx.resolved(call.arguments(), fallbackFp, ReplayPolicy.NEVER, ToolIntentState.REJECTED,
                    safeError("Tool '" + call.name() + "' is not allowed by the current turn plan"),
                    ToolOrigin.local());
        }
        if (WAIT_SUBTASKS_TOOL.equals(call.name())) {
            if (approvalPolicy.requiresApproval(call.name())) {
                return ctx.resolved(call.arguments(), fallbackFp, ReplayPolicy.NEVER, ToolIntentState.REJECTED,
                        safeError("Tool '" + call.name() + "' requires explicit approval and cannot be bypassed by "
                                + "built-in suspension tool '" + call.name() + "'"),
                        ToolOrigin.local());
            }
            PreparedCall delegated = tryDelegateChildWait(
                    ctx, call.arguments(), fallbackFp, ReplayPolicy.SAFE,
                    nextSuspensionOrdinal, ToolOrigin.local(), call);
            if (delegated != null) {
                return delegated;
            }
        }
        return ctx.resolved(call.arguments(), fallbackFp, ReplayPolicy.NEVER, ToolIntentState.FAILED,
                safeError("Unknown tool: " + call.name()), ToolOrigin.local());
    }

    /** Evaluates all guardrails followed by all {@code beforeToolCall} middlewares without short-circuiting asks. */
    private PreparedCall evaluateHooks(
            CallCtx ctx, AgentTool tool, ToolCallContext callContext, CallState state,
            String fingerprint, ReplayPolicy replayPolicy, ToolOrigin origin) {
        for (ToolGuardrail guardrail : guardrails) {
            applyDecision(tool, state, guardrail.evaluate(callContext, tool, state.arguments));
            if (state.terminalState != null) {
                return ctx.resolved(state.arguments, fingerprint, replayPolicy,
                        state.terminalState, state.terminalMessage, origin);
            }
        }
        for (AgentMiddleware middleware : middlewares) {
            applyDecision(tool, state, middleware.beforeToolCall(callContext, tool, state.arguments));
            if (state.terminalState != null) {
                return ctx.resolved(state.arguments, fingerprint, replayPolicy,
                        state.terminalState, state.terminalMessage, origin);
            }
        }
        return null;
    }

    /** Produces either an executable intent or a suspended intent for a validated call. */
    private PreparedCall buildPreparedOutcome(
            CallCtx ctx, AgentTool tool, ToolCallContext callContext, CallState state,
            String fingerprint, ReplayPolicy replayPolicy, int nextSuspensionOrdinal,
            ToolOrigin origin, ApprovalPolicy approvalPolicy) {
        ToolCall call = ctx.call();
        boolean policyApproval = approvalPolicy.requiresApproval(tool);
        if ((policyApproval || state.askApproval != null)
                && (state.askInput != null
                        || AskUserTool.TOOL_NAME.equals(call.name())
                        || WAIT_SUBTASKS_TOOL.equals(call.name()))) {
            String bypassSource = state.askInput != null
                    ? "AskInput"
                    : "built-in suspension tool '" + call.name() + "'";
            return ctx.resolved(state.arguments, fingerprint, replayPolicy, ToolIntentState.REJECTED,
                    safeError("Tool '" + call.name() + "' requires explicit approval and cannot be bypassed by "
                            + bypassSource),
                    origin);
        }
        if (AskUserTool.TOOL_NAME.equals(call.name())) {
            InputRequest request;
            try {
                request = AskUserTool.parseRequest(state.arguments, schemaValidator);
            } catch (RuntimeException error) {
                return ctx.resolved(state.arguments, fingerprint, replayPolicy,
                        ToolIntentState.FAILED, safeError(safeMessage(error)), origin);
            }
            return ctx.suspended(state.arguments, fingerprint, replayPolicy, origin,
                    nextSuspensionOrdinal, request, ctx.now().plus(approvalPolicy.timeout()));
        }
        if (WAIT_SUBTASKS_TOOL.equals(call.name())) {
            ToolCall effectiveCall = new ToolCall(call.id(), call.name(), state.arguments, null);
            PreparedCall delegated = tryDelegateChildWait(
                    ctx, state.arguments, fingerprint, replayPolicy,
                    nextSuspensionOrdinal, origin, effectiveCall);
            if (delegated != null) {
                return delegated;
            }
        }
        if (state.askInput != null) {
            InputRequest inputRequest = new InputRequest(
                    state.askInput.title(), state.askInput.description(), state.askInput.schema());
            return ctx.suspended(state.arguments, fingerprint, replayPolicy, origin,
                    nextSuspensionOrdinal, inputRequest, ctx.now().plus(approvalPolicy.timeout()));
        }
        if (state.askApproval != null || policyApproval) {
            String reason = state.askApproval != null
                    ? state.askApproval.reason()
                    : "Tool '" + tool.definition().name() + "' requires explicit approval";
            // Always use the safe argument projection as a mandatory redaction floor.
            Map<String, Object> summary = approvalPolicy.argumentProjector().project(callContext, tool, state.arguments);
            ApprovalRequest approvalRequest = new ApprovalRequest(call.id(), call.name(), summary, reason);
            Instant expiresAt = ctx.now().plus(approvalPolicy.timeoutFor(tool.definition().name()));
            return ctx.suspended(state.arguments, fingerprint, replayPolicy, origin,
                    nextSuspensionOrdinal, approvalRequest, expiresAt);
        }
        return new PreparedCall(ctx.prepared(state.arguments, fingerprint, replayPolicy, origin), null);
    }

    /** Attempts child-wait suspension delegation for {@code wait_subtasks}. */
    private PreparedCall tryDelegateChildWait(
            CallCtx ctx, Map<String, Object> arguments, String fingerprint, ReplayPolicy replayPolicy,
            int nextSuspensionOrdinal, ToolOrigin origin, ToolCall effectiveCall) {
        Optional<ChildWaitRequest> delegated = childWaitResolver.apply(ctx.runKey(), effectiveCall);
        if (delegated.isEmpty()) {
            return null;
        }
        ChildWaitRequest waitRequest = delegated.get();
        return ctx.suspended(arguments, fingerprint, replayPolicy, origin,
                nextSuspensionOrdinal, waitRequest, waitRequest.waitUntil());
    }

    /** Validates arguments against the tool's schema and returns a failed outcome on error. */
    private PreparedCall validateArgs(
            CallCtx ctx, AgentTool tool, Map<String, Object> arguments,
            String fingerprint, ReplayPolicy replayPolicy, ToolOrigin origin) {
        List<String> errors = validate(tool, arguments);
        if (errors.isEmpty()) {
            return null;
        }
        return ctx.resolved(arguments, fingerprint, replayPolicy, ToolIntentState.FAILED,
                safeError("Tool arguments failed Schema validation: " + String.join("; ", errors)), origin);
    }

    /** Applies one sealed guardrail or middleware decision without short-circuiting asks. */
    private void applyDecision(AgentTool tool, CallState state, GuardrailDecision decision) {
        Objects.requireNonNull(decision, "guardrail decision");
        switch (decision) {
            case GuardrailDecision.Allow ignored -> {
                // Evaluation continues unchanged.
            }
            case GuardrailDecision.Deny deny -> {
                state.terminalState = ToolIntentState.REJECTED;
                state.terminalMessage = safeError(deny.reason());
            }
            case GuardrailDecision.Transform transform -> {
                state.arguments = transform.arguments();
                List<String> errors = validate(tool, state.arguments);
                if (!errors.isEmpty()) {
                    state.terminalState = ToolIntentState.FAILED;
                    state.terminalMessage = safeError(
                            "Transformed tool arguments failed Schema validation: "
                                    + String.join("; ", errors));
                }
            }
            case GuardrailDecision.AskApproval ask -> {
                if (state.askApproval == null) {
                    state.askApproval = ask;
                }
            }
            case GuardrailDecision.AskInput ask -> {
                List<String> schemaErrors = AskUserTool.validateInputSchema(ask.schema(), schemaValidator);
                if (!schemaErrors.isEmpty()) {
                    state.terminalState = ToolIntentState.FAILED;
                    state.terminalMessage = safeError(
                            "Invalid user-input schema from guardrail: " + String.join("; ", schemaErrors));
                    return;
                }
                if (state.askInput == null) {
                    state.askInput = ask;
                }
            }
            default -> throw JaException.internalError(
                    "Unsupported GuardrailDecision: " + decision.getClass().getName(), null);
        }
    }

    /** Resolves registered tools and falls back to built-in {@code ask_user} when permitted. */
    private static AgentTool resolveTool(ToolCatalog tools, String name) {
        return tools.find(name)
                .orElseGet(() -> AskUserTool.TOOL_NAME.equals(name) ? AskUserTool.instance() : null);
    }

    /** Validates arguments against a tool's parameter schema using the configured port. */
    private List<String> validate(AgentTool tool, Map<String, Object> arguments) {
        List<String> errors = schemaValidator.validate(tool.definition().parameters(), arguments);
        return errors == null ? List.of("Schema validator returned no validation result") : errors;
    }

    /** Builds a deterministic placeholder fingerprint when no tool definition exists. */
    private static String fallbackFingerprint(String toolName) {
        return RunSupport.sha256Hex(
                toolName + "|origin:" + ToolOrigin.local().canonicalKey() + "|{}|NEVER|false|false");
    }

    /** Extracts a bounded sanitized message from an unexpected preflight exception. */
    private static String safeMessage(Throwable error) {
        return RunSupport.safeMessage(error, MAX_ERROR_CHARS);
    }

    /** Redacts and truncates diagnostic strings before entering tool results or intents. */
    private static String safeError(String message) {
        return RunSupport.safeError(message, MAX_ERROR_CHARS);
    }

    /** Immutable per-call preflight identity bundling parameters shared across every intent factory. */
    private record CallCtx(
            RunKey runKey, String batchId, int callIndex, ToolCall call,
            String executionKey, Instant now) {
        private ToolIntent prepared(
                Map<String, Object> arguments, String fingerprint, ReplayPolicy replayPolicy, ToolOrigin origin) {
            return RunCommitSupport.newIntent(
                    runKey, batchId, callIndex, call.id(), call.name(), arguments, fingerprint,
                    replayPolicy, executionKey, ToolIntentState.PREPARED, null, null, null, now, origin);
        }

        private PreparedCall suspended(
                Map<String, Object> arguments, String fingerprint, ReplayPolicy replayPolicy, ToolOrigin origin,
                int ordinal, SuspensionRequest request, Instant expiresAt) {
            ToolIntent intent = prepared(arguments, fingerprint, replayPolicy, origin);
            return new PreparedCall(intent, RunCommitSupport.pendingSuspensionItem(
                    batchId, ordinal, intent.intentId(), request, expiresAt));
        }

        private PreparedCall resolved(
                Map<String, Object> arguments, String fingerprint, ReplayPolicy replayPolicy,
                ToolIntentState state, String message, ToolOrigin origin) {
            ToolIntent intent = RunCommitSupport.newIntent(
                    runKey, batchId, callIndex, call.id(), call.name(), arguments, fingerprint,
                    replayPolicy, executionKey, state, ToolResult.error(message),
                    PREFLIGHT_ACTOR, message, now, origin);
            return new PreparedCall(intent, null);
        }
    }

    /** Mutable per-call preflight accumulator confined to the single preflight pass. */
    private static final class CallState {
        private Map<String, Object> arguments;
        private ToolIntentState terminalState;
        private String terminalMessage;
        private GuardrailDecision.AskApproval askApproval;
        private GuardrailDecision.AskInput askInput;

        private CallState(Map<String, Object> arguments) {
            this.arguments = arguments;
        }
    }

    /** Per-call pair of a frozen intent and an optional suspension item. */
    private record PreparedCall(ToolIntent intent, SuspensionItem suspensionItem) {
    }
}
