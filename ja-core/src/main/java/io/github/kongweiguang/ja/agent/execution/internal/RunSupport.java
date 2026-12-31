/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.output.OutputStrategyMode;
import io.github.kongweiguang.ja.agent.output.ToolFallbackStrategy;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchTool;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared authorization, intent-safety, output-strategy, timer, and diagnostic helpers used across
 * the six {@link RunEngine} execution phases.
 *
 * <p>Keeping these stateless checks in one package-private collaborator prevents subtle drift
 * between phases (for example, between preflight authorization and post-resume tool dispatch).
 *
 * @author kongweiguang
 */
final class RunSupport {
    private static final Logger LOGGER = LoggerFactory.getLogger(RunSupport.class);
    static final int MAX_DIAGNOSTIC_CHARS = 1_024;
    /**
     * Shared daemon scheduler used solely for lightweight non-blocking deadline and TTFT
     * cancellation triggers so trickle-streaming SSE responses cannot bypass run time budgets.
     */
    private static final ScheduledExecutorService DEADLINE_SCHEDULER = createDeadlineScheduler();

    private RunSupport() {
    }

    /** Creates the shared daemon timer scheduler with cancel-policy cleanup to prevent retention. */
    private static ScheduledExecutorService createDeadlineScheduler() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(
                1, Thread.ofPlatform().daemon(true).name("ja-run-deadline-", 0L).factory());
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    /**
     * Checks whether a run remains eligible for local bounded reacquisition after lease activation
     * failed, because stores return {@code FENCE_LOST} for both ordinary expiry and peer takeover.
     */
    static boolean isRecoverableAfterLeaseActivationFailure(
            RunEngine.Dependencies deps, RunKey runKey, ExecutionFence initialFence) {
        try {
            Optional<StoredRun> freshOpt = deps.runExecutionStore().findRun(runKey);
            if (freshOpt.isEmpty()) {
                return false;
            }
            StoredRun fresh = freshOpt.get();
            if (fresh.state() != RunState.ACCEPTED
                    && fresh.state() != RunState.RUNNING
                    && fresh.state() != RunState.CANCEL_REQUESTED) {
                return false;
            }
            return fresh.fence() == null
                    || fresh.fence().isExpiredAt(deps.clock().instant())
                    || Objects.equals(fresh.fence().ownerId(), initialFence.ownerId());
        } catch (RuntimeException ignored) {
            return true;
        }
    }

    /** Returns a retryable resolver failure as a pause signal, preserving other failures. */
    static RuntimeException profileResolutionError(JaException error) {
        return error.isRetryable()
                ? new RunSegmentContext.TransientProfileResolutionException(error)
                : error;
    }

    /** Resolves the exact pinned definition and current active constraints for a new segment. */
    static ResolvedRunProfile resolveInitialProfile(
            RunEngine.Dependencies deps, RunEngine.RunHandle handle, RunProfileSnapshot snapshot) {
        ResolvedRunProfile bound = handle.resolvedProfile();
        RunProfile definition = bound != null && Objects.equals(bound.snapshot(), snapshot)
                ? bound.definition()
                : null;
        if (deps.profileResolver() != null) {
            Optional<RunProfile> pinned;
            try {
                pinned = deps.profileResolver().resolveForRecovery(
                        handle.runKey().sessionKey(),
                        snapshot.profileId(),
                        snapshot.version(),
                        snapshot.fingerprint());
            } catch (JaException error) {
                throw profileResolutionError(error);
            }
            if (pinned.isEmpty()) {
                throw JaException.executionRejected(
                        "Pinned run profile '" + snapshot.profileId() + "' version '"
                                + snapshot.version() + "' is missing or revoked");
            }
            definition = pinned.get();
            if (!RunFingerprints.matches(definition, snapshot)) {
                throw JaException.executionRejected(
                        "Pinned run profile fingerprint does not match the frozen snapshot");
            }
            RunProfile active = resolveActiveProfile(deps, handle.runKey(), snapshot);
            return ResolvedRunProfile.from(
                    definition,
                    snapshot,
                    deps.approvalPolicy(),
                    deps.contextPolicy(),
                    deps.maxTurns(),
                    deps.profileCeiling(),
                    active);
        }
        if (definition != null) {
            return ResolvedRunProfile.from(
                    definition,
                    snapshot,
                    deps.approvalPolicy(),
                    deps.contextPolicy(),
                    deps.maxTurns(),
                    deps.profileCeiling());
        }
        return ResolvedRunProfile.fromSnapshot(
                snapshot,
                deps.approvalPolicy(),
                deps.contextPolicy(),
                deps.maxTurns(),
                deps.profileCeiling());
    }

    /** Resolves current active authorization, failing closed on absence or permanent errors. */
    static RunProfile resolveActiveProfile(
            RunEngine.Dependencies deps, RunKey runKey, RunProfileSnapshot snapshot) {
        Optional<RunProfile> active;
        try {
            active = deps.profileResolver().resolve(runKey.sessionKey(), snapshot.profileId());
        } catch (JaException error) {
            throw profileResolutionError(error);
        }
        return active.orElseThrow(() -> JaException.executionRejected(
                "Active run profile '" + snapshot.profileId() + "' is missing or revoked"));
    }

    /** Recomputes effective approval policy from the base layers after an active-profile change. */
    static RunProfile refreshActiveAuthorization(
            RunEngine.Dependencies deps, RunSegmentContext segment) {
        RunProfile active = resolveActiveProfile(deps, segment.runKey, segment.checkpoint.profile());
        segment.resolvedProfile = ResolvedRunProfile.from(
                segment.resolvedProfile.definition(),
                segment.checkpoint.profile(),
                deps.approvalPolicy(),
                deps.contextPolicy(),
                deps.maxTurns(),
                deps.profileCeiling(),
                active);
        return active;
    }

    /** Checks a candidate against the frozen snapshot, current ceiling, and active profile. */
    static void verifyModelAuthorization(
            RunEngine.Dependencies deps, RunSegmentContext segment, ModelRef candidate) {
        ProfileCeiling ceiling = deps.profileCeiling();
        if (!segment.checkpoint.profile().isModelAllowed(candidate)
                || !ceiling.permitsModel(candidate)) {
            throw JaException.executionRejected(
                    "Model '" + candidate.model() + "' is no longer authorized for this run");
        }
        if (deps.profileResolver() != null) {
            RunProfile active = refreshActiveAuthorization(deps, segment);
            if (!active.isModelAllowed(candidate)) {
                throw JaException.executionRejected(
                        "Model '" + candidate.model() + "' was revoked by the active profile");
            }
        }
    }

    /** Returns whether the given tool identity matches the built-in local {@code tool_search} tool. */
    static boolean isBuiltInToolSearch(boolean toolSearchEnabled, String toolName, ToolOrigin origin) {
        return toolSearchEnabled
                && ToolSearchTool.TOOL_NAME.equals(toolName)
                && origin instanceof ToolOrigin.Local;
    }

    /** Returns whether {@code tool} is the built-in local {@code tool_search} tool when enabled. */
    static boolean isBuiltInToolSearch(boolean toolSearchEnabled, AgentTool tool) {
        return tool != null
                && isBuiltInToolSearch(toolSearchEnabled, tool.definition().name(), tool.origin());
    }

    /** Returns whether {@code tool} is the built-in local {@code tool_search} tool for {@code deps}. */
    static boolean isBuiltInToolSearch(RunEngine.Dependencies deps, AgentTool tool) {
        return isBuiltInToolSearch(deps.toolSearchOptions().enabled(), tool);
    }

    /** Returns whether {@code intent} targets the built-in local {@code tool_search} tool for {@code deps}. */
    static boolean isBuiltInToolSearch(RunEngine.Dependencies deps, ToolIntent intent) {
        return intent != null
                && isBuiltInToolSearch(
                        deps.toolSearchOptions().enabled(), intent.toolName(), intent.origin());
    }

    /** Checks tool name and authoritative origin against frozen, ceiling, and active scopes. */
    static void verifyToolAuthorization(
            RunEngine.Dependencies deps, RunSegmentContext segment, AgentTool tool) {
        String toolName = tool.definition().name();
        if (!segment.checkpoint.profile().permits(tool)
                || !deps.profileCeiling().permits(toolName, tool.origin())) {
            throw JaException.executionRejected(
                    "Tool '" + toolName + "' or its origin is no longer authorized for this run");
        }
        if (deps.profileResolver() != null) {
            RunProfile active = refreshActiveAuthorization(deps, segment);
            if (!active.permits(tool)) {
                throw JaException.executionRejected(
                        "Tool '" + toolName + "' or its origin was revoked by the active profile");
            }
        }
    }

    /** Verifies every still-executable intent against the frozen, ceiling, and active scopes. */
    static void verifyIntentAuthorizations(
            RunEngine.Dependencies deps,
            RunSegmentContext segment,
            List<ToolIntent> intents,
            ToolCatalog toolCatalog) {
        for (ToolIntent intent : intents) {
            if (intent.state().isTerminal() || intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                continue;
            }
            AgentTool tool = toolCatalog.find(intent.toolName()).orElse(null);
            if (tool != null) {
                verifyToolAuthorization(deps, segment, tool);
            }
        }
    }

    /** Re-clamps the frozen turn cap against current runtime and ceiling limits. */
    static int effectiveMaxTurns(RunEngine.Dependencies deps, RunSegmentContext segment) {
        int effective = Math.min(segment.resolvedProfile.effectiveMaxTurns(), deps.maxTurns());
        if (deps.profileCeiling().maxTurns() != null) {
            effective = Math.min(effective, deps.profileCeiling().maxTurns());
        }
        return effective;
    }

    /**
     * Returns whether the active checkpoint batch still contains any {@code OUTCOME_UNKNOWN} or
     * non-safe {@code RUNNING} intent that forbids normal terminal closure.
     */
    static boolean hasUnresolvedNonSafeRunningOrUnknownIntent(
            RunEngine.Dependencies deps, RunSegmentContext segment) {
        String batchId = segment.checkpoint.batchId();
        if (batchId == null) {
            return false;
        }
        List<ToolIntent> intents;
        try {
            intents = deps.runExecutionStore().findIntents(segment.runKey, batchId);
        } catch (RuntimeException lookupError) {
            LOGGER.warn(
                    "Failed to inspect active batch '{}' intents for run {}; preserving checkpoint: {}",
                    batchId,
                    segment.runKey.runId(),
                    safeError(lookupError.getMessage()));
            return true;
        }
        ToolCatalog toolCatalog = null;
        for (ToolIntent intent : intents) {
            if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                return true;
            }
            if (intent.state() == ToolIntentState.RUNNING) {
                if (toolCatalog == null) {
                    try {
                        toolCatalog = segment.ensureTurnCatalog().toolCatalog();
                    } catch (RuntimeException catalogError) {
                        LOGGER.warn(
                                "Failed to inspect tool catalog for run {}; preserving checkpoint: {}",
                                segment.runKey.runId(),
                                safeError(catalogError.getMessage()));
                        return true;
                    }
                }
                if (!isSafeToCloseInFlightIntent(
                        deps,
                        segment,
                        intent,
                        toolCatalog,
                        segment.resolvedProfile.effectiveApprovalPolicy())) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Checks whether an in-flight {@code RUNNING} intent may be closed without manual
     * reconciliation. Requires both the frozen intent policy and the registered live tool policy
     * to be {@link ReplayPolicy#SAFE} with an unchanged tool fingerprint.
     */
    static boolean isSafeToCloseInFlightIntent(
            RunEngine.Dependencies deps,
            RunSegmentContext segment,
            ToolIntent intent,
            ToolCatalog toolCatalog,
            ApprovalPolicy effectiveApprovalPolicy) {
        if (intent.state() != ToolIntentState.RUNNING || intent.replayPolicy() != ReplayPolicy.SAFE) {
            return false;
        }
        AgentTool tool = toolCatalog.find(intent.toolName()).orElse(null);
        if (tool == null) {
            return false;
        }
        if (!isBuiltInToolSearch(deps, tool)) {
            try {
                // Revocation during cancellation is also a fail-closed boundary; a formerly SAFE
                // tool must not be closed as though its side-effect outcome were still known.
                verifyToolAuthorization(deps, segment, tool);
            } catch (JaException revoked) {
                return false;
            }
        }
        String currentFingerprint =
                ToolBatchPreflight.computeToolFingerprint(tool, effectiveApprovalPolicy);
        return Objects.equals(intent.origin(), tool.origin())
                && intent.canSafeReplay(tool.flags().replayPolicy(), currentFingerprint, true);
    }

    /** Returns true when every tool call targets the reserved structured-output submission tool. */
    static boolean allSyntheticStructuredOutputCalls(AssistantMessage assistant) {
        List<ToolCall> calls = assistant.toolCalls();
        if (calls.isEmpty()) {
            return false;
        }
        for (ToolCall call : calls) {
            if (!ToolFallbackStrategy.isSyntheticTool(call.name())) {
                return false;
            }
        }
        return true;
    }

    /** Reuses the persisted effective mode; legacy checkpoints still select from runtime inputs. */
    static OutputStrategyMode selectEffectiveOutputStrategy(
            RunEngine.Dependencies deps,
            RunSegmentContext segment,
            ModelRef model,
            OutputContract<?> contract) {
        OutputStrategyMode checkpointed = segment.checkpoint.output().effectiveStrategy();
        if (checkpointed != null) {
            return checkpointed;
        }
        if (segment.nativeFallbackUsed) {
            return OutputStrategyMode.TOOL_FALLBACK;
        }
        ModelProvider provider = deps.providerRegistry().resolve(model);
        ModelCapabilities caps = provider.capabilities(model).intersect(model.capabilities());
        return deps.structuredOutputCoordinator()
                .selectStrategy(contract, caps, hasVisibleBusinessTools(segment))
                .mode();
    }

    /** Checks whether synthetic structured-output tool handling is active for this response. */
    static boolean isToolFallbackStrategyActive(
            RunEngine.Dependencies deps,
            RunSegmentContext segment,
            ModelRef model,
            OutputContract<?> contract) {
        return selectEffectiveOutputStrategy(deps, segment, model, contract)
                == OutputStrategyMode.TOOL_FALLBACK;
    }

    /**
     * Checks whether any business tool is visible to the model for this turn.
     *
     * <p>Uses the planned request or frozen checkpoint tool set before consulting the live catalog,
     * so recovery preserves the visibility decision made when the request was dispatched.
     */
    static boolean hasVisibleBusinessTools(RunSegmentContext segment) {
        if (segment.currentPlannedRequest != null) {
            return !segment.currentPlannedRequest.executableTools().isEmpty();
        }
        Set<String> checkpointTools = segment.checkpoint.turn().executableTools();
        if (checkpointTools != null) {
            return !checkpointTools.isEmpty();
        }
        RunProfileSnapshot profile = segment.checkpoint.profile();
        for (AgentTool tool : segment.ensureTurnCatalog().toolCatalog().tools()) {
            if (profile.permits(tool)) {
                return true;
            }
        }
        return false;
    }

    /** Schedules an active cancellation timer for the stricter of deadline or maxActiveDuration. */
    static AutoCloseable scheduleBudgetDeadlineTimer(
            RunSegmentContext segment,
            CancellationTokenSource target,
            AtomicBoolean deadlineExceeded) {
        Optional<Duration> remainingOpt =
                segment.budgetTracker.remainingBudgetDuration(segment.currentActiveDuration());
        if (remainingOpt.isEmpty()) {
            return () -> {
                // No active budget deadline configured.
            };
        }
        Duration remaining = remainingOpt.get();
        if (remaining.isZero() || remaining.isNegative()) {
            deadlineExceeded.set(true);
            target.cancel("Run budget deadline exceeded");
            throw JaException.budgetExceeded("Run budget deadline exceeded before outbound call");
        }
        long delayNanos = timeoutNanos(remaining);
        ScheduledFuture<?> future = DEADLINE_SCHEDULER.schedule(() -> {
            deadlineExceeded.set(true);
            target.cancel("Run budget deadline exceeded");
        }, delayNanos, TimeUnit.NANOSECONDS);
        return () -> future.cancel(false);
    }

    /** Schedules an optional TTFT cancellation timer satisfied only by actual streamed output. */
    static AutoCloseable scheduleTtftTimer(
            Duration ttftTimeout,
            CancellationTokenSource target,
            AtomicBoolean firstOutputSeen,
            AtomicBoolean ttftExceeded) {
        if (ttftTimeout == null) {
            return () -> {
                // TTFT timeout not configured.
            };
        }
        long delayNanos = Math.max(1L, ttftTimeout.toNanos());
        ScheduledFuture<?> future = DEADLINE_SCHEDULER.schedule(() -> {
            if (!firstOutputSeen.get()) {
                ttftExceeded.set(true);
                target.cancel("Model call exceeded TTFT timeout of " + ttftTimeout);
            }
        }, delayNanos, TimeUnit.NANOSECONDS);
        return () -> future.cancel(false);
    }

    /** Links a parent run cancellation token to the segment-local token source. */
    static AutoCloseable linkCancellation(CancellationToken parent, CancellationTokenSource child) {
        if (parent == null) {
            return () -> {
                // No parent cancellation token to unlink.
            };
        }
        return parent.onCancel(() -> child.cancel(defaultReason(parent.reason(), "Operation aborted")));
    }

    /** Returns whether the current segment fence is lost or already expired at the runtime clock. */
    static boolean isFenceLostOrExpired(RunEngine.Dependencies deps, RunSegmentContext segment) {
        return segment.lease.isFenceLost()
                || segment.lease.currentFence().isExpiredAt(deps.clock().instant());
    }

    /** Unwraps asynchronous completion wrappers to expose the root failure cause. */
    static Throwable unwrap(Throwable rawError) {
        Throwable error = rawError;
        while ((error instanceof CompletionException || error instanceof ExecutionException)
                && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    /** Normalizes arbitrary throwables into a typed {@link JaException}. */
    static JaException toJaException(Throwable rawError, boolean cancelled) {
        Throwable error = unwrap(rawError);
        if (error instanceof JaException jaError) {
            return jaError;
        }
        if (cancelled || error instanceof CancellationException) {
            return JaException.cancelled(defaultReason(error.getMessage(), "Operation aborted"), error);
        }
        if (error instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return JaException.cancelled("Interrupted during run execution", error);
        }
        return JaException.internalError(safeError(error.getMessage()), error);
    }

    /** Converts a positive timeout to nanoseconds without overflowing for effectively unbounded caps. */
    static long timeoutNanos(Duration timeout) {
        try {
            return Math.max(1L, timeout.toNanos());
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /** Measures elapsed duration on the monotonic clock. */
    static Duration elapsedSince(long startNanos) {
        return Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
    }

    /** Redacts and bounds diagnostic strings before logging or persisting. */
    static String safeError(String message) {
        String raw = message == null || message.isBlank() ? "Unexpected error" : message;
        return SensitiveDataSanitizer.sanitizeDiagnostic(raw, MAX_DIAGNOSTIC_CHARS);
    }

    /** Redacts and bounds diagnostic text using the caller-specified character cap. */
    static String safeError(String message, int maxChars) {
        return SensitiveDataSanitizer.sanitizeDiagnostic(message, maxChars);
    }

    /** Extracts a bounded sanitized message from an unwrapped throwable. */
    static String safeMessage(Throwable error, int maxChars) {
        Throwable unwrapped = unwrap(error);
        String message = unwrapped.getMessage() == null || unwrapped.getMessage().isBlank()
                ? unwrapped.getClass().getSimpleName()
                : unwrapped.getMessage();
        return safeError(message, maxChars);
    }

    /** Computes a lowercase hexadecimal SHA-256 digest over UTF-8 text. */
    static String sha256Hex(String material) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(material.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw JaException.internalError("SHA-256 is unavailable", error);
        }
    }

    /** Returns {@code value} when non-blank, otherwise {@code fallback}. */
    static String defaultReason(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }

    /** Closes optional handles without masking the active execution result. */
    static void closeQuietly(AutoCloseable closeable, String label) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception error) {
            LOGGER.warn("Failed to close {}: {}", label, safeError(error.getMessage()));
        }
    }

    /**
     * Checks for pending durable {@code PAUSE} commands at a safe phase boundary. When present,
     * commits {@link RunCommit.PauseRun} to atomically transition the run to
     * {@link RunState#PAUSED}, release the lease fence, and consume the triggering {@code PAUSE}
     * commands inside a single durable commit, then emits {@link AgentEvent.RunPaused} and parks
     * the segment cleanly.
     *
     * @return {@code true} when the segment paused and must return immediately
     */
    static boolean pauseIfRequested(RunEngine.Dependencies deps, RunSegmentContext segment) {
        if (segment.isCancelled() || segment.lease.isFenceLost() || segment.run.state() != RunState.RUNNING) {
            return false;
        }
        List<RunCommand> pauses = deps.runExecutionStore()
                .pollPendingCommands(segment.runKey, RunCommandKind.PAUSE, 16);
        if (pauses.isEmpty()) {
            return false;
        }
        List<String> commandIds = pauses.stream().map(RunCommand::commandId).toList();
        RunCommand last = pauses.getLast();
        String actor = last.actor() == null || last.actor().isBlank() ? "session" : last.actor();
        String reason = last.reason() == null ? "" : safeError(last.reason());
        Instant pausedAt = deps.clock().instant();
        RunCheckpoint pauseCheckpoint = advanceCheckpoint(
                segment, segment.checkpoint.phase(), segment.checkpoint.batchId());
        JournalEventDraft pauseDraft = RunCommitSupport.milestoneDraft(
                RunTransitionRules.EVENT_RUN_PAUSED,
                null,
                JsonObject.builder()
                        .put("actor", actor)
                        .put("reason", reason)
                        .put("pausedAt", pausedAt.toString())
                        .build());
        // Pass commandIds into PauseRun so the PAUSED transition and command consumption commit
        // atomically in one DB transaction or one JSONL run-commit record across all stores.
        CommitResult committed = segment.commit(new RunCommit.PauseRun(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                commandIds,
                pauseCheckpoint,
                List.of(pauseDraft)));
        segment.handle.emit(
                new AgentEvent.RunPaused(segment.runKey, actor, reason, pausedAt),
                RunCommitSupport.cursorForEvent(committed, RunTransitionRules.EVENT_RUN_PAUSED));
        segment.handle.transitionState(RunState.PAUSED);
        segment.finished = true;
        return true;
    }

    /** Derives a deterministic bounded batch id for a follow-up {@code EXTERNAL_CALL} suspension. */
    static String externalBatchId(String batchId) {
        String candidate = batchId + ":ext";
        if (candidate.length() <= 128) {
            return candidate;
        }
        return "ext-" + sha256Hex(batchId).substring(0, 32);
    }

    /** Builds a checkpoint advancing phase without mutating conversation entries. */
    static RunCheckpoint advanceCheckpoint(
            RunSegmentContext segment,
            ExecutionPhase targetPhase,
            String batchId) {
        return RunCommitSupport.nextCheckpoint(
                segment,
                targetPhase,
                segment.session.tipEntryId(),
                batchId,
                segment.budgetTracker.snapshot(segment.currentActiveDuration()));
    }
}
