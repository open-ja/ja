/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.execution.RecoveryValidationResult;
import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.trace.TraceContext;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/**
 * Shared package-private helpers unifying repeated validation, diagnostic sanitization,
 * fence ownership checks, segment publication, attachment materialization, context measurement,
 * and durable-command lookups across {@code io.github.kongweiguang.ja.agent} coordinators.
 *
 * @author kongweiguang
 */
final class SessionCoordinationSupport {
    private SessionCoordinationSupport() {
    }

    /** Sanitizes and bounds a throwable's message for safe logging and error diagnostics. */
    static String safeError(Throwable error) {
        return safeDiagnostic(SessionLifecycleCoordinator.extractMessage(error));
    }

    /** Sanitizes and bounds arbitrary diagnostic text without leaking secrets. */
    static String safeDiagnostic(String text) {
        return SensitiveDataSanitizer.sanitizeDiagnostic(text, AgentSession.MAX_DIAGNOSTIC_CHARS);
    }

    /** Normalizes blank terminal messages to a canonical state-matched fallback string. */
    static String defaultTerminalMessage(RunState state, String message) {
        if (message != null && !message.isBlank()) {
            return message;
        }
        return state == RunState.CANCELLED ? "Run cancelled" : "Run failed";
    }

    /** Rejects blank identifier strings with a consistent invalid-argument exception. */
    static String requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw JaException.invalidArgument(name + " cannot be blank");
        }
        return value;
    }

    /** Ensures {@code runKey} belongs to {@code sessionKey} before mutating session state. */
    static void requireRunBelongsToSession(SessionKey sessionKey, RunKey runKey, String label) {
        Objects.requireNonNull(runKey, "runKey");
        if (!sessionKey.equals(runKey.sessionKey())) {
            throw JaException.invalidArgument(
                    label + " does not belong to session " + sessionKey.sessionId());
        }
    }

    /** Validates a duration argument is strictly positive. */
    static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw JaException.invalidArgument(name + " must be positive");
        }
        return value;
    }

    /** Validates an optional duration argument is strictly positive when supplied. */
    static Duration requirePositiveIfPresent(Duration value, String name) {
        if (value != null && (value.isZero() || value.isNegative())) {
            throw JaException.invalidArgument(name + " must be positive");
        }
        return value;
    }

    /** Validates a duration argument is zero or positive. */
    static Duration requireNonNegative(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative()) {
            throw JaException.invalidArgument(name + " cannot be negative");
        }
        return value;
    }

    /** Builds the canonical rejection exception when the runtime is draining or closing. */
    static JaException notAcceptingWork(String workKind) {
        return JaException.executionRejected(
                "Agent runtime is not accepting " + workKind + " (draining or closing)");
    }

    /** Builds the canonical exception rejecting abort requests on {@code OUTCOME_UNKNOWN} runs. */
    static JaException abortOutcomeUnknownException() {
        return JaException.runOutcomeUnknown(
                "Cannot abort a run in OUTCOME_UNKNOWN; resolve it via "
                        + "resolveUnknownOutcome(TERMINATE_RUN)");
    }

    /** Identifies recovery rejections requiring a registered structured-output contract. */
    static boolean isOutputContractRejection(RecoveryValidationResult.Rejected rejected) {
        return "OUTPUT_CONTRACT_MISSING".equals(rejected.code())
                || "OUTPUT_CONTRACT_MISMATCH".equals(rejected.code());
    }

    /** Returns {@code true} when session or registry shutdown has begun (caller holds stateLock). */
    static boolean isClosingOrClosedLocked(AgentSession session, SessionObserverRegistry state) {
        return state.closingOrClosed || isSessionClosingOrClosed(session);
    }

    /** Returns {@code true} when the session lifecycle has entered closing or closed. */
    static boolean isSessionClosingOrClosed(AgentSession session) {
        return session.lifecycle.isClosing() || session.lifecycle.isClosed();
    }

    /** Returns {@code true} when {@code fence} is non-expired and owned by a different instance. */
    static boolean isForeignLiveFence(ExecutionFence fence, String instanceId, Instant now) {
        return fence != null
                && !instanceId.equals(fence.ownerId())
                && !fence.isExpiredAt(now);
    }

    /** Checks whether at least one unconsumed durable {@code RESUME} command exists for {@code runKey}. */
    static boolean hasPendingResume(AgentSession session, RunKey runKey) {
        return !session.deps.runStore()
                .pollPendingCommands(runKey, RunCommandKind.RESUME, 1)
                .isEmpty();
    }

    /** Computes capped exponential backoff in milliseconds for bounded retry loops. */
    static long backoffDelayMillis(long baseMillis, long maxMillis, int attempt) {
        int shift = Math.min(Math.max(attempt, 0), 5);
        return Math.min(maxMillis, baseMillis << shift);
    }

    /** Finds the committed journal cursor for the first event matching {@code eventType}. */
    static Long findEventCursor(List<JournalEvent> appendedEvents, String eventType) {
        if (appendedEvents == null || appendedEvents.isEmpty()) {
            return null;
        }
        for (JournalEvent appended : appendedEvents) {
            if (eventType.equals(appended.eventType())) {
                return appended.cursor();
            }
        }
        return null;
    }

    /** Builds a terminal non-completed {@link AgentResult} preserving exact accounting metadata. */
    static AgentResult<Object> failureResult(
            RunKey runKey,
            RunState terminalState,
            RunAccounting accounting,
            JaException failure,
            String reason) {
        RunAccounting effective = accounting != null ? accounting : RunAccounting.ZERO;
        return new AgentResult<>(
                runKey,
                terminalState,
                null,
                null,
                effective.consumedUsage(),
                effective,
                effective.turnCount(),
                effective.activeDuration(),
                failure,
                reason);
    }

    /**
     * Publishes a segment under {@code stateLock} and dispatches it on the shared executor,
     * settling the handle for shutdown when admission raced with closing.
     */
    static boolean publishAndDispatchSegment(
            AgentSession session,
            SessionObserverRegistry state,
            DefaultAgentRun<?> run,
            ExecutionFence fence,
            SessionLifecycle.SessionPermit permit,
            ExecutionAdmission.AdmissionPermit runPermit,
            TraceContext traceContext,
            boolean registerObserver) {
        run.fence(fence);
        run.registerObservers();
        ExecutionSegment segment = new ExecutionSegment(
                run, fence, permit, runPermit, traceContext);
        boolean published;
        synchronized (state.stateLock) {
            published = state.tryPublishRunSegmentLocked(run, segment, permit, registerObserver);
        }
        if (!published) {
            SessionLifecycleCoordinator.settleUnpublishedRunForShutdown(run);
            return false;
        }
        session.resumeCoordinator.dispatchSegment(run, segment);
        return true;
    }

    /** Materializes one persisted attachment payload scoped to {@code sessionKey}. */
    static AttachmentContent loadStoredAttachment(
            SessionStore store,
            SessionKey sessionKey,
            AttachmentRef reference,
            boolean verifyMetadata) {
        StoredAttachment stored = store
                .findAttachment(sessionKey, reference.attachmentId())
                .orElseThrow(() -> JaException.protocolError(
                        "Stored attachment is missing: " + reference.attachmentId()));
        if (verifyMetadata && !stored.reference().equals(reference)) {
            throw JaException.protocolError(
                    "Stored attachment metadata mismatch: " + reference.attachmentId());
        }
        String base64 = Base64.getEncoder().encodeToString(stored.content());
        return switch (reference.modality()) {
            case IMAGE -> new ImageContent(base64, reference.mimeType());
            case PDF, TEXT_DOCUMENT ->
                    new DocumentContent(base64, reference.mimeType(), reference.fileName());
            default -> throw JaException.protocolError(
                    "Unsupported persisted attachment modality: " + reference.modality());
        };
    }

    /** Measures active context usage consistently across compaction and read-only diagnostics. */
    static ContextMeasurement measureContextUsage(
            AgentSession session,
            SessionReadView readView,
            ResolvedRunProfile operationProfile) {
        RunProfile profile = operationProfile.definition();
        RunProfileSnapshot snapshot = operationProfile.snapshot();
        String systemPrompt = session.profileSupport.effectiveSystemPrompt(profile);
        List<PromptSection> promptSections =
                session.profileSupport.resolvePromptSections(profile);
        List<ToolDefinition> tools = session.deps.toolCatalogSupplier().get().tools().stream()
                .filter(snapshot::permits)
                .map(AgentTool::definition)
                .toList();
        ContextUsage usage = session.contextManager.measure(
                readView,
                operationProfile.effectiveContextPolicy(),
                snapshot.defaultModel(),
                systemPrompt,
                promptSections,
                tools,
                0L,
                null);
        return new ContextMeasurement(usage, systemPrompt, promptSections, tools);
    }

    /** Result of measuring a session's active context alongside its rendered framing inputs. */
    record ContextMeasurement(
            ContextUsage usage,
            String systemPrompt,
            List<PromptSection> promptSections,
            List<ToolDefinition> tools) {
        ContextMeasurement {
            promptSections = List.copyOf(promptSections);
            tools = List.copyOf(tools);
        }
    }
}
