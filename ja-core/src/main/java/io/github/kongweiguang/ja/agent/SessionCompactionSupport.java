/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionRequest;
import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.context.CompactionTrigger;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.governance.BudgetTracker;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provides manual compaction fingerprinting, metadata encoding, deadline arithmetic, accounting snapshots, and attempt finalization helpers.
 *
 * @author kongweiguang
 */
final class SessionCompactionSupport {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionCompactionSupport.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates compaction support bound to {@code session} and shared registry {@code state}. */
    SessionCompactionSupport(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /** Computes a stable request fingerprint over caller compaction semantics for replay checks. */
    static String compactionRequestFingerprint(CompactionRequest request) {
        String instructions = request.customInstructions() == null ? "" : request.customInstructions();
        return SessionRunStarter.sha256Hex((request.trigger().name() + "|" + instructions).getBytes(StandardCharsets.UTF_8));
    }

    /** Encodes the canonical durable metadata JSON persisted on manual compaction runs. */
    static JsonObject encodeManualCompactionMetadata(
            CompactionTrigger trigger, String status, String reason, boolean deadlineExceeded) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("kind", AgentSession.MANUAL_COMPACTION_KIND)
                .put("trigger", trigger.name())
                .put("status", status);
        if (reason == null || reason.isBlank()) {
            builder.putNull("reason");
        } else {
            builder.put("reason", SensitiveDataSanitizer.sanitizeDiagnostic(reason, AgentSession.MAX_DIAGNOSTIC_CHARS));
        }
        builder.put("deadlineExceeded", deadlineExceeded);
        return builder.build();
    }

    /** Returns {@code true} only when {@code json} bears the canonical manual compaction marker. */
    static boolean isManualCompactionMetadata(JsonObject json) {
        return json != null && AgentSession.MANUAL_COMPACTION_KIND.equals(optionalJsonString(json, "kind"));
    }

    /** Reads an optional string field without failing on unexpected JSON value types. */
    static String optionalJsonString(JsonObject json, String field) {
        JsonValue value = json.get(field);
        return value instanceof JsonString string ? string.value() : null;
    }

    /** Reads an optional boolean field without failing on unexpected JSON value types. */
    static boolean optionalJsonBoolean(JsonObject json, String field) {
        JsonValue value = json.get(field);
        return value instanceof JsonBoolean bool && bool.value();
    }

    /** Converts a duration to nanoseconds without overflowing {@code long}. */
    static long safeToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Computes the single absolute deadline governing a manual compaction attempt by picking the
     * earlier of {@link RunBudget#deadline()} and {@code startedAt + maxActiveDuration()}.
     */
    static Instant computeAbsoluteDeadline(RunBudget budget, Instant startedAt) {
        if (budget == null) {
            return null;
        }
        Instant deadline = budget.deadline();
        Instant activeLimit = null;
        if (budget.maxActiveDuration() != null) {
            try {
                activeLimit = startedAt.plus(budget.maxActiveDuration());
            } catch (ArithmeticException | java.time.DateTimeException overflow) {
                activeLimit = null;
            }
        }
        if (deadline == null) {
            return activeLimit;
        }
        if (activeLimit == null) {
            return deadline;
        }
        return activeLimit.isBefore(deadline) ? activeLimit : deadline;
    }

    /** Returns remaining duration until {@code absoluteDeadline}, or {@code null} when uncapped. */
    static Duration remainingDuration(Instant absoluteDeadline, Instant now) {
        return absoluteDeadline == null ? null : Duration.between(now, absoluteDeadline);
    }

    /** Fails fast with {@code BUDGET_EXCEEDED} when {@code absoluteDeadline} has elapsed. */
    static void checkCompactionDeadline(Instant absoluteDeadline, Instant now) {
        if (absoluteDeadline != null && !absoluteDeadline.isAfter(now)) {
            throw JaException.budgetExceeded("Manual compaction exceeded budget deadline");
        }
    }

    /** Creates the standard {@code C0409} error thrown when shutdown interrupts active compaction. */
    static JaException compactionShutdownOutcomeUnknown(Throwable cause) {
        return JaException.runAdmissionOutcomeUnknown(
                "Runtime shut down during manual compaction; recover or query durable state",
                cause);
    }

    /**
     * Snapshots budget accounting for a manual compaction exit, flagging unknown usage whenever an
     * unclosed reservation or deadline interruption prevented exact settlement.
     */
    static RunAccounting snapshotCompactionAccounting(
            BudgetTracker budgetTracker,
            Duration elapsed,
            int modelCallsBefore,
            boolean deadlineFired) {
        RunAccounting accounting = budgetTracker.snapshot(elapsed);
        if (accounting.reservedUsage().totalTokens() > 0L) {
            return accounting.withUnknownUsage();
        }
        if (deadlineFired
                && !accounting.unknownUsagePresent()
                && accounting.modelCalls() == modelCallsBefore
                && accounting.consumedUsage().totalTokens() == 0L) {
            return accounting.withUnknownUsage();
        }
        return accounting;
    }

    /** Finalizes a manual compaction run while attaching any secondary finish failure as suppressed. */
    void finishManualCompactionSuppressingSecondary(
            CommitResult started,
            RunCheckpoint startCheckpoint,
            CompactionRequest request,
            CompactionPayload payload,
            CompactionOutcome outcome,
            RunAccounting accounting,
            boolean deadlineExceeded,
            ExecutionFence activeFence,
            Throwable primaryError) {
        try {
            finishManualCompactionAttempt(
                    started,
                    startCheckpoint,
                    request,
                    payload,
                    outcome,
                    accounting,
                    deadlineExceeded,
                    activeFence);
        } catch (SessionConflictException conflict) {
            conflict.addSuppressed(primaryError);
            throw JaException.runAdmissionOutcomeUnknown(
                    "Manual compaction lease lost before finalization commit; reconcile before retrying",
                    conflict);
        } catch (RuntimeException finishError) {
            primaryError.addSuppressed(finishError);
        }
    }

    /**
     * Finalizes a previously reserved manual compaction run. Only applied compactions append a
     * {@link SessionEntry#compaction} boundary inside {@link RunCommit.FinishRun}; every other
     * exit path commits an empty batch with exact accounting and canonical metadata.
     */
    void finishManualCompactionAttempt(
            CommitResult started,
            RunCheckpoint startCheckpoint,
            CompactionRequest request,
            CompactionPayload payload,
            CompactionOutcome outcome,
            RunAccounting accounting,
            boolean deadlineExceeded,
            ExecutionFence activeFence) {
        RunAccounting effectiveAccounting = accounting == null ? RunAccounting.ZERO : accounting;
        StoredRun active = started.run();
        RunKey compactionRunKey = active.key();
        SessionSnapshot currentSession = started.session();
        ExecutionFence effectiveFence = activeFence != null ? activeFence : active.fence();
        Instant finishTime = session.deps.clock().instant();
        boolean applied = payload != null;
        EntryBatch entryBatch;
        String compactionEntryId;
        if (applied) {
            compactionEntryId = UUID.randomUUID().toString();
            SessionEntry entry = SessionEntry.compaction(
                    compactionEntryId,
                    session.sessionId(),
                    currentSession.tipEntryId(),
                    Math.addExact(currentSession.version(), 1L),
                    payload,
                    finishTime);
            entryBatch = EntryBatch.single(entry);
        } else {
            compactionEntryId = null;
            entryBatch = EntryBatch.of(List.of());
        }
        CompactionStatus effectiveStatus = deadlineExceeded
                ? CompactionStatus.FAILED
                : outcome.status();
        RunState terminalState;
        String errorCode = null;
        String errorMessage = null;
        String metadataReason;
        if (deadlineExceeded) {
            terminalState = RunState.FAILED;
            errorCode = JaErrorCode.BUDGET_EXCEEDED.code();
            errorMessage = "Manual compaction exceeded budget deadline";
            metadataReason = errorMessage;
        } else if (effectiveStatus == CompactionStatus.FAILED) {
            terminalState = RunState.FAILED;
            errorCode = JaErrorCode.INTERNAL_ERROR.code();
            errorMessage = outcome.reason() == null
                    ? "Manual compaction failed"
                    : SensitiveDataSanitizer.sanitizeDiagnostic(outcome.reason(), AgentSession.MAX_DIAGNOSTIC_CHARS);
            metadataReason = errorMessage;
        } else if (effectiveStatus == CompactionStatus.CANCELLED) {
            terminalState = RunState.CANCELLED;
            errorCode = JaErrorCode.CANCELLED.code();
            errorMessage = outcome.reason() == null
                    ? "Manual compaction cancelled"
                    : SensitiveDataSanitizer.sanitizeDiagnostic(outcome.reason(), AgentSession.MAX_DIAGNOSTIC_CHARS);
            metadataReason = errorMessage;
        } else {
            terminalState = RunState.COMPLETED;
            metadataReason = outcome.reason();
        }
        if (terminalState == RunState.CANCELLED
                && !active.state().canTransitionTo(RunState.CANCELLED)) {
            RunCheckpoint cancelCp = SessionAbortCoordinator.buildTransitionCheckpoint(
                    compactionRunKey,
                    active,
                    startCheckpoint,
                    currentSession.tipEntryId(),
                    ExecutionPhase.FINALIZE_RUN);
            active = session.deps.runStore().commit(new RunCommit.AdvancePhase(
                    compactionRunKey,
                    active.revision(),
                    currentSession.tipEntryId(),
                    effectiveFence,
                    ExecutionPhase.FINALIZE_RUN,
                    RunState.CANCEL_REQUESTED,
                    cancelCp,
                    List.of(), List.of())).run();
        }
        JsonObject terminalMeta = encodeManualCompactionMetadata(
                request.trigger(), effectiveStatus.name(), metadataReason, deadlineExceeded);
        JsonObject.Builder eventPayload = JsonObject.builder()
                .put("trigger", request.trigger().name())
                .put("status", effectiveStatus.name());
        if (metadataReason != null && !metadataReason.isBlank()) {
            eventPayload.put(
                    "reason",
                    SensitiveDataSanitizer.sanitizeDiagnostic(metadataReason, AgentSession.MAX_DIAGNOSTIC_CHARS));
        }
        if (deadlineExceeded) {
            eventPayload.put("deadlineExceeded", true);
        }
        Instant completedAt = session.deps.clock().instant();
        StoredRun terminal = new StoredRun(
                compactionRunKey,
                terminalState,
                ExecutionPhase.FINALIZE_RUN,
                Math.addExact(active.revision(), 1L),
                null,
                compactionEntryId,
                compactionEntryId,
                active.profile(),
                effectiveAccounting,
                null,
                null,
                null,
                null,
                0,
                errorCode,
                errorMessage,
                terminalMeta,
                active.createdAt(),
                completedAt,
                completedAt);
        session.deps.runStore().commit(new RunCommit.FinishRun(
                compactionRunKey,
                active.revision(),
                currentSession.tipEntryId(),
                effectiveFence,
                entryBatch,
                terminal,
                errorCode,
                errorMessage,
                terminalMeta,
                List.of(new JournalEventDraft(
                        "context.compaction_ended",
                        compactionEntryId,
                        eventPayload.build()))));
        recordCompactionEndedSafely(active, request, payload, outcome, effectiveStatus);
    }

    /** Reports manual compaction outcome metrics with non-null tags without failing finalization. */
    void recordCompactionEndedSafely(
            StoredRun active,
            CompactionRequest request,
            CompactionPayload payload,
            CompactionOutcome outcome,
            CompactionStatus effectiveStatus) {
        try {
            String provider = active.profile().defaultModel().provider();
            if (provider == null || provider.isBlank()) {
                provider = "unknown";
            }
            String trigger = request.trigger() != null ? request.trigger().name() : "UNKNOWN";
            String status = effectiveStatus != null ? effectiveStatus.name() : "UNKNOWN";
            String summarySource = payload != null
                    && payload.details() != null
                    && payload.details().strategy() != null
                    && !payload.details().strategy().isBlank()
                    ? payload.details().strategy()
                    : "none";
            long tokensSaved = payload != null
                    ? Math.max(0L, payload.tokensBefore() - payload.tokensAfter())
                    : 0L;
            long durationMs = outcome != null && outcome.duration() != null
                    ? Math.max(0L, outcome.duration().toMillis())
                    : 0L;
            Usage usage = outcome != null && outcome.summaryUsage() != null
                    ? outcome.summaryUsage()
                    : Usage.ZERO;
            session.deps.operationalMetrics().recordCompactionEnded(
                    provider,
                    trigger,
                    status,
                    summarySource,
                    tokensSaved,
                    durationMs,
                    Math.max(0L, usage.inputTokens()),
                    Math.max(0L, usage.outputTokens()));
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Operational metrics compaction hook failed for session {}: {}",
                    session.sessionId(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
        }
    }
}
