/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.agent.delivery.WireHistoryLookup;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Shared pure helpers for durable journal replay hydration, terminal error reconstruction, and
 * non-streaming result validation across {@code ja-protocol} adapters.
 *
 * <p>Centralizes parsing of {@code RunTransitionRules}'s flat terminal payload keys
 * ({@code errorCode}, {@code errorMessage}, {@code reason}) alongside {@link WireHistoryLookup}
 * hydration so all five wire adapters stay consistent on fast-model catch-up and reconnect paths.
 *
 * @author kongweiguang
 */
public final class ProtocolJournalSupport {
    private static final String REDACTED = "[redacted]";
    private static final int MAX_DIAGNOSTIC_CHARS = 1_024;

    private ProtocolJournalSupport() {
    }

    /**
     * Ensures a finalized {@link AgentResult} completed successfully before encoding a synchronous
     * non-streaming protocol body; throws the authoritative {@link JaException} otherwise.
     *
     * @param result finalized run result
     */
    public static void requireCompletedResult(AgentResult<?> result) {
        Objects.requireNonNull(result, "result");
        if (result.state() == RunState.COMPLETED && result.failure() == null) {
            return;
        }
        if (result.failure() != null) {
            throw result.failure();
        }
        String reason = result.terminationReason();
        boolean hasReason = reason != null && !reason.isBlank();
        if (result.state() == RunState.CANCELLED) {
            throw JaException.cancelled(hasReason ? reason : "Run cancelled");
        }
        if (result.state() == RunState.OUTCOME_UNKNOWN) {
            throw JaException.runOutcomeUnknown(hasReason ? reason : "Run outcome unknown");
        }
        throw JaException.internalError(hasReason ? reason : "Run failed", null);
    }

    /**
     * Hydrates the persisted {@link AssistantMessage} referenced by a {@code message.end} journal
     * milestone via {@link WireHistoryLookup#findMessage(String)}.
     *
     * @param journalEvent replayed journal milestone
     * @param historyLookup read-only durable history lookup bound to the stream session
     * @return hydrated assistant message when present and of assistant role
     */
    public static Optional<AssistantMessage> hydrateAssistantMessage(
            JournalEvent journalEvent, WireHistoryLookup historyLookup) {
        if (journalEvent == null || historyLookup == null || journalEvent.entryId() == null) {
            return Optional.empty();
        }
        Optional<Message> message = historyLookup.findMessage(journalEvent.entryId());
        if (message.isPresent() && message.get() instanceof AssistantMessage assistant) {
            return Optional.of(assistant);
        }
        return Optional.empty();
    }

    /**
     * Hydrates the final persisted {@link AssistantMessage} referenced by
     * {@link StoredRun#finalEntryId()}.
     *
     * @param storedRun persisted run metadata, possibly {@code null}
     * @param historyLookup read-only durable history lookup bound to the stream session
     * @return hydrated final assistant message when available
     */
    public static Optional<AssistantMessage> hydrateFinalAssistantMessage(
            StoredRun storedRun, WireHistoryLookup historyLookup) {
        if (storedRun == null || storedRun.finalEntryId() == null || historyLookup == null) {
            return Optional.empty();
        }
        Optional<Message> message = historyLookup.findMessage(storedRun.finalEntryId());
        if (message.isPresent() && message.get() instanceof AssistantMessage assistant) {
            return Optional.of(assistant);
        }
        return Optional.empty();
    }

    /**
     * Reconstructs a typed {@link JaException} from a replayed {@code run.failed} or
     * {@code run.cancelled} journal milestone, reading {@code RunTransitionRules}'s flat keys
     * ({@code errorCode}, {@code errorMessage}, {@code reason}) with fallback to persisted
     * {@link StoredRun} metadata.
     *
     * @param journalEvent replayed terminal failure or cancellation milestone
     * @param historyLookup read-only durable history lookup bound to the stream session
     * @return reconstructed typed failure
     */
    public static JaException reconstructFailure(
            JournalEvent journalEvent, WireHistoryLookup historyLookup) {
        Objects.requireNonNull(journalEvent, "journalEvent");
        boolean cancelled = "run.cancelled".equals(journalEvent.eventType());
        Map<String, Object> payload = journalEvent.payload();

        String errorCode = JsonMaps.getString(payload, "errorCode");
        String errorMessage = JsonMaps.getString(payload, "errorMessage");
        String reason = JsonMaps.getString(payload, "reason");

        if ((isBlank(errorCode) || isBlank(errorMessage)) && historyLookup != null) {
            Optional<StoredRun> storedRun = historyLookup.findRun();
            if (storedRun.isPresent()) {
                if (isBlank(errorCode)) {
                    errorCode = storedRun.get().errorCode();
                }
                if (isBlank(errorMessage)) {
                    errorMessage = storedRun.get().errorMessage();
                }
            }
        }

        JaErrorCode resolvedCode = resolveErrorCode(errorCode, cancelled);
        String resolvedMessage;
        if (!isBlank(errorMessage)) {
            resolvedMessage = errorMessage;
        } else if (!isBlank(reason)) {
            resolvedMessage = reason;
        } else {
            resolvedMessage = cancelled ? "Run cancelled" : "Run failed";
        }
        return JaException.of(resolvedCode, false, null, null, resolvedMessage, null);
    }

    /**
     * Reconstructs a typed {@link JaException} from a {@link StoredRun} when a stream completes
     * in {@link RunState#FAILED} or {@link RunState#CANCELLED} without a prior terminal event.
     *
     * @param state terminal run state
     * @param historyLookup read-only durable history lookup
     * @return reconstructed typed failure
     */
    public static JaException reconstructFailureFromRun(
            RunState state, WireHistoryLookup historyLookup) {
        boolean cancelled = state == RunState.CANCELLED;
        String errorCode = null;
        String errorMessage = null;
        if (historyLookup != null) {
            Optional<StoredRun> storedRun = historyLookup.findRun();
            if (storedRun.isPresent()) {
                errorCode = storedRun.get().errorCode();
                errorMessage = storedRun.get().errorMessage();
            }
        }
        JaErrorCode resolvedCode = resolveErrorCode(errorCode, cancelled);
        String resolvedMessage = !isBlank(errorMessage)
                ? errorMessage
                : (cancelled ? "Run cancelled" : "Run failed");
        return JaException.of(resolvedCode, false, null, null, resolvedMessage, null);
    }

    /**
     * Reconstructs an ambiguous-outcome failure from a replayed {@code run.outcome_unknown}
     * journal event.
     *
     * @param journalEvent replayed {@code run.outcome_unknown} milestone
     * @return typed {@link JaErrorCode#RUN_OUTCOME_UNKNOWN} exception
     */
    public static JaException reconstructOutcomeUnknown(JournalEvent journalEvent) {
        String batchId = journalEvent == null ? null : JsonMaps.getString(journalEvent.payload(), "batchId");
        if (!isBlank(batchId)) {
            return JaException.runOutcomeUnknown("Run outcome unknown for batch " + batchId);
        }
        return JaException.runOutcomeUnknown("Run outcome unknown");
    }

    /**
     * Returns whether a {@code run.suspended} or {@code run.paused} milestone (replayed or live)
     * still matches the persisted run's active waiting state rather than a superseded historical
     * wait.
     *
     * <p>Returns {@code false} when:
     * <ol>
     *   <li>{@link WireHistoryLookup#findRun()} is present and
     *       {@code storedRun.state() != expectedState};</li>
     *   <li>{@link WireHistoryLookup#journalHighWatermark()} is positive, {@code eventCursor} is
     *       positive, and {@code eventCursor < journalHighWatermark()}; or</li>
     *   <li>{@code expectedState == RunState.SUSPENDED}, {@code batchId} is non-blank, and
     *       {@link WireHistoryLookup#findOpenSuspension()} is present with a different batch
     *       id.</li>
     * </ol>
     *
     * <p>Returns {@code true} when {@code lookup} is {@code null} or returns empty snapshots (for
     * example, direct unit tests without a backing store).
     *
     * @param expectedState waiting state represented by the event ({@link RunState#SUSPENDED} or
     *     {@link RunState#PAUSED})
     * @param batchId suspension batch identifier when applicable, possibly {@code null}
     * @param eventCursor journal cursor associated with the event (non-positive if unknown)
     * @param lookup read-only durable history lookup bound to the stream session
     * @return {@code true} when no persisted snapshot contradicts the active wait event
     */
    public static boolean isActiveWaitEvent(
            RunState expectedState,
            String batchId,
            long eventCursor,
            WireHistoryLookup lookup) {
        if (lookup == null) {
            return true;
        }
        Optional<StoredRun> storedRun = lookup.findRun();
        if (storedRun.isPresent() && storedRun.get().state() != expectedState) {
            return false;
        }
        long highWatermark = lookup.journalHighWatermark();
        if (highWatermark > 0L && eventCursor > 0L && eventCursor < highWatermark) {
            return false;
        }
        if (expectedState == RunState.SUSPENDED && !isBlank(batchId)) {
            Optional<SuspensionBatch> openSuspension = lookup.findOpenSuspension();
            if (openSuspension.isPresent() && !batchId.equals(openSuspension.get().batchId())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Hydrates the currently open {@link SuspensionBatch} for a replayed {@code suspension.opened}
     * milestone only when the milestone's {@code batchId} is absent/blank or matches the open
     * batch, preventing an older historical {@code suspension.opened} from hydrating a newer batch.
     *
     * @param journalEvent replayed {@code suspension.opened} journal milestone
     * @param historyLookup read-only durable history lookup bound to the stream session
     * @return matching open suspension batch when present
     */
    public static Optional<SuspensionBatch> hydrateMatchingOpenSuspension(
            JournalEvent journalEvent, WireHistoryLookup historyLookup) {
        if (historyLookup == null) {
            return Optional.empty();
        }
        String expectedBatchId = journalEvent == null
                ? null
                : JsonMaps.getString(journalEvent.payload(), "batchId");
        Optional<SuspensionBatch> open = historyLookup.findOpenSuspension();
        if (open.isPresent()
                && (isBlank(expectedBatchId) || expectedBatchId.equals(open.get().batchId()))) {
            return open;
        }
        return Optional.empty();
    }

    /**
     * Returns whether {@code batch} contains at least one tool-gated suspension item
     * ({@link ApprovalRequest} or {@link ExternalCallRequest}).
     *
     * @param batch open suspension batch, possibly {@code null}
     * @return {@code true} when tool or external-call resolution is pending
     */
    public static boolean hasToolSuspension(SuspensionBatch batch) {
        if (batch == null) {
            return false;
        }
        for (SuspensionItem item : batch.items()) {
            if (item.request() instanceof ApprovalRequest
                    || item.request() instanceof ExternalCallRequest) {
                return true;
            }
        }
        return false;
    }

    /** Resolves a persisted 5-character code or enum name back to {@link JaErrorCode}. */
    public static JaErrorCode resolveErrorCode(String rawCode, boolean cancelled) {
        if (!isBlank(rawCode)) {
            String trimmed = rawCode.trim();
            for (JaErrorCode candidate : JaErrorCode.values()) {
                if (candidate.code().equalsIgnoreCase(trimmed)
                        || candidate.name().equalsIgnoreCase(trimmed)) {
                    return candidate;
                }
            }
        }
        return cancelled ? JaErrorCode.CANCELLED : JaErrorCode.INTERNAL_ERROR;
    }

    /** Parses a journal-encoded {@link Usage} object when present. */
    public static Usage parseUsageObject(Map<String, Object> usage) {
        if (usage == null) {
            return null;
        }
        long input = nonNegativeLong(usage, "inputTokens");
        long output = nonNegativeLong(usage, "outputTokens");
        long cacheRead = nonNegativeLong(usage, "cacheReadTokens");
        long cacheWrite = nonNegativeLong(usage, "cacheWriteTokens");
        long reasoning = nonNegativeLong(usage, "reasoningTokens");
        long total = nonNegativeLong(usage, "totalTokens");
        return new Usage(input, output, cacheRead, cacheWrite, reasoning, total);
    }

    /** Returns whether {@code usage} reports at least one positive token counter. */
    public static boolean isNonZero(Usage usage) {
        return usage != null
                && (usage.inputTokens() > 0L
                        || usage.outputTokens() > 0L
                        || usage.cacheReadTokens() > 0L
                        || usage.cacheWriteTokens() > 0L
                        || usage.reasoningTokens() > 0L
                        || usage.totalTokens() > 0L);
    }

    /** Best-effort parser for persisted string stop reasons without failing stream delivery. */
    public static StopReason tryParseStopReason(String raw) {
        if (isBlank(raw)) {
            return null;
        }
        try {
            return StopReason.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    /**
     * Recursively redacts credential-bearing keys and embedded secret patterns inside a JSON
     * object for safe wire emission.
     *
     * @param raw source JSON object, possibly {@code null}
     * @return sanitized JSON object
     */
    public static Map<String, Object> sanitizeJsonObject(Map<String, Object> raw) {
        return sanitizeMap(raw);
    }

    /**
     * Recursively redacts credential patterns across nested JSON strings, objects, and arrays.
     *
     * @param value source JSON value, possibly {@code null}
     * @return sanitized JSON value
     */
    public static Object sanitizeJsonValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String str) {
            return SensitiveDataSanitizer.sanitize(str);
        }
        if (value instanceof Map<?, ?> obj) {
            return sanitizeMap(obj);
        }
        if (value instanceof Collection<?> arr) {
            if (arr.isEmpty()) {
                return List.of();
            }
            List<Object> sanitized = new ArrayList<>(arr.size());
            for (Object item : arr) {
                sanitized.add(sanitizeJsonValue(item));
            }
            return Collections.unmodifiableList(sanitized);
        }
        return value;
    }

    private static Map<String, Object> sanitizeMap(Map<?, ?> raw) {
        if (raw == null || raw.isEmpty()) {
            return JsonMaps.empty();
        }
        LinkedHashMap<String, Object> sanitized = LinkedHashMap.newLinkedHashMap(raw.size());
        for (Map.Entry<?, ?> entry : raw.entrySet()) {
            String key = String.valueOf(Objects.requireNonNull(entry.getKey(), "JSON object key"));
            if (SensitiveDataSanitizer.isSensitiveKeyName(key)) {
                sanitized.put(key, REDACTED);
            } else {
                sanitized.put(key, sanitizeJsonValue(entry.getValue()));
            }
        }
        return Collections.unmodifiableMap(sanitized);
    }

    /**
     * Redacts credentials and bounds diagnostic text length for safe wire transmission.
     *
     * @param text raw diagnostic string, possibly {@code null}
     * @return bounded sanitized string, never {@code null}
     */
    public static String sanitizeDiagnostic(String text) {
        if (text == null) {
            return "";
        }
        return SensitiveDataSanitizer.sanitizeDiagnostic(text, MAX_DIAGNOSTIC_CHARS);
    }

    /** Reads a non-negative numeric field from a JSON object, defaulting to zero. */
    private static long nonNegativeLong(Map<String, Object> object, String field) {
        Object value = object.get(field);
        if (value instanceof Number number) {
            long parsed = number.longValue();
            return Math.max(0L, parsed);
        }
        return 0L;
    }

    /** Null-safe blank check helper. */
    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
