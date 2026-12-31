/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.transition;

import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import java.util.List;
import java.util.Objects;

/**
 * Shared tool-batch closure validator used by every store implementation before committing
 * original-order {@code tool-result} or cancellation entries.
 *
 * <p>Inspects persisted message JSON directly so attachment references never require binary
 * materialization. Every frozen {@link ToolIntent} must be closed in original order with matching
 * call identity and name, and rejected, cancelled, failed, or cancellation entries must carry
 * {@code isError=true}.
 *
 * @author kongweiguang
 */
public final class BatchClosureValidator {
    private BatchClosureValidator() {
    }

    /** Verifies that completion tool-result entries close every frozen intent in original order. */
    public static void validateCompletion(
            String batchId, List<ToolIntent> intents, List<SessionEntry> toolResultEntries) {
        validateBatch(batchId, intents, toolResultEntries, false);
    }

    /** Verifies that cancellation entries close every frozen intent in original order as error results. */
    public static void validateCancellation(
            String batchId, List<ToolIntent> intents, List<SessionEntry> cancellationEntries) {
        validateBatch(batchId, intents, cancellationEntries, true);
    }

    private static void validateBatch(
            String batchId, List<ToolIntent> intents, List<SessionEntry> rawEntries, boolean cancellation) {
        Objects.requireNonNull(batchId, "batchId");
        String countLabel = cancellation ? "Cancellation result" : "Tool result";
        String entryLabel = cancellation ? "cancellation" : "tool result";
        List<ToolIntent> frozenIntents = requireNonNullList(
                intents, "Intents are required for batch " + batchId, "Intents cannot contain null for batch " + batchId);
        List<SessionEntry> entries = requireNonNullList(
                rawEntries, entryLabel + " entries are required", entryLabel + " entries cannot contain null");
        if (entries.size() != frozenIntents.size()) {
            throw JaException.invalidArgument(
                    countLabel + " count " + entries.size() + " does not match intent count "
                            + frozenIntents.size() + " for batch " + batchId);
        }
        for (int index = 0; index < frozenIntents.size(); index++) {
            ToolIntent intent = frozenIntents.get(index);
            if (!cancellation && !intent.state().isTerminal()) {
                throw JaException.invalidArgument(
                        "Intent " + intent.intentId() + " is not terminal (" + intent.state()
                                + ") when closing batch " + batchId);
            }
            ToolResultFacts facts = toolResultFacts(entries.get(index), index, batchId);
            requireCallIdentity(intent, facts, batchId, cancellation ? "cancellation result" : "tool result");
            if (cancellation) {
                if (!facts.isError()) {
                    throw JaException.invalidArgument(
                            "Cancellation result for call " + intent.toolCallId()
                                    + " must record isError=true in batch " + batchId);
                }
            } else if ((intent.state() == ToolIntentState.REJECTED
                    || intent.state() == ToolIntentState.CANCELLED
                    || intent.state() == ToolIntentState.FAILED) && !facts.isError()) {
                throw JaException.invalidArgument(
                        "Intent " + intent.intentId() + " state " + intent.state()
                                + " requires an error tool result in batch " + batchId);
            }
        }
    }

    private static <T> List<T> requireNonNullList(List<T> items, String nullMessage, String elementMessage) {
        if (items == null) {
            throw JaException.invalidArgument(nullMessage);
        }
        for (T item : items) {
            if (item == null) {
                throw JaException.invalidArgument(elementMessage);
            }
        }
        return List.copyOf(items);
    }

    /** Extracts minimal tool-result metadata from persisted JSON without loading attachments. */
    private static ToolResultFacts toolResultFacts(SessionEntry entry, int index, String batchId) {
        String prefix = "Entry at index " + index + " of batch " + batchId + " must ";
        if (entry.type() != EntryType.MESSAGE) {
            throw JaException.invalidArgument(prefix + "be a MESSAGE entry");
        }
        if (!(entry.payload() instanceof JsonObject payload)) {
            throw JaException.invalidArgument(prefix + "contain a JSON object message payload");
        }
        if (!(payload.get("type") instanceof JsonString typeString) || !"tool-result".equals(typeString.value())) {
            throw JaException.invalidArgument(prefix + "encode a tool-result message");
        }
        String toolCallId = stringField(payload, "toolCallId", prefix);
        String toolName = stringField(payload, "toolName", prefix);
        if (!(payload.get("isError") instanceof JsonBoolean booleanValue)) {
            throw JaException.invalidArgument(prefix + "encode a boolean isError field");
        }
        return new ToolResultFacts(toolCallId, toolName, booleanValue.value());
    }

    private static String stringField(JsonObject payload, String field, String prefix) {
        if (!(payload.get(field) instanceof JsonString string) || string.value().isBlank()) {
            throw JaException.invalidArgument(prefix + "encode a non-blank " + field + " field");
        }
        return string.value();
    }

    private static void requireCallIdentity(
            ToolIntent intent, ToolResultFacts facts, String batchId, String label) {
        if (!intent.toolCallId().equals(facts.toolCallId())) {
            throw JaException.invalidArgument(
                    "Out-of-order or mismatched " + label + " toolCallId at index " + intent.callIndex()
                            + " for batch " + batchId + ": expected '" + intent.toolCallId() + "'");
        }
        if (!intent.toolName().equals(facts.toolName())) {
            throw JaException.invalidArgument(
                    "Mismatched " + label + " toolName for call '" + intent.toolCallId() + "' in batch " + batchId);
        }
    }

    private record ToolResultFacts(String toolCallId, String toolName, boolean isError) {
    }
}
