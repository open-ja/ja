/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.agui;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable parsed representation of an AG-UI 1.0 {@code RunAgentInput} payload.
 *
 * <p>Preserves full conversation messages, declared client tools, UI context entries, shared state,
 * forwarded properties, and HITL {@code resume} decisions so callers can route either a new run via
 * {@link AgUiRequestConverter} or a suspension submission for an interrupted run.
 *
 * @author kongweiguang
 * @param threadId optional AG-UI thread identifier mapped to a Ja session
 * @param runId optional AG-UI run identifier used as an idempotency operation key when present
 * @param messages immutable ordered list of inbound AG-UI messages
 * @param tools immutable list of raw AG-UI client tool declarations
 * @param context immutable list of structured application context items
 * @param state optional shared agent state snapshot
 * @param forwardedProps optional forwarded protocol properties object
 * @param resume immutable list of structured interrupt resume entries for HITL continuation
 */
public record AgUiRunInput(
        String threadId,
        String runId,
        List<AgUiMessage> messages,
        List<Map<String, Object>> tools,
        List<ContextItem> context,
        Object state,
        Map<String, Object> forwardedProps,
        List<ResumeEntry> resume) {

    /** Normalizes optional text identifiers and defensively freezes all collections. */
    public AgUiRunInput {
        threadId = normalizeOptional(threadId);
        runId = normalizeOptional(runId);
        messages = List.copyOf(messages == null ? List.of() : messages);
        tools = freezeObjects(tools);
        context = List.copyOf(context == null ? List.of() : context);
        state = JsonMaps.copyValue(state);
        forwardedProps = forwardedProps == null ? JsonMaps.empty() : JsonMaps.copyObject(forwardedProps);
        resume = List.copyOf(resume == null ? List.of() : resume);
    }

    /** Returns whether this request carries one or more HITL interrupt resume entries. */
    public boolean hasResumeEntries() {
        return !resume.isEmpty();
    }

    /**
     * One message entry inside an AG-UI {@code RunAgentInput.messages} array.
     *
     * @author kongweiguang
     * @param id optional message identifier
     * @param role required message role (for example {@code user}, {@code assistant}, {@code tool})
     * @param name optional sender or tool name
     * @param content optional string or array content payload
     * @param toolCalls immutable list of raw tool-call objects on assistant messages
     * @param toolCallId optional referenced tool-call id on tool result messages
     * @param error optional error text on failed tool messages
     */
    public record AgUiMessage(
            String id,
            String role,
            String name,
            Object content,
            List<Map<String, Object>> toolCalls,
            String toolCallId,
            String error) {

        /** Validates the required role and freezes optional tool-call snapshots. */
        public AgUiMessage {
            id = normalizeOptional(id);
            Objects.requireNonNull(role, "role");
            if (role.isBlank()) {
                throw JaException.invalidArgument("role cannot be blank");
            }
            name = normalizeOptional(name);
            content = JsonMaps.copyValue(content);
            toolCalls = freezeObjects(toolCalls);
            toolCallId = normalizeOptional(toolCallId);
            error = normalizeOptional(error);
        }
    }

    /**
     * One structured UI context item supplied alongside an AG-UI run request.
     *
     * @author kongweiguang
     * @param description human-readable explanation of what the context represents
     * @param value serialized context value
     */
    public record ContextItem(String description, String value) {

        /** Validates non-null description and value strings. */
        public ContextItem {
            Objects.requireNonNull(description, "description");
            Objects.requireNonNull(value, "value");
        }
    }

    /**
     * One structured interrupt resolution submitted by an AG-UI client to resume a suspended run.
     *
     * @author kongweiguang
     * @param interruptId composite {@code <batchId>:<itemId>} or standalone interrupt identifier
     * @param status caller-supplied resolution status (for example {@code approved} or {@code rejected})
     * @param payload optional structured resolution payload
     */
    public record ResumeEntry(String interruptId, String status, Object payload) {

        /** Validates non-blank interrupt identifier and normalizes optional status text. */
        public ResumeEntry {
            Objects.requireNonNull(interruptId, "interruptId");
            if (interruptId.isBlank()) {
                throw JaException.invalidArgument("interruptId cannot be blank");
            }
            status = normalizeOptional(status);
            payload = JsonMaps.copyValue(payload);
        }

        /**
         * Extracts the Ja suspension batch identifier when {@code interruptId} follows the
         * {@code <batchId>:<itemId>} convention emitted by {@code AgUiStreamSession}.
         *
         * @return batch identifier, or {@code null} when no delimiter is present
         */
        public String batchId() {
            int separator = interruptId.indexOf(':');
            if (separator <= 0) {
                return null;
            }
            return interruptId.substring(0, separator);
        }

        /**
         * Extracts the Ja suspension item identifier from {@code interruptId}.
         *
         * @return item identifier portion after {@code ':'}, or the full {@code interruptId}
         */
        public String itemId() {
            int separator = interruptId.indexOf(':');
            if (separator <= 0 || separator + 1 >= interruptId.length()) {
                return interruptId;
            }
            return interruptId.substring(separator + 1);
        }
    }

    /** Defensively freezes a list of JSON object maps so nested mutations cannot escape. */
    private static List<Map<String, Object>> freezeObjects(List<Map<String, Object>> items) {
        if (items == null || items.isEmpty()) {
            return List.of();
        }
        return items.stream().map(JsonMaps::copyObject).toList();
    }

    /** Normalizes blank optional text fields to {@code null} without altering meaningful values. */
    private static String normalizeOptional(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return value;
    }
}
