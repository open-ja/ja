/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store;

import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Unassigned milestone event submitted inside a {@link RunCommit} or {@link StartRunCommand}.
 *
 * <p>Cursors and timestamps are assigned atomically inside the store transaction so concurrent
 * writers never guess sequence numbers before acquiring row locks. Transient streaming delta and
 * live-only event types are rejected at construction so in-memory, JSONL, and JDBC stores enforce
 * the same milestone-only journal invariant.
 *
 * @author kongweiguang
 * @param eventType stable milestone event type name
 * @param entryId optional session entry reference associated with this milestone
 * @param payload redacted milestone metadata JSON
 */
public record JournalEventDraft(
        String eventType,
        String entryId,
        Map<String, Object> payload) {
    private static final Set<String> FORBIDDEN_STREAMING_EVENTS = Set.of(
            "delta",
            "token_delta",
            "token.delta",
            "text_delta",
            "text.delta",
            "thinking_delta",
            "thinking.delta",
            "message_delta",
            "message.delta",
            "tool.execution_update",
            "sub_run.event_forwarded");

    /** Validates required event metadata, rejects blank optional entry IDs, and blocks transient streaming events. */
    public JournalEventDraft {
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("eventType cannot be blank");
        }
        rejectStreamingEvent(eventType);
        if (entryId != null && entryId.isBlank()) {
            throw new IllegalArgumentException("entryId cannot be blank");
        }
        payload = JsonMaps.copyObject(Objects.requireNonNull(payload, "payload"));
    }

    /** Rejects transient streaming delta and live-only event types so only durable milestones are journaled. */
    private static void rejectStreamingEvent(String eventType) {
        String normalized = eventType.toLowerCase(Locale.ROOT);
        for (String forbidden : FORBIDDEN_STREAMING_EVENTS) {
            if (normalized.equals(forbidden)
                    || normalized.endsWith("." + forbidden)
                    || normalized.endsWith("_" + forbidden)) {
                throw JaException.invalidArgument(
                        "Streaming or transient live event must not be persisted to journal: "
                                + eventType);
            }
        }
    }
}
