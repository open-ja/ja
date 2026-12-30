/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable per-connection handshake context passed to {@link WireEventTranslator#open} when a
 * streaming subscription starts.
 *
 * <p>Carries run identity, authoritative live stream epoch, client reconnect cursor, an immutable
 * defensive snapshot of optional translator attributes, and a read-only {@link WireHistoryLookup}
 * for replay hydration.
 *
 * @author kongweiguang
 * @param runKey tenant-scoped run observed by this subscription
 * @param streamEpoch non-negative authoritative epoch owned by the delivery engine
 * @param initialCursor caller reconnect cursor normalized to {@link DeliveryCursor#START} when null
 * @param attributes immutable attribute map supplying optional protocol metadata
 * @param historyLookup read-only lookup for hydrating durable messages, runs, and suspensions
 */
public record WireSessionContext(
        RunKey runKey,
        long streamEpoch,
        DeliveryCursor initialCursor,
        Map<String, Object> attributes,
        WireHistoryLookup historyLookup) {

    /** Validates required coordinates and freezes optional attributes defensively. */
    public WireSessionContext {
        Objects.requireNonNull(runKey, "runKey");
        if (streamEpoch < 0L) {
            throw JaException.invalidArgument("streamEpoch cannot be negative");
        }
        initialCursor = initialCursor == null ? DeliveryCursor.START : initialCursor;
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        historyLookup = historyLookup == null ? WireHistoryLookup.empty() : historyLookup;
    }

    /** Creates a session context with no custom attributes and an empty history lookup. */
    public WireSessionContext(RunKey runKey, long streamEpoch, DeliveryCursor initialCursor) {
        this(runKey, streamEpoch, initialCursor, Map.of(), WireHistoryLookup.empty());
    }
}
