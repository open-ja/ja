/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying {@link StoreWireHistoryLookup} caches active and compacted tree entries
 * lazily to avoid O(M x N) store scans while still refreshing on cache miss for newly appended
 * entries.
 *
 * @author kongweiguang
 */
class StoreWireHistoryLookupTest {
    private static final Instant BASE_TIME = Instant.parse("2026-01-01T00:00:00Z");

    /**
     * Verifies active-entry lookups read {@code readActive} once, compacted lookups fall back to
     * {@code readTree} once and cache all tree entries, and newly appended entries refresh on miss.
     */
    @Test
    void cachesActiveAndTreeEntriesAndRefreshesOnMissForAppendedEntries() {
        SessionKey sessionKey = new SessionKey("t", "u", "s-wire-cache");
        RunKey runKey = RunKey.of(sessionKey, "run-wire-cache");

        SessionEntry e1 = SessionEntry.message(
                "e1", sessionKey.sessionId(), null, 1L, UserMessage.text("turn-1"), BASE_TIME);
        SessionEntry e2 = SessionEntry.message(
                "e2", sessionKey.sessionId(), "e1", 2L, UserMessage.text("turn-2"), BASE_TIME);
        CompactionPayload compaction = new CompactionPayload("e2", "summary", 100L, 20L, null);
        SessionEntry cmp = SessionEntry.compaction(
                "cmp-1", sessionKey.sessionId(), "e2", 3L, compaction, BASE_TIME);
        SessionEntry e3 = SessionEntry.message(
                "e3", sessionKey.sessionId(), "cmp-1", 4L, UserMessage.text("turn-3"), BASE_TIME);
        SessionEntry e4 = SessionEntry.message(
                "e4", sessionKey.sessionId(), "e3", 5L, UserMessage.text("turn-4"), BASE_TIME);

        List<SessionEntry> allEntries = new ArrayList<>(List.of(e1, e2, cmp, e3, e4));
        List<SessionEntry> activeEntries = new ArrayList<>(List.of(e3, e4));
        AtomicReference<String> tipRef = new AtomicReference<>("e4");
        AtomicInteger readActiveCalls = new AtomicInteger();
        AtomicInteger readTreeCalls = new AtomicInteger();
        AtomicLong highWatermark = new AtomicLong(0L);

        InMemoryAgentStore backing = new InMemoryAgentStore();
        AgentStore countingStore = (AgentStore) Proxy.newProxyInstance(
                AgentStore.class.getClassLoader(),
                new Class<?>[] {AgentStore.class},
                (proxy, method, args) -> {
                    if ("highWatermark".equals(method.getName())) {
                        return highWatermark.get();
                    }
                    if ("readActive".equals(method.getName())) {
                        readActiveCalls.incrementAndGet();
                        SessionSnapshot snap = new SessionSnapshot(
                                sessionKey,
                                allEntries.size(),
                                tipRef.get(),
                                null,
                                null,
                                Map.of(),
                                BASE_TIME,
                                BASE_TIME,
                                null);
                        return new SessionReadView(
                                snap, compaction, List.copyOf(activeEntries), allEntries.size());
                    }
                    if ("readTree".equals(method.getName())) {
                        readTreeCalls.incrementAndGet();
                        SessionSnapshot snap = new SessionSnapshot(
                                sessionKey,
                                allEntries.size(),
                                tipRef.get(),
                                null,
                                null,
                                Map.of(),
                                BASE_TIME,
                                BASE_TIME,
                                null);
                        return new SessionTree(snap, List.copyOf(allEntries));
                    }
                    return method.invoke(backing, args);
                });

        WireHistoryLookup lookup = StoreWireHistoryLookup.create(runKey, countingStore, countingStore);

        // 1. Multiple active-slice lookups execute readActive once and readTree zero times.
        assertEquals("turn-3", messageText(lookup.findMessage("e3")));
        assertEquals("turn-4", messageText(lookup.findMessage("e4")));
        assertEquals("turn-3", messageText(lookup.findMessage("e3")));
        assertEquals(1, readActiveCalls.get());
        assertEquals(0, readTreeCalls.get());

        // 2. First pre-compaction miss falls back to readTree once and caches all tree entries.
        assertEquals("turn-1", messageText(lookup.findMessage("e1")));
        assertEquals(2, readActiveCalls.get());
        assertEquals(1, readTreeCalls.get());

        // Subsequent pre-compaction and non-message lookups hit cache with zero extra store reads.
        assertEquals("turn-2", messageText(lookup.findMessage("e2")));
        assertTrue(lookup.findMessage("cmp-1").isEmpty());
        assertEquals(2, readActiveCalls.get());
        assertEquals(1, readTreeCalls.get());

        // 3. Newly appended live entry refreshes via readActive on cache miss, then stays cached.
        SessionEntry e5 = SessionEntry.message(
                "e5", sessionKey.sessionId(), "e4", 6L, UserMessage.text("turn-5"), BASE_TIME);
        allEntries.add(e5);
        activeEntries.add(e5);
        tipRef.set("e5");

        assertEquals("turn-5", messageText(lookup.findMessage("e5")));
        assertEquals(3, readActiveCalls.get());
        assertEquals(1, readTreeCalls.get());
        assertEquals("turn-5", messageText(lookup.findMessage("e5")));
        assertEquals(3, readActiveCalls.get());
        assertEquals(1, readTreeCalls.get());

        // 4. Null, blank, and missing entry ids return empty cleanly.
        assertTrue(lookup.findMessage(null).isEmpty());
        assertTrue(lookup.findMessage("   ").isEmpty());
        assertTrue(lookup.findMessage("does-not-exist").isEmpty());

        // 5. Journal high watermark delegates live to the backing journal while empty reports -1L.
        assertEquals(-1L, WireHistoryLookup.empty().journalHighWatermark());
        assertEquals(0L, lookup.journalHighWatermark());
        highWatermark.set(7L);
        assertEquals(7L, lookup.journalHighWatermark());
    }

    /** Extracts text from an expected {@link UserMessage} lookup result. */
    private static String messageText(Optional<Message> message) {
        assertTrue(message.isPresent());
        UserMessage userMessage = (UserMessage) message.get();
        return ((TextContent) userMessage.content().getFirst()).text();
    }
}
