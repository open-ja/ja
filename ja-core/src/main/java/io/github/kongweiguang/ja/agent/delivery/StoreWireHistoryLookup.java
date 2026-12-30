/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.store.RunEventJournal;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.SuspensionStore;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.model.Message;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Store-backed {@link WireHistoryLookup} bridging {@link EventDelivery}'s journal and execution
 * store without exposing mutable storage ports to protocol adapters.
 *
 * <p>Lazily caches immutable {@link SessionEntry} records per subscription so multi-turn journal
 * replays perform O(N) session reads instead of O(M x N) scans while still refreshing on cache
 * miss for compacted history or newly appended live entries.
 *
 * @author kongweiguang
 */
final class StoreWireHistoryLookup implements WireHistoryLookup {
    private final RunKey runKey;
    private final RunEventJournal journal;
    private final SessionStore sessionStore;
    private final Supplier<Optional<StoredRun>> runLookup;
    private final Supplier<Optional<SuspensionBatch>> suspensionLookup;
    private final ConcurrentHashMap<String, SessionEntry> entryCache = new ConcurrentHashMap<>();

    private StoreWireHistoryLookup(
            RunKey runKey,
            RunEventJournal journal,
            SessionStore sessionStore,
            Supplier<Optional<StoredRun>> runLookup,
            Supplier<Optional<SuspensionBatch>> suspensionLookup) {
        this.runKey = runKey;
        this.journal = journal;
        this.sessionStore = sessionStore;
        this.runLookup = runLookup;
        this.suspensionLookup = suspensionLookup;
    }

    /** Creates a live lookup scoped to {@code runKey} over the available storage ports. */
    static WireHistoryLookup create(
            RunKey runKey, RunEventJournal journal, RunExecutionStore runStore) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(journal, "journal");
        SessionStore sessionStore = resolveSessionStore(runStore, journal);
        SuspensionStore suspensionStore = resolveSuspensionStore(runStore, journal);
        Supplier<Optional<StoredRun>> runLookup = runStore != null
                ? () -> runStore.findRun(runKey)
                : () -> journal.snapshot(runKey);
        Supplier<Optional<SuspensionBatch>> suspensionLookup = suspensionStore == null
                ? Optional::empty
                : () -> suspensionStore.findOpen(runKey);
        return new StoreWireHistoryLookup(
                runKey, journal, sessionStore, runLookup, suspensionLookup);
    }

    @Override
    public Optional<Message> findMessage(String entryId) {
        if (entryId == null || entryId.isBlank() || sessionStore == null) {
            return Optional.empty();
        }
        SessionEntry cached = entryCache.get(entryId);
        if (cached != null) {
            return decodeMessage(cached);
        }
        return lookupAndCacheMessage(entryId);
    }

    @Override
    public Optional<StoredRun> findRun() {
        return runLookup.get();
    }

    @Override
    public Optional<SuspensionBatch> findOpenSuspension() {
        return suspensionLookup.get();
    }

    @Override
    public long journalHighWatermark() {
        try {
            return journal.highWatermark(runKey);
        } catch (RuntimeException ignored) {
            return -1L;
        }
    }

    /** Resolves an optional {@link SessionStore} from {@code runStore} or {@code journal}. */
    private static SessionStore resolveSessionStore(
            RunExecutionStore runStore, RunEventJournal journal) {
        if (runStore instanceof SessionStore store) {
            return store;
        }
        if (journal instanceof SessionStore store) {
            return store;
        }
        return null;
    }

    /** Resolves an optional {@link SuspensionStore} from {@code runStore} or {@code journal}. */
    private static SuspensionStore resolveSuspensionStore(
            RunExecutionStore runStore, RunEventJournal journal) {
        if (runStore instanceof SuspensionStore store) {
            return store;
        }
        if (journal instanceof SuspensionStore store) {
            return store;
        }
        return null;
    }

    /** Populates the entry cache from the active slice first and falls back to the full tree on miss. */
    private Optional<Message> lookupAndCacheMessage(String entryId) {
        try {
            SessionReadView active = sessionStore.readActive(runKey.sessionKey());
            for (SessionEntry entry : active.activeEntries()) {
                entryCache.putIfAbsent(entry.id(), entry);
            }
            SessionEntry fromActive = entryCache.get(entryId);
            if (fromActive != null) {
                return decodeMessage(fromActive);
            }
            SessionTree tree = sessionStore.readTree(runKey.sessionKey());
            for (SessionEntry entry : tree.allEntries()) {
                entryCache.putIfAbsent(entry.id(), entry);
            }
            SessionEntry fromTree = entryCache.get(entryId);
            return fromTree == null ? Optional.empty() : decodeMessage(fromTree);
        } catch (RuntimeException ignored) {
            return Optional.empty();
        }
    }

    /** Decodes a message entry without triggering externalized attachment blob I/O. */
    private static Optional<Message> decodeMessage(SessionEntry entry) {
        if (entry.type() != EntryType.MESSAGE) {
            return Optional.empty();
        }
        return Optional.of(MessageCodec.fromJsonWithoutAttachments(entry.payload()));
    }
}
