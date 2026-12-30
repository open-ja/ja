/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.model.Message;
import java.util.Optional;

/**
 * Read-only lookup port exposed through {@link WireSessionContext} so wire protocol adapters can
 * hydrate durable messages, run snapshots, and open suspension batches during journal replay.
 *
 * @author kongweiguang
 */
public interface WireHistoryLookup {
    /** Returns the shared stateless lookup that always resolves empty optionals. */
    static WireHistoryLookup empty() {
        return Empty.INSTANCE;
    }

    /** Resolves one persisted session message entry by identity without loading blob attachments. */
    Optional<Message> findMessage(String entryId);

    /** Resolves the authoritative durable run snapshot for the subscribed run, if present. */
    Optional<StoredRun> findRun();

    /** Resolves the currently open ({@code OPEN} or {@code READY}) suspension batch, if any. */
    Optional<SuspensionBatch> findOpenSuspension();

    /**
     * Returns the current durable journal high watermark for the subscribed run, or {@code -1L}
     * when unknown or unavailable (for example on {@link #empty()}).
     *
     * <p>Durable store-backed implementations expose the authoritative journal high watermark so
     * wire protocol translators can distinguish historical wait milestones during replay from
     * active wait boundaries.
     */
    default long journalHighWatermark() {
        return -1L;
    }

    /** Shared stateless empty implementation. */
    enum Empty implements WireHistoryLookup {
        INSTANCE;

        @Override
        public Optional<Message> findMessage(String entryId) {
            return Optional.empty();
        }

        @Override
        public Optional<StoredRun> findRun() {
            return Optional.empty();
        }

        @Override
        public Optional<SuspensionBatch> findOpenSuspension() {
            return Optional.empty();
        }
    }
}
