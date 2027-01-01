/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.wal;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.memory.SessionState;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Minimal persistence and WAL locking SPI backing {@link StateMachineAgentStore}.
 *
 * <p>Implementations own only locking/transactions, WAL line storage, attachment persistence, and
 * lightweight session indexing. All Ja 1.0 state-machine transitions, fencing rules, idempotency
 * checks, cursor ordering, and retention safeguards execute once inside
 * {@link StateMachineAgentStore} and {@link SessionState}.
 *
 * <p><strong>Lock-ordering contract for {@link #withChildAdmissionLock}:</strong> implementations
 * that scan sibling sessions via {@link #withSessionLockReadOnly} inside
 * {@code countActiveChildren} must ensure {@code withChildAdmissionLock} does not hold a session
 * lock stripe that conflicts with reading another session (for example, JSONL uses a dedicated
 * {@code child-admission.lock} disjoint from its session stripe pool, and in-memory uses striped
 * admission locks while {@code withSessionLockReadOnly} avoids acquiring them).
 *
 * @author kongweiguang
 */
public interface SessionWalRepository {
    /** Returns the clock used for timestamps, lease expiry, and retention checks. */
    Clock clock();

    /**
     * Returns {@code true} when this repository stores serialized WAL lines.
     *
     * <p>In-memory repositories override this to {@code false} so {@link StateMachineAgentStore}
     * skips all {@code SessionStoreJson} encoding on mutations that never touch a WAL log.
     */
    default boolean persistsWalLines() {
        return true;
    }

    /**
     * Acquires an exclusive session lock or ACID transaction for {@code key} and invokes
     * {@code action} with a handle bound to that session.
     */
    <T> T withSessionLock(SessionKey key, Function<SessionHandle, T> action);

    /**
     * Attempts to acquire an exclusive session lock without blocking on row locks held by peer
     * nodes (for example via {@code SELECT ... FOR UPDATE SKIP LOCKED}).
     *
     * <p>Returns {@link Optional#empty()} when the row lock is currently contended so recovery
     * workers immediately move on to other candidates.
     */
    default <T> Optional<T> tryWithSessionLock(SessionKey key, Function<SessionHandle, T> action) {
        return Optional.ofNullable(withSessionLock(key, action));
    }

    /**
     * Executes a read-only session operation under snapshot isolation or a lightweight read lock.
     *
     * <p>Defaults to {@link #withSessionLock(SessionKey, Function)}; backends such as memory and
     * JDBC may override this to avoid write-lock contention or set read-only isolation before
     * disabling auto-commit.
     */
    default <T> T withSessionLockReadOnly(SessionKey key, Function<SessionHandle, T> action) {
        return withSessionLock(key, action);
    }

    /**
     * Acquires deterministic cross-session coordination for child admission so concurrent
     * parent/child admissions serialize without deadlocks.
     *
     * <p>Handles passed to {@code action} must be usable together with read-only sibling scans
     * performed by {@link StateMachineAgentStore} to count active children.
     */
    <T> T withChildAdmissionLock(
            SessionKey parentKey,
            SessionKey childKey,
            BiFunction<SessionHandle, SessionHandle, T> action);

    /**
     * Acquires the backend's admission/retention guard covering {@code key}, used by
     * {@code requestCancel} and parent-referencing {@code start} calls to serialize with
     * {@code purgeArchivedSessionsBefore}.
     *
     * <p>Defaults to invoking {@code action} directly when cross-session serialization is handled
     * elsewhere.
     */
    default <T> T withAdmissionGuard(SessionKey key, Supplier<T> action) {
        return action.get();
    }

    /**
     * Captures a backend-specific epoch token before scanning retention purge candidates so
     * {@link #withRetentionPurgeGuard} can skip redundant child rescans when no concurrent
     * child-referencing run was inserted since the scan.
     */
    default Object captureAdmissionSnapshot() {
        return null;
    }

    /**
     * Runs a retention-purge check and delete under the backend's admission guard, passing
     * {@code true} to {@code action} when protected children must be re-verified under the guard
     * (always {@code true} by default for multi-process and SQL stores).
     */
    default <T> T withRetentionPurgeGuard(
            SessionKey candidateKey, Object scanSnapshot, Function<Boolean, T> action) {
        return withAdmissionGuard(candidateKey, () -> action.apply(Boolean.TRUE));
    }

    /** Loads one stored attachment payload scoped by session and attachment identity. */
    Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId);

    /**
     * Returns lightweight index entries for all persisted sessions so cross-session queries and
     * summaries can pre-filter without loading every session's WAL.
     */
    List<SessionIndexEntry> listSessionIndex();

    /**
     * Looks up one session header snapshot directly from the index without replaying WAL lines.
     */
    default Optional<SessionSnapshot> findSessionSnapshot(SessionKey key) {
        return withSessionLockReadOnly(
                key, handle -> handle.loadForRead().map(SessionState::snapshot));
    }

    /**
     * Lists session headers within one tenant/user partition ordered by {@code updatedAt DESC,
     * sessionId ASC}, allowing SQL stores to satisfy pagination directly from {@code ja_session_index}.
     */
    default List<SessionSnapshot> listSessionSnapshots(
            String tenantId, String userId, int limit, int offset) {
        return listSessionIndex().stream()
                .filter(entry -> entry.key().tenantId().equals(tenantId)
                        && entry.key().userId().equals(userId))
                .sorted(Comparator.comparing(SessionIndexEntry::updatedAt)
                        .reversed()
                        .thenComparing(entry -> entry.key().sessionId()))
                .skip(offset)
                .limit(limit)
                .map(SessionIndexEntry::snapshot)
                .toList();
    }

    /**
     * Lists session headers across all partitions ordered by {@code updatedAt DESC,
     * tenantId ASC, userId ASC, sessionId ASC}.
     */
    default List<SessionSnapshot> listAllSessionSnapshots(int limit, int offset) {
        return listSessionIndex().stream()
                .sorted(Comparator.comparing(SessionIndexEntry::updatedAt)
                        .reversed()
                        .thenComparing(entry -> entry.key().tenantId())
                        .thenComparing(entry -> entry.key().userId())
                        .thenComparing(entry -> entry.key().sessionId()))
                .skip(offset)
                .limit(limit)
                .map(SessionIndexEntry::snapshot)
                .toList();
    }

    /** Returns index entries for sessions marked {@code hasPendingWork = true}. */
    default List<SessionIndexEntry> listPendingWorkSessionIndex() {
        return listSessionIndex().stream().filter(SessionIndexEntry::hasPendingWork).toList();
    }

    /** Returns index entries for sessions marked {@code hasOpenSuspension = true}. */
    default List<SessionIndexEntry> listOpenSuspensionSessionIndex() {
        return listSessionIndex().stream().filter(SessionIndexEntry::hasOpenSuspension).toList();
    }

    /** Returns index entries for sessions archived strictly before {@code cutoff}. */
    default List<SessionIndexEntry> listArchivedSessionIndexBefore(Instant cutoff) {
        return listSessionIndex().stream()
                .filter(entry -> entry.archivedAt() != null && entry.archivedAt().isBefore(cutoff))
                .sorted(Comparator.comparing(SessionIndexEntry::archivedAt)
                        .thenComparing(entry -> entry.key().tenantId())
                        .thenComparing(entry -> entry.key().userId())
                        .thenComparing(entry -> entry.key().sessionId()))
                .toList();
    }

    /** Returns index entries within {@code (tenantId, userId)} referencing at least one parent session. */
    default List<SessionIndexEntry> listChildCandidateSessionIndex(String tenantId, String userId) {
        return listSessionIndex().stream()
                .filter(entry -> entry.key().tenantId().equals(tenantId)
                        && entry.key().userId().equals(userId)
                        && !entry.parentSessionIds().isEmpty())
                .toList();
    }

    /**
     * Optionally returns a pre-aggregated {@link RunStateSummary} in O(1) time (or via a single
     * SQL aggregate query); when empty, {@link StateMachineAgentStore} sums
     * {@link #listSessionIndex()}.
     */
    default Optional<RunStateSummary> fastRunStateSummary() {
        return Optional.empty();
    }

    /**
     * Optional notification invoked inside {@link #withSessionLock} or
     * {@link #withChildAdmissionLock} strictly after a new non-replayed run is durably published.
     */
    default void onRunAdded(StoredRun run) {
    }

    /**
     * Optional notification invoked inside {@link #withSessionLock} strictly after an existing run
     * changes state, cancellation intent, or accounting and is durably published.
     */
    default void onRunChanged(StoredRun before, StoredRun after) {
    }

    /**
     * Per-session persistence handle scoped to one {@link #withSessionLock},
     * {@link #withSessionLockReadOnly}, or {@link #withChildAdmissionLock} invocation.
     */
    interface SessionHandle {
        /** Returns the tenant-scoped session identity bound to this handle. */
        SessionKey key();

        /**
         * Returns {@code true} if a persisted session artifact exists for {@link #key()}, even if
         * it cannot yet be replayed as a valid aggregate (for example an empty placeholder file).
         */
        default boolean exists() {
            return loadForRead().isPresent();
        }

        /** Loads the session aggregate for read-only inspection; may return a cached instance. */
        Optional<SessionState> loadForRead();

        /**
         * Loads the session aggregate for in-place mutation.
         *
         * <p>Caching backends (such as JSONL) <strong>must</strong> evict the cache entry before
         * returning so any failed validation or write can never leave poisoned phantom state in
         * memory.
         */
        Optional<SessionState> loadForMutation();

        /**
         * Returns the number of persisted WAL lines currently stored for this session so
         * {@link StateMachineAgentStore} can trigger automatic physical WAL compaction.
         */
        default long persistedWalLineCount() {
            return 0L;
        }

        /**
         * Returns {@code true} when the next mutation must call {@link #rewrite} instead of
         * {@link #append} (for example after truncated-tail recovery or under atomic-rewrite mode).
         */
        default boolean requiresRewrite() {
            return false;
        }

        /**
         * Returns the previously persisted valid WAL lines when {@link #requiresRewrite()} is
         * {@code true}, so {@link StateMachineAgentStore} can append the new line and call
         * {@link #rewrite}.
         */
        default List<String> existingLines() {
            return List.of();
        }

        /** Persists a brand-new session header line and optional attachments atomically. */
        void create(SessionState state, String headerLine, List<StoredAttachment> attachments);

        /**
         * Appends one or more WAL lines and optional attachments atomically.
         *
         * <p>Implementations updating attachment files must publish them prior to WAL publication
         * and roll back pre-rename failures (leaving post-rename durability failures intact).
         */
        void append(SessionState state, List<String> walLines, List<StoredAttachment> attachments);

        /**
         * Atomically replaces the session's WAL lines and attachments (used for seeded sessions,
         * child admission, truncated-tail repair, and atomic-rewrite mode).
         */
        void rewrite(SessionState state, List<String> walLines, List<StoredAttachment> attachments);

        /** Removes the session WAL, index entry, attachments, and any orphan temporary files. */
        void delete();
    }
}
