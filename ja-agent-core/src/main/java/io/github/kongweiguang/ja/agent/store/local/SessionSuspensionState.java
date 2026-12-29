/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.local;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.InputSubmission;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Tracks suspension batches, items, due-expiry queries, and wake-up readiness for one
 * {@link SessionState}.
 *
 * <p>Not thread-safe on its own; callers must hold the owning {@link SessionState} monitor.
 *
 * @author kongweiguang
 */
final class SessionSuspensionState {
    private final Map<SessionState.RunBatchKey, SuspensionBatch> suspensions = new LinkedHashMap<>();

    /** Finds the open ({@code OPEN} or {@code READY}) suspension batch for {@code runId}. */
    Optional<SuspensionBatch> findOpenSuspension(String runId) {
        for (SuspensionBatch batch : suspensions.values()) {
            if (batch.run().runId().equals(runId) && !batch.state().isTerminal()) {
                return Optional.of(batch);
            }
        }
        return Optional.empty();
    }

    /** Finds one suspension batch by run and batch identity in any lifecycle state. */
    Optional<SuspensionBatch> findBatch(String runId, String batchId) {
        return Optional.ofNullable(suspensions.get(new SessionState.RunBatchKey(runId, batchId)));
    }

    /** Collects overdue pending suspension items in {@code OPEN} batches strictly after {@code after}. */
    List<DueSuspension> findDue(Instant now, DueSuspensionCursor after) {
        Objects.requireNonNull(now, "now");
        List<DueSuspension> matches = new ArrayList<>();
        for (SuspensionBatch batch : suspensions.values()) {
            if (batch.state() != SuspensionState.OPEN) {
                continue;
            }
            for (SuspensionItem item : batch.items()) {
                Instant effectiveExpiry = item.effectiveExpiresAt();
                if (item.state() != ItemState.PENDING || effectiveExpiry == null) {
                    continue;
                }
                if (effectiveExpiry.isAfter(now)) {
                    continue;
                }
                DueSuspension candidate = new DueSuspension(batch.run(), batch.batchId(), item);
                if (after != null && DueSuspensionCursor.of(candidate).compareTo(after) <= 0) {
                    continue;
                }
                matches.add(candidate);
            }
        }
        return matches;
    }

    /**
     * Atomically records one submission or clock-driven expiry against {@code batchId}.
     *
     * <p>External callers must call {@link SuspensionSubmission#validateUserSubmission()} before
     * invoking the store because this port method also serves trusted runtime completion of
     * {@link ChildWaitResult} items. Kind symmetry is always enforced here.
     */
    SuspensionSubmitResult submit(
            RunKey runKey, String batchId, SuspensionSubmission submission, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(now, "now");
        SessionState.RunBatchKey batchKey = new SessionState.RunBatchKey(runKey.runId(), batchId);
        SuspensionBatch batch = suspensions.get(batchKey);
        if (batch == null || !batch.run().equals(runKey)) {
            throw JaException.suspensionConflict("Unknown suspension batch: " + batchId);
        }

        for (SuspensionItem existing : batch.items()) {
            if (submission.operationKey().equals(existing.operationKey())) {
                if (existing.itemId().equals(submission.itemId())
                        && Objects.equals(existing.answer(), submission.answer())
                        && Objects.equals(existing.actor(), submission.actor())) {
                    return new SuspensionSubmitResult(batch, existing, true, false);
                }
                throw JaException.suspensionConflict(
                        "Operation key '" + submission.operationKey()
                                + "' was already used with different submission payload");
            }
        }

        if (batch.state() != SuspensionState.OPEN) {
            throw JaException.suspensionConflict(
                    "Suspension batch '" + batchId + "' is not accepting submissions in state "
                            + batch.state());
        }
        if (submission.expectedRevision() != batch.revision()) {
            throw JaException.suspensionConflict(
                    "Suspension batch revision conflict: expected " + submission.expectedRevision()
                            + " but actual is " + batch.revision());
        }

        int targetIndex = -1;
        for (int index = 0; index < batch.items().size(); index++) {
            if (batch.items().get(index).itemId().equals(submission.itemId())) {
                targetIndex = index;
                break;
            }
        }
        if (targetIndex < 0) {
            throw JaException.suspensionConflict(
                    "Unknown suspension item '" + submission.itemId() + "' in batch " + batchId);
        }

        SuspensionItem current = batch.items().get(targetIndex);
        if (current.isResolved()) {
            throw JaException.suspensionConflict(
                    "Suspension item '" + current.itemId() + "' is already resolved as "
                            + current.state());
        }
        SuspensionAnswer answer = submission.answer();
        if (answer.kind() != current.kind()) {
            throw JaException.invalidArgument(
                    "Answer kind " + answer.kind() + " does not match item request kind "
                            + current.kind());
        }

        Instant effectiveExpiry = current.effectiveExpiresAt();
        boolean expired = effectiveExpiry != null && !effectiveExpiry.isAfter(now);
        boolean isExpiryActor = SessionState.SYSTEM_EXPIRY_ACTOR.equals(submission.actor());
        if (expired && !isExpiryActor) {
            throw JaException.suspensionExpired(
                    "Suspension item '" + current.itemId() + "' expired at " + effectiveExpiry);
        }
        if (!expired && isExpiryActor) {
            throw JaException.suspensionConflict(
                    "Cannot expire suspension item '" + current.itemId() + "' before "
                            + effectiveExpiry);
        }

        ItemState nextItemState;
        if (expired) {
            nextItemState = ItemState.EXPIRED;
        } else if (answer instanceof ApprovalAnswer approval) {
            nextItemState = approval.approved() ? ItemState.ANSWERED : ItemState.DENIED;
        } else if (answer instanceof InputSubmission || answer instanceof ChildWaitResult) {
            nextItemState = ItemState.ANSWERED;
        } else {
            throw JaException.internalError(
                    "Unsupported suspension answer type: " + answer.getClass().getName(), null);
        }

        current.state().transitionTo(nextItemState);
        Instant decidedAt = now.truncatedTo(ChronoUnit.MILLIS);
        SuspensionItem updatedItem = new SuspensionItem(
                current.itemId(),
                current.ordinal(),
                current.intentId(),
                current.request(),
                current.expiresAt(),
                nextItemState,
                answer,
                submission.actor(),
                submission.operationKey(),
                decidedAt);

        List<SuspensionItem> updatedItems = new ArrayList<>(batch.items());
        updatedItems.set(targetIndex, updatedItem);
        boolean allResolved = updatedItems.stream().allMatch(SuspensionItem::isResolved);
        SuspensionState nextBatchState = allResolved ? SuspensionState.READY : SuspensionState.OPEN;
        Instant readyAt = allResolved ? decidedAt : batch.readyAt();
        SuspensionBatch updatedBatch = new SuspensionBatch(
                batch.batchId(),
                batch.run(),
                Math.addExact(batch.revision(), 1L),
                nextBatchState,
                updatedItems,
                batch.createdAt(),
                readyAt);
        suspensions.put(batchKey, updatedBatch);
        return new SuspensionSubmitResult(updatedBatch, updatedItem, false, allResolved);
    }

    /** Atomically cancels an open ({@code OPEN} or {@code READY}) suspension batch for {@code runKey}. */
    Optional<SuspensionBatch> cancelOpen(
            RunKey runKey, String actor, String reason, Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(now, "now");
        Instant timestamp = now.truncatedTo(ChronoUnit.MILLIS);
        for (Map.Entry<SessionState.RunBatchKey, SuspensionBatch> entry : suspensions.entrySet()) {
            SuspensionBatch batch = entry.getValue();
            if (batch.run().equals(runKey) && !batch.state().isTerminal()) {
                SuspensionBatch cancelled = cancelBatch(batch, actor, timestamp);
                entry.setValue(cancelled);
                return Optional.of(cancelled);
            }
        }
        return Optional.empty();
    }

    /** Cancels all non-terminal ({@code OPEN} or {@code READY}) suspension batches owned by {@code runKey}. */
    List<SuspensionBatch> cancelOpenSuspensions(RunKey runKey, String actor, Instant now) {
        List<SuspensionBatch> cancelled = new ArrayList<>();
        for (Map.Entry<SessionState.RunBatchKey, SuspensionBatch> entry : suspensions.entrySet()) {
            SuspensionBatch batch = entry.getValue();
            if (batch.run().equals(runKey) && !batch.state().isTerminal()) {
                SuspensionBatch updated = cancelBatch(batch, actor, now);
                entry.setValue(updated);
                cancelled.add(updated);
            }
        }
        return cancelled.isEmpty() ? List.of() : List.copyOf(cancelled);
    }

    /** Stores or replaces a suspension batch keyed by {@code (runId, batchId)}. */
    void putBatch(SuspensionBatch batch) {
        Objects.requireNonNull(batch, "batch");
        suspensions.put(new SessionState.RunBatchKey(batch.run().runId(), batch.batchId()), batch);
    }

    /** Replays one {@code suspension-submit} record from JSONL. */
    void replaySuspensionSubmit(SuspensionBatch loggedBatch) {
        putBatch(loggedBatch);
    }

    boolean hasNonTerminalSuspension() {
        for (SuspensionBatch batch : suspensions.values()) {
            if (!batch.state().isTerminal()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether a suspended run has at least one {@code READY} or {@code CANCELLED} batch
     * and no remaining {@code OPEN} batch so cancellation can wake a run without letting historical
     * cancelled batches bypass an active wait.
     */
    boolean hasClaimableSuspension(String runId) {
        boolean claimable = false;
        for (SuspensionBatch batch : suspensions.values()) {
            if (!batch.run().runId().equals(runId)) {
                continue;
            }
            if (batch.state() == SuspensionState.OPEN) {
                return false;
            }
            if (batch.state() == SuspensionState.READY
                    || batch.state() == SuspensionState.CANCELLED) {
                claimable = true;
            }
        }
        return claimable;
    }

    /** Builds a {@code CANCELLED} copy of {@code batch}, cancelling all {@code PENDING} items. */
    private static SuspensionBatch cancelBatch(SuspensionBatch batch, String actor, Instant now) {
        List<SuspensionItem> cancelledItems = new ArrayList<>(batch.items().size());
        for (SuspensionItem item : batch.items()) {
            if (item.state() == ItemState.PENDING) {
                cancelledItems.add(new SuspensionItem(
                        item.itemId(),
                        item.ordinal(),
                        item.intentId(),
                        item.request(),
                        item.expiresAt(),
                        ItemState.CANCELLED,
                        item.answer(),
                        actor != null && !actor.isBlank() ? actor : item.actor(),
                        item.operationKey(),
                        now));
            } else {
                cancelledItems.add(item);
            }
        }
        return new SuspensionBatch(
                batch.batchId(),
                batch.run(),
                Math.addExact(batch.revision(), 1L),
                SuspensionState.CANCELLED,
                cancelledItems,
                batch.createdAt(),
                batch.readyAt());
    }
}
