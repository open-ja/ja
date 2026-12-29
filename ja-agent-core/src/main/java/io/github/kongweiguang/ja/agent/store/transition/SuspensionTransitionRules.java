/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.transition;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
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
import java.util.List;
import java.util.Objects;

/**
 * Shared pure suspension-submission validation and state-transition rules reused by Memory, JSONL,
 * and JDBC {@code SuspensionStore} implementations so idempotency, revision, kind-symmetry, and
 * expiration semantics have a single source of truth.
 *
 * @author kongweiguang
 */
public final class SuspensionTransitionRules {
    /** Reserved actor identity accepted by stores for trusted clock-driven expirations. */
    public static final String SYSTEM_EXPIRY_ACTOR = "system:expiry";

    private SuspensionTransitionRules() {
    }

    /**
     * Validates and applies one submission or clock-driven expiry against {@code batch}, returning
     * either an idempotent replay result or the updated item and batch snapshots ready to persist.
     *
     * <p>External callers must call {@link SuspensionSubmission#validateUserSubmission()} before
     * invoking the store because this transition also serves trusted runtime completion of
     * {@link ChildWaitResult} items.
     */
    public static SuspensionSubmitResult applySubmit(
            RunKey runKey,
            String batchId,
            SuspensionBatch batch,
            SuspensionSubmission submission,
            Instant now) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(now, "now");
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

        int targetIndex = findItemIndex(batch.items(), submission.itemId());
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
        boolean isExpiryActor = SYSTEM_EXPIRY_ACTOR.equals(submission.actor());
        if (expired && !isExpiryActor) {
            throw JaException.suspensionExpired(
                    "Suspension item '" + current.itemId() + "' expired at " + effectiveExpiry);
        }
        if (!expired && isExpiryActor) {
            throw JaException.suspensionConflict(
                    "Cannot expire suspension item '" + current.itemId() + "' before "
                            + effectiveExpiry);
        }

        ItemState nextItemState = resolveNextItemState(expired, answer);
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
        return new SuspensionSubmitResult(updatedBatch, updatedItem, false, allResolved);
    }

    /** Finds the ordinal slot matching {@code itemId}, or {@code -1} when absent. */
    private static int findItemIndex(List<SuspensionItem> items, String itemId) {
        for (int index = 0; index < items.size(); index++) {
            if (items.get(index).itemId().equals(itemId)) {
                return index;
            }
        }
        return -1;
    }

    /** Maps expiry or answer variant to its target item lifecycle state. */
    private static ItemState resolveNextItemState(boolean expired, SuspensionAnswer answer) {
        if (expired) {
            return ItemState.EXPIRED;
        }
        if (answer instanceof ApprovalAnswer approval) {
            return approval.approved() ? ItemState.ANSWERED : ItemState.DENIED;
        }
        if (answer instanceof InputSubmission
                || answer instanceof ChildWaitResult
                || answer instanceof ExternalCallAnswer) {
            return ItemState.ANSWERED;
        }
        throw JaException.internalError(
                "Unsupported suspension answer type: " + answer.getClass().getName(), null);
    }
}
