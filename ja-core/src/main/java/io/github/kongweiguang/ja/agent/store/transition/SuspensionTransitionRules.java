/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.transition;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ChildOutcomeSummary;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
import io.github.kongweiguang.ja.agent.suspension.InputSubmission;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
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
                        && answersEqual(existing.answer(), submission.answer())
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
                    "Suspension batch '" + batchId + "' is not accepting submissions in state " + batch.state());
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
                    "Suspension item '" + current.itemId() + "' is already resolved as " + current.state());
        }
        SuspensionAnswer answer = submission.answer();
        if (answer.kind() != current.kind()) {
            throw JaException.invalidArgument(
                    "Answer kind " + answer.kind() + " does not match item request kind " + current.kind());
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
                    "Cannot expire suspension item '" + current.itemId() + "' before " + effectiveExpiry);
        }
        ItemState nextItemState = resolveNextItemState(expired, answer);
        current.state().transitionTo(nextItemState);
        Instant decidedAt = now.truncatedTo(ChronoUnit.MILLIS);
        SuspensionItem updatedItem = new SuspensionItem(
                current.itemId(), current.ordinal(), current.intentId(), current.request(),
                current.expiresAt(), nextItemState, answer, submission.actor(),
                submission.operationKey(), decidedAt);
        List<SuspensionItem> updatedItems = new ArrayList<>(batch.items());
        updatedItems.set(targetIndex, updatedItem);
        boolean allResolved = updatedItems.stream().allMatch(SuspensionItem::isResolved);
        SuspensionBatch updatedBatch = new SuspensionBatch(
                batch.batchId(), batch.run(), Math.addExact(batch.revision(), 1L),
                allResolved ? SuspensionState.READY : SuspensionState.OPEN,
                updatedItems, batch.createdAt(), allResolved ? decidedAt : batch.readyAt());
        return new SuspensionSubmitResult(updatedBatch, updatedItem, false, allResolved);
    }

    /**
     * Compares suspension answers using canonical JSON numeric equality so retries with
     * mathematically identical payloads (e.g. {@code 10}, {@code 10.0}, {@code BigDecimal.TEN})
     * remain idempotent across WAL round-trips.
     */
    private static boolean answersEqual(SuspensionAnswer left, SuspensionAnswer right) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null || left.getClass() != right.getClass()) {
            return false;
        }
        return switch (left) {
            case InputSubmission a -> JsonMaps.equalsCanonical(
                    a.values(), ((InputSubmission) right).values());
            case ExternalCallAnswer a -> toolResultsEqual(
                    a.result(), ((ExternalCallAnswer) right).result());
            case ChildWaitResult a -> {
                ChildWaitResult b = (ChildWaitResult) right;
                if (a.timedOut() != b.timedOut() || a.outcomes().size() != b.outcomes().size()) {
                    yield false;
                }
                for (int i = 0; i < a.outcomes().size(); i++) {
                    if (!childOutcomesEqual(a.outcomes().get(i), b.outcomes().get(i))) {
                        yield false;
                    }
                }
                yield true;
            }
            default -> Objects.equals(left, right);
        };
    }

    private static boolean toolResultsEqual(ToolResult left, ToolResult right) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        return left.isError() == right.isError()
                && left.terminate() == right.terminate()
                && Objects.equals(left.duration(), right.duration())
                && Objects.equals(left.content(), right.content())
                && JsonMaps.equalsCanonical(left.details(), right.details());
    }

    private static boolean childOutcomesEqual(ChildOutcomeSummary left, ChildOutcomeSummary right) {
        return Objects.equals(left.childKey(), right.childKey())
                && Objects.equals(left.state(), right.state())
                && Objects.equals(left.summaryText(), right.summaryText())
                && Objects.equals(left.errorMessage(), right.errorMessage())
                && JsonMaps.equalsCanonical(left.structuredValue(), right.structuredValue());
    }

    private static int findItemIndex(List<SuspensionItem> items, String itemId) {
        for (int index = 0; index < items.size(); index++) {
            if (items.get(index).itemId().equals(itemId)) {
                return index;
            }
        }
        return -1;
    }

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
