/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages lightweight in-instance deadline timers for pending {@code CHILD_WAIT} and generic
 * approval/input suspension items so expiries fire on time even when {@code autoRecovery(false)}.
 *
 * <p>Uses exact future-identity removal during post-registration verification so a stale pass can
 * never cancel timers belonging to a newer suspension batch for the same run.
 *
 * @author kongweiguang
 */
final class RuntimeDeadlineScheduler {
    private static final Logger LOGGER = LoggerFactory.getLogger(RuntimeDeadlineScheduler.class);
    private static final long MIN_DEADLINE_RETRY_MILLIS = 10L;
    private static final long DEADLINE_ERROR_RETRY_BASE_MILLIS = 250L;
    private static final long DEADLINE_ERROR_RETRY_MAX_MILLIS = 5_000L;
    private static final int MAX_DEADLINE_ERROR_RETRIES = 6;

    private final AgentStore store;
    private final SuspensionService suspensionService;
    private final ScheduledExecutorService deadlineScheduler;
    private final Clock clock;
    private final RuntimeLifecycleManager lifecycle;
    private final ConcurrentHashMap<String, ScheduledFuture<?>> scheduledDeadlines =
            new ConcurrentHashMap<>();
    private volatile Consumer<RunKey> childWaitReevaluator = ignored -> {
        // Attached once RuntimeReconciliationService is wired.
    };

    /** Creates a deadline scheduler bound to the shared suspension service and clock. */
    RuntimeDeadlineScheduler(
            AgentStore store,
            SuspensionService suspensionService,
            ScheduledExecutorService deadlineScheduler,
            Clock clock,
            RuntimeLifecycleManager lifecycle) {
        this.store = Objects.requireNonNull(store, "store");
        this.suspensionService = Objects.requireNonNull(suspensionService, "suspensionService");
        this.deadlineScheduler = Objects.requireNonNull(deadlineScheduler, "deadlineScheduler");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
    }

    /** Wires the post-deadline {@code CHILD_WAIT} re-evaluation callback after construction. */
    void setChildWaitReevaluator(Consumer<RunKey> reevaluator) {
        this.childWaitReevaluator = Objects.requireNonNull(reevaluator, "reevaluator");
    }

    /** Cancels and clears all scheduled deadline timers during runtime shutdown. */
    void cancelAll() {
        scheduledDeadlines.values().forEach(future -> future.cancel(false));
        scheduledDeadlines.clear();
    }

    /** Cancels and removes all scheduled deadline timers associated with {@code runKey}. */
    void cancelScheduledDeadlinesForRun(RunKey runKey) {
        String itemPrefix = runKey.tenantId() + ":" + runKey.userId() + ":"
                + runKey.sessionId() + ":" + runKey.runId() + ":";
        String regKey = genericDeadlineRegistrationKey(runKey);
        cancelScheduledDeadline(regKey);
        scheduledDeadlines.forEach((timerKey, future) -> {
            if (timerKey.startsWith(itemPrefix) && scheduledDeadlines.remove(timerKey, future)) {
                future.cancel(false);
            }
        });
    }

    /** Cancels and removes a single scheduled deadline timer when present. */
    void cancelScheduledDeadline(String timerKey) {
        ScheduledFuture<?> future = scheduledDeadlines.remove(timerKey);
        if (future != null) {
            future.cancel(false);
        }
    }

    /** Cancels only the exact future armed by a stale registration without touching newer batches. */
    private void cancelScheduledDeadline(String timerKey, ScheduledFuture<?> expectedFuture) {
        if (expectedFuture != null && scheduledDeadlines.remove(timerKey, expectedFuture)) {
            expectedFuture.cancel(false);
        }
    }

    /** Returns whether a local deadline timer is currently registered for {@code (runKey, itemId)}. */
    boolean hasScheduledDeadline(RunKey runKey, String itemId) {
        return scheduledDeadlines.containsKey(childWaitDeadlineKey(runKey, itemId));
    }

    /** Builds the deduplication key for a {@code CHILD_WAIT} item's scheduled deadline timer. */
    static String childWaitDeadlineKey(RunKey parentRun, String itemId) {
        return SuspensionService.itemDeadlineKey(parentRun, itemId);
    }

    /**
     * Arms lightweight local deadline timers for pending non-child-wait items so in-instance
     * approvals and input prompts still expire on time when {@code autoRecovery(false)}.
     */
    void scheduleInInstanceSuspensionDeadlines(RunKey runKey, int errorAttempt) {
        scheduledDeadlines.remove(genericDeadlineRegistrationKey(runKey));
        if (lifecycle.isNotAccepting()) {
            return;
        }
        try {
            Optional<SuspensionBatch> openOpt = store.findOpen(runKey);
            if (openOpt.isEmpty() || openOpt.get().state() != SuspensionState.OPEN) {
                cancelScheduledDeadlinesForRun(runKey);
                return;
            }
            Instant now = clock.instant();
            boolean hasDueItem = false;
            for (SuspensionItem item : openOpt.get().items()) {
                if (item.state() != ItemState.PENDING
                        || item.request() instanceof ChildWaitRequest) {
                    continue;
                }
                Instant deadline = item.effectiveExpiresAt();
                if (deadline != null && !deadline.isAfter(now)) {
                    hasDueItem = true;
                    break;
                }
            }
            if (hasDueItem) {
                suspensionService.expireOpenForRun(runKey, now);
                openOpt = store.findOpen(runKey);
                if (openOpt.isEmpty() || openOpt.get().state() != SuspensionState.OPEN) {
                    return;
                }
                now = clock.instant();
            }
            Map<String, ScheduledFuture<?>> armedFutures = new LinkedHashMap<>();
            for (SuspensionItem item : openOpt.get().items()) {
                if (item.state() != ItemState.PENDING
                        || item.request() instanceof ChildWaitRequest) {
                    continue;
                }
                Instant deadline = item.effectiveExpiresAt();
                if (deadline == null) {
                    continue;
                }
                String timerKey = childWaitDeadlineKey(runKey, item.itemId());
                long delayMillis = Math.max(0L, Duration.between(now, deadline).toMillis());
                ScheduledFuture<?> armed = armGenericSuspensionDeadlineTask(
                        timerKey, runKey, item.itemId(), deadline, delayMillis, 0);
                if (armed != null) {
                    armedFutures.put(item.itemId(), armed);
                }
            }
            if (!armedFutures.isEmpty()) {
                // Revalidate only the exact futures armed by this registration so a stale pass
                // can never cancel a newer suspension batch's timers for the same run.
                if (lifecycle.isNotAccepting()) {
                    armedFutures.forEach((itemId, future) ->
                            cancelScheduledDeadline(childWaitDeadlineKey(runKey, itemId), future));
                    return;
                }
                Optional<SuspensionBatch> verifiedOpt = store.findOpen(runKey);
                if (verifiedOpt.isEmpty() || verifiedOpt.get().state() != SuspensionState.OPEN) {
                    armedFutures.forEach((itemId, future) ->
                            cancelScheduledDeadline(childWaitDeadlineKey(runKey, itemId), future));
                    return;
                }
                Set<String> stillPending = new HashSet<>();
                for (SuspensionItem item : verifiedOpt.get().items()) {
                    if (item.state() == ItemState.PENDING
                            && !(item.request() instanceof ChildWaitRequest)) {
                        stillPending.add(item.itemId());
                    }
                }
                armedFutures.forEach((itemId, future) -> {
                    if (!stillPending.contains(itemId)) {
                        cancelScheduledDeadline(childWaitDeadlineKey(runKey, itemId), future);
                    }
                });
            }
        } catch (SessionNotFoundException notFound) {
            LOGGER.debug(
                    "Generic suspension deadline registration skipped because run/session is missing for {}: {}",
                    runKey,
                    RuntimeLifecycleManager.safeMessage(notFound));
        } catch (RuntimeException error) {
            retryScheduleGenericSuspensionDeadlines(runKey, errorAttempt, error);
        }
    }

    /** Schedules bounded exponential-backoff retry for initial generic suspension deadline registration. */
    void retryScheduleGenericSuspensionDeadlines(
            RunKey runKey, int errorAttempt, RuntimeException error) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        if (errorAttempt >= MAX_DEADLINE_ERROR_RETRIES) {
            LOGGER.warn(
                    "Generic suspension deadline registration exhausted {} retries for {}: {}",
                    MAX_DEADLINE_ERROR_RETRIES,
                    runKey,
                    RuntimeLifecycleManager.safeMessage(error));
            return;
        }
        String registrationKey = genericDeadlineRegistrationKey(runKey);
        long delayMillis = deadlineRetryDelayMillis(errorAttempt);
        LOGGER.debug(
                "Generic suspension deadline registration failed for {} (attempt {}/{}), retrying in {}ms: {}",
                runKey,
                errorAttempt + 1,
                MAX_DEADLINE_ERROR_RETRIES,
                delayMillis,
                RuntimeLifecycleManager.safeMessage(error));
        scheduledDeadlines.compute(registrationKey, (ignored, existing) -> {
            if (lifecycle.isNotAccepting() || (existing != null && !existing.isDone())) {
                return existing;
            }
            try {
                return deadlineScheduler.schedule(
                        () -> scheduleInInstanceSuspensionDeadlines(runKey, errorAttempt + 1),
                        delayMillis,
                        TimeUnit.MILLISECONDS);
            } catch (RuntimeException scheduleError) {
                LOGGER.debug(
                        "Unable to schedule generic suspension deadline retry for {}: {}",
                        runKey,
                        RuntimeLifecycleManager.safeMessage(scheduleError));
                return null;
            }
        });
    }

    /** Schedules a lightweight one-shot deadline wakeup for an unsatisfied {@code CHILD_WAIT} item. */
    void scheduleChildWaitDeadline(RunKey parentRun, String itemId, Instant deadline) {
        if (lifecycle.isNotAccepting() || deadline == null) {
            return;
        }
        String key = childWaitDeadlineKey(parentRun, itemId);
        long delayMillis = Math.max(0L, Duration.between(clock.instant(), deadline).toMillis());
        armDeadlineTask(key, parentRun, itemId, deadline, delayMillis, 0);
    }

    /**
     * Arms deadline timers for pending sibling {@code CHILD_WAIT} items whose deadlines lie in
     * the future when an earlier overdue item is handed off to retry, preventing siblings from
     * losing their timers when {@code autoRecovery(false)}.
     */
    void scheduleSiblingChildWaitDeadlines(
            RunKey parentRun, SuspensionBatch batch, String excludedItemId, Instant now) {
        for (SuspensionItem sibling : batch.items()) {
            if (sibling.itemId().equals(excludedItemId)
                    || sibling.state() != ItemState.PENDING
                    || !(sibling.request() instanceof ChildWaitRequest)) {
                continue;
            }
            Instant siblingDeadline = sibling.effectiveExpiresAt();
            if (siblingDeadline != null && siblingDeadline.isAfter(now)) {
                scheduleChildWaitDeadline(parentRun, sibling.itemId(), siblingDeadline);
            }
        }
    }

    /** Schedules a bounded exponential-backoff retry after a transient child-wait deadline error. */
    void retryChildWaitDeadline(
            String key,
            RunKey parentRun,
            String itemId,
            Instant deadline,
            int errorAttempt,
            RuntimeException error) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        if (errorAttempt >= MAX_DEADLINE_ERROR_RETRIES) {
            LOGGER.warn(
                    "Child-wait deadline expiry exhausted {} retries for {}: {}",
                    MAX_DEADLINE_ERROR_RETRIES,
                    parentRun,
                    RuntimeLifecycleManager.safeMessage(error));
            return;
        }
        long delayMillis = deadlineRetryDelayMillis(errorAttempt);
        LOGGER.debug(
                "Child-wait deadline expiry failed for {} (attempt {}/{}), retrying in {}ms: {}",
                parentRun,
                errorAttempt + 1,
                MAX_DEADLINE_ERROR_RETRIES,
                delayMillis,
                RuntimeLifecycleManager.safeMessage(error));
        armDeadlineTask(key, parentRun, itemId, deadline, delayMillis, errorAttempt + 1);
    }

    /** Registers or refreshes one scheduled generic suspension deadline task under a stable timer key. */
    private ScheduledFuture<?> armGenericSuspensionDeadlineTask(
            String timerKey,
            RunKey runKey,
            String itemId,
            Instant deadline,
            long delayMillis,
            int errorAttempt) {
        return scheduledDeadlines.compute(timerKey, (ignored, existing) -> {
            if (lifecycle.isNotAccepting() || (existing != null && !existing.isDone())) {
                return existing;
            }
            try {
                return deadlineScheduler.schedule(
                        () -> fireGenericSuspensionDeadline(
                                timerKey, runKey, itemId, deadline, errorAttempt),
                        Math.max(0L, delayMillis),
                        TimeUnit.MILLISECONDS);
            } catch (RuntimeException error) {
                LOGGER.debug(
                        "Unable to schedule suspension deadline for {}: {}",
                        runKey,
                        RuntimeLifecycleManager.safeMessage(error));
                return null;
            }
        });
    }

    /** Expires one in-instance pending approval/input item when its scheduled deadline arrives. */
    private void fireGenericSuspensionDeadline(
            String timerKey, RunKey runKey, String itemId, Instant deadline, int errorAttempt) {
        scheduledDeadlines.remove(timerKey);
        if (lifecycle.isNotAccepting()) {
            return;
        }
        try {
            Optional<SuspensionBatch> openOpt = store.findOpen(runKey);
            if (openOpt.isEmpty() || openOpt.get().state() != SuspensionState.OPEN) {
                return;
            }
            boolean stillPending = openOpt.get().items().stream()
                    .anyMatch(item -> item.itemId().equals(itemId) && item.state() == ItemState.PENDING);
            if (!stillPending) {
                return;
            }
            Instant now = clock.instant();
            if (now.isBefore(deadline)) {
                long remainingMillis = Math.max(
                        MIN_DEADLINE_RETRY_MILLIS, Duration.between(now, deadline).toMillis());
                armGenericSuspensionDeadlineTask(
                        timerKey, runKey, itemId, deadline, remainingMillis, 0);
                return;
            }
            suspensionService.expireOpenForRun(runKey, now);
        } catch (SessionNotFoundException notFound) {
            LOGGER.debug(
                    "In-instance suspension deadline skipped because run/session is missing for {}: {}",
                    runKey,
                    RuntimeLifecycleManager.safeMessage(notFound));
        } catch (SessionConflictException conflict) {
            if (isItemStillPending(runKey, itemId)) {
                retryGenericSuspensionDeadline(
                        timerKey, runKey, itemId, deadline, errorAttempt, conflict);
            }
        } catch (RuntimeException error) {
            if (lifecycle.isNotAccepting()) {
                return;
            }
            if (error instanceof JaException ja
                    && ja.errorCode() == JaErrorCode.SUSPENSION_CONFLICT
                    && !isItemStillPending(runKey, itemId)) {
                return;
            }
            retryGenericSuspensionDeadline(timerKey, runKey, itemId, deadline, errorAttempt, error);
        }
    }

    /** Schedules bounded exponential-backoff retry after a generic suspension deadline callback error. */
    private void retryGenericSuspensionDeadline(
            String timerKey,
            RunKey runKey,
            String itemId,
            Instant deadline,
            int errorAttempt,
            RuntimeException error) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        if (errorAttempt >= MAX_DEADLINE_ERROR_RETRIES) {
            LOGGER.warn(
                    "In-instance suspension deadline expiry exhausted {} retries for {}: {}",
                    MAX_DEADLINE_ERROR_RETRIES,
                    runKey,
                    RuntimeLifecycleManager.safeMessage(error));
            return;
        }
        long delayMillis = deadlineRetryDelayMillis(errorAttempt);
        LOGGER.debug(
                "In-instance suspension deadline failed for {} (attempt {}/{}), retrying in {}ms: {}",
                runKey,
                errorAttempt + 1,
                MAX_DEADLINE_ERROR_RETRIES,
                delayMillis,
                RuntimeLifecycleManager.safeMessage(error));
        armGenericSuspensionDeadlineTask(
                timerKey, runKey, itemId, deadline, delayMillis, errorAttempt + 1);
    }

    /**
     * Registers a one-shot deadline task when the runtime is open and no active task is already
     * scheduled for {@code key}, keeping scheduler rejection non-fatal during shutdown.
     */
    private void armDeadlineTask(
            String key,
            RunKey parentRun,
            String itemId,
            Instant deadline,
            long delayMillis,
            int errorAttempt) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        scheduledDeadlines.compute(key, (ignored, existing) -> {
            if (lifecycle.isNotAccepting() || (existing != null && !existing.isDone())) {
                return existing;
            }
            try {
                return deadlineScheduler.schedule(
                        () -> fireChildWaitDeadline(key, parentRun, itemId, deadline, errorAttempt),
                        Math.max(0L, delayMillis),
                        TimeUnit.MILLISECONDS);
            } catch (RuntimeException error) {
                LOGGER.debug(
                        "Unable to schedule child-wait deadline for {}: {}",
                        parentRun,
                        RuntimeLifecycleManager.safeMessage(error));
                return null;
            }
        });
    }

    /**
     * Expires overdue items for {@code parentRun}, rescheduling briefly on early timer wakeup and
     * re-arming bounded backoff retries on transient store errors so runs are not stranded.
     */
    private void fireChildWaitDeadline(
            String key, RunKey parentRun, String itemId, Instant deadline, int errorAttempt) {
        scheduledDeadlines.remove(key);
        if (lifecycle.isNotAccepting()) {
            return;
        }
        try {
            Optional<SuspensionBatch> openOpt = store.findOpen(parentRun);
            if (openOpt.isEmpty() || openOpt.get().state() != SuspensionState.OPEN) {
                return;
            }
            boolean stillPending = openOpt.get().items().stream()
                    .anyMatch(item -> item.itemId().equals(itemId) && item.state() == ItemState.PENDING);
            if (!stillPending) {
                reevaluateOpenChildWaitsAfterDeadline(parentRun);
                return;
            }
            Instant now = clock.instant();
            if (now.isBefore(deadline)) {
                long remainingMillis = Math.max(
                        MIN_DEADLINE_RETRY_MILLIS, Duration.between(now, deadline).toMillis());
                armDeadlineTask(key, parentRun, itemId, deadline, remainingMillis, 0);
                return;
            }
            suspensionService.expireOpenForRun(parentRun, now);
            reevaluateOpenChildWaitsAfterDeadline(parentRun);
        } catch (SessionNotFoundException notFound) {
            LOGGER.debug(
                    "Child-wait deadline skipped because run/session is missing for {}: {}",
                    parentRun,
                    RuntimeLifecycleManager.safeMessage(notFound));
        } catch (SessionConflictException conflict) {
            if (isItemStillPending(parentRun, itemId)) {
                retryChildWaitDeadline(key, parentRun, itemId, deadline, errorAttempt, conflict);
            } else {
                reevaluateOpenChildWaitsAfterDeadline(parentRun);
            }
        } catch (RuntimeException error) {
            if (lifecycle.isNotAccepting()) {
                return;
            }
            if (error instanceof JaException ja
                    && ja.errorCode() == JaErrorCode.SUSPENSION_CONFLICT
                    && !isItemStillPending(parentRun, itemId)) {
                reevaluateOpenChildWaitsAfterDeadline(parentRun);
                return;
            }
            retryChildWaitDeadline(key, parentRun, itemId, deadline, errorAttempt, error);
        }
    }

    /** Re-evaluates any remaining open {@code CHILD_WAIT} items after a deadline callback finishes. */
    private void reevaluateOpenChildWaitsAfterDeadline(RunKey parentRun) {
        if (lifecycle.isNotAccepting()) {
            return;
        }
        try {
            childWaitReevaluator.accept(parentRun);
        } catch (RuntimeException wakeError) {
            LOGGER.debug(
                    "Post-deadline child-wait re-evaluation deferred for {}: {}",
                    parentRun,
                    RuntimeLifecycleManager.safeMessage(wakeError));
        }
    }

    /** Re-checks whether an item remains pending; treats transient read errors as still pending. */
    private boolean isItemStillPending(RunKey runKey, String itemId) {
        if (lifecycle.isNotAccepting()) {
            return false;
        }
        try {
            Optional<SuspensionBatch> openOpt = store.findOpen(runKey);
            return openOpt.isPresent()
                    && openOpt.get().state() == SuspensionState.OPEN
                    && openOpt.get().items().stream().anyMatch(
                            item -> item.itemId().equals(itemId) && item.state() == ItemState.PENDING);
        } catch (SessionNotFoundException notFound) {
            return false;
        } catch (RuntimeException readError) {
            return true;
        }
    }

    /** Returns the deduplication key for retrying initial generic suspension deadline registration. */
    private static String genericDeadlineRegistrationKey(RunKey runKey) {
        return "generic-reg:" + runKey.tenantId() + ":" + runKey.sessionId() + ":" + runKey.runId();
    }

    /** Computes capped exponential backoff for transient deadline retry attempts. */
    private static long deadlineRetryDelayMillis(int errorAttempt) {
        int shift = Math.min(Math.max(errorAttempt, 0), 5);
        long delay = DEADLINE_ERROR_RETRY_BASE_MILLIS << shift;
        return Math.min(DEADLINE_ERROR_RETRY_MAX_MILLIS, delay);
    }
}
