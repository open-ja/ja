/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.run.RunState;

/**
 * Per-subscription dual-cursor tracker encapsulating cursor parsing, O(1) journal deduplication,
 * continuous monotonic {@code liveSequence} gap detection, and milestone state classification for
 * {@link EventDelivery}.
 *
 * <p>Owned exclusively by one subscription's serial writer thread, so no synchronization is needed.
 * Once a same-epoch live sequence baseline is established (either from a reconnecting client's
 * {@link DeliveryCursor} or from the first positive live sequence observed on the stream), every
 * subsequent jump where {@code liveSequence > lastLiveSequence + 1} signals a
 * {@code live_sequence_gap} rather than checking only the first live event.
 *
 * @author kongweiguang
 */
final class DeliverySequenceTracker {
    private final DeliveryCursor initialCursor;
    private final long streamEpoch;
    private long currentJournalCursor;
    private long lastLiveSequence;
    private boolean hasLiveSequenceBaseline;
    private long acknowledgedOverflowSequence;

    /**
     * Initializes tracking state from the client's reconnect cursor and authoritative stream epoch.
     *
     * @param initialCursor normalized reconnect cursor
     * @param streamEpoch authoritative live-channel epoch owned by {@link EventDelivery}
     */
    DeliverySequenceTracker(DeliveryCursor initialCursor, long streamEpoch) {
        this.initialCursor = initialCursor;
        this.streamEpoch = streamEpoch;
        this.currentJournalCursor = initialCursor.journalCursor();
        if (initialCursor.streamEpoch() == streamEpoch && initialCursor.liveSequence() > 0L) {
            this.lastLiveSequence = initialCursor.liveSequence();
            this.hasLiveSequenceBaseline = true;
        }
    }

    /**
     * Parses a {@code Last-Event-ID} header accepting either {@code journalCursor:streamEpoch:liveSequence}
     * or a plain non-negative journal sequence, degrading malformed inputs to {@link DeliveryCursor#START}.
     */
    static DeliveryCursor parseCursor(String lastEventId) {
        if (lastEventId == null || lastEventId.isBlank()) {
            return DeliveryCursor.START;
        }
        String trimmed = lastEventId.strip();
        if (trimmed.indexOf(':') < 0) {
            try {
                long journalCursor = Long.parseLong(trimmed);
                return journalCursor < 0L
                        ? DeliveryCursor.START
                        : new DeliveryCursor(journalCursor, 0L, 0L);
            } catch (NumberFormatException ignored) {
                return DeliveryCursor.START;
            }
        }
        String[] parts = trimmed.split(":", -1);
        if (parts.length != 3) {
            return DeliveryCursor.START;
        }
        try {
            long journalCursor = Long.parseLong(parts[0]);
            long epoch = Long.parseLong(parts[1]);
            long liveSequence = Long.parseLong(parts[2]);
            if (journalCursor < 0L || epoch < 0L || liveSequence < 0L) {
                return DeliveryCursor.START;
            }
            return new DeliveryCursor(journalCursor, epoch, liveSequence);
        } catch (NumberFormatException ignored) {
            return DeliveryCursor.START;
        }
    }

    /** Returns the terminal {@link RunState} for terminal milestone event types, or {@code null}. */
    static RunState terminalStateForEventType(String eventType) {
        return switch (eventType) {
            case "run.completed" -> RunState.COMPLETED;
            case "run.failed" -> RunState.FAILED;
            case "run.cancelled" -> RunState.CANCELLED;
            default -> null;
        };
    }

    /**
     * Returns the wait state corresponding to a non-terminal parked journal or live event type.
     *
     * <p>Only run-level {@code run.outcome_unknown} closes the stream; per-tool
     * {@code tool.outcome_unknown} is non-blocking audit evidence because sibling tools in the
     * same batch may still be executing.
     */
    static RunState waitStateForEventType(String eventType) {
        return switch (eventType) {
            case "run.suspended" -> RunState.SUSPENDED;
            case "run.paused" -> RunState.PAUSED;
            case "run.outcome_unknown" -> RunState.OUTCOME_UNKNOWN;
            default -> null;
        };
    }

    /** Returns whether a persisted run state requires no further live streaming. */
    static boolean isTerminalOrWaitingState(RunState state) {
        return state.isTerminal() || state.isBlocked();
    }

    /** Returns the highest durable journal cursor already delivered or confirmed observed. */
    long currentJournalCursor() {
        return currentJournalCursor;
    }

    /** Clamps the journal cursor down to {@code highWatermark} when a client sent a future cursor. */
    void clampJournalCursorTo(long highWatermark) {
        currentJournalCursor = highWatermark;
    }

    /** Monotonically advances the observed durable journal cursor. */
    void advanceJournalCursor(long cursor) {
        if (cursor > currentJournalCursor) {
            currentJournalCursor = cursor;
        }
    }

    /** Returns whether the client reconnected from a different non-zero epoch with live progress. */
    boolean hasEpochMismatch() {
        return initialCursor.streamEpoch() != 0L
                && initialCursor.streamEpoch() != streamEpoch
                && initialCursor.liveSequence() > 0L;
    }

    /** Returns whether a same-epoch positive live sequence was already observed on this stream. */
    boolean isAlreadyObservedLiveSequence(LiveRunEvent liveEvent) {
        return hasLiveSequenceBaseline
                && liveEvent.streamEpoch() == streamEpoch
                && liveEvent.liveSequence() > 0L
                && liveEvent.liveSequence() <= lastLiveSequence;
    }

    /** Returns whether a persisted live milestone duplicates an already-delivered journal cursor. */
    boolean isAlreadyObservedJournalCursor(Long liveJournalCursor) {
        return liveJournalCursor != null && liveJournalCursor <= currentJournalCursor;
    }

    /** Returns whether durable journal milestones exist strictly between cursor and this event. */
    boolean hasMissingJournalEventsBefore(Long liveJournalCursor) {
        return liveJournalCursor != null && liveJournalCursor > currentJournalCursor + 1L;
    }

    /**
     * Returns whether {@code liveEvent} skips one or more positive sequence numbers on the active
     * epoch after a baseline has been established, excluding gaps already reported via
     * {@code live_buffer_overflow}.
     */
    boolean detectLiveSequenceGap(LiveRunEvent liveEvent) {
        if (liveEvent.streamEpoch() != streamEpoch || liveEvent.liveSequence() <= 0L) {
            return false;
        }
        if (!hasLiveSequenceBaseline || liveEvent.liveSequence() <= lastLiveSequence + 1L) {
            return false;
        }
        return !(acknowledgedOverflowSequence > 0L
                && lastLiveSequence <= acknowledgedOverflowSequence
                && liveEvent.liveSequence() <= acknowledgedOverflowSequence + 1L);
    }

    /**
     * Clears the live sequence baseline and records the highest sequence dropped by buffer
     * overflow so pre-overflow queued frames followed by post-overflow frames emit only one gap.
     */
    void resetLiveSequenceBaseline(long droppedHighSequence) {
        hasLiveSequenceBaseline = false;
        lastLiveSequence = 0L;
        if (droppedHighSequence > acknowledgedOverflowSequence) {
            acknowledgedOverflowSequence = droppedHighSequence;
        }
    }

    /** Records an observed live event's optional journal cursor and positive live sequence. */
    void recordObservedLiveEvent(LiveRunEvent liveEvent) {
        if (liveEvent.journalCursor() != null) {
            advanceJournalCursor(liveEvent.journalCursor());
        }
        advanceLiveSequence(liveEvent);
    }

    /** Advances the same-epoch live sequence baseline without regressing on out-of-order frames. */
    void advanceLiveSequence(LiveRunEvent liveEvent) {
        if (liveEvent.streamEpoch() == streamEpoch && liveEvent.liveSequence() > 0L) {
            if (!hasLiveSequenceBaseline || liveEvent.liveSequence() > lastLiveSequence) {
                lastLiveSequence = liveEvent.liveSequence();
                hasLiveSequenceBaseline = true;
                if (lastLiveSequence > acknowledgedOverflowSequence) {
                    acknowledgedOverflowSequence = 0L;
                }
            }
        }
    }
}
