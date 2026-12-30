/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import java.util.List;

/**
 * Stateful, single-connection wire translation session driven sequentially by {@link EventDelivery}.
 *
 * <p>Every callback executes exclusively on the subscription's dedicated writer thread in strict
 * delivery order, so implementations may maintain per-stream protocol state (content block indices,
 * open reasoning/text/tool blocks, or accumulated usage) without internal locking. Each callback
 * may return zero, one, or multiple {@link WireFrame} values to emit sequentially.
 *
 * @author kongweiguang
 */
public interface WireTranslationSession {
    /**
     * Produces optional opening frames emitted before journal replay or live delivery begins.
     *
     * @return zero or more opening frames; defaults to an empty list
     */
    default List<WireFrame> onOpen() {
        return List.of();
    }

    /**
     * Translates one deduplicated live event into zero, one, or more wire frames.
     *
     * @param liveEvent live envelope received from {@link LiveEventChannel}
     * @param effectiveJournalCursor durable journal cursor associated with this frame
     * @return zero or more wire frames to emit sequentially
     */
    List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor);

    /**
     * Translates one replayed durable journal milestone into zero, one, or more wire frames.
     *
     * @param journalEvent persisted milestone read from {@link io.github.kongweiguang.ja.agent.store.RunEventJournal}
     * @param streamEpoch authoritative stream epoch owned by {@link EventDelivery}
     * @return zero or more wire frames to emit sequentially
     */
    List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch);

    /**
     * Translates a cursor mismatch, epoch change, overflow, or sequence jump into wire frames.
     *
     * @param runKey tenant-scoped run identity
     * @param expectedCursor last durable cursor observed by this subscription
     * @param highWatermark current durable journal high watermark
     * @param reason diagnostic gap classification (for example {@code live_sequence_gap})
     * @return zero or more wire frames signaling the discontinuity
     */
    List<WireFrame> onGap(RunKey runKey, long expectedCursor, long highWatermark, String reason);

    /**
     * Translates a periodic keep-alive heartbeat tick into zero, one, or more wire frames.
     *
     * @return zero or more keep-alive frames
     */
    List<WireFrame> onHeartbeat();

    /**
     * Produces optional trailing frames emitted immediately before {@link EventSink#complete()}.
     *
     * @param context completion metadata describing why the stream ended
     * @return zero or more trailing frames; defaults to an empty list
     */
    default List<WireFrame> onComplete(WireCompletionContext context) {
        return List.of();
    }

    /**
     * Produces optional protocol error frames emitted immediately before {@link EventSink#fail}.
     *
     * <p>{@link EventDelivery} catches and ignores any secondary failure raised while generating
     * or writing these frames so the original delivery error and cleanup are never masked.
     *
     * @param error unexpected failure terminating delivery
     * @return zero or more protocol error frames; defaults to an empty list
     */
    default List<WireFrame> onError(Throwable error) {
        return List.of();
    }
}
