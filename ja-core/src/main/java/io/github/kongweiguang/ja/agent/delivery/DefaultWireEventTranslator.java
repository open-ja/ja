/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import java.util.List;
import java.util.Objects;

/**
 * Default {@link WireEventTranslator} producing native Ja {@link WireFrame} envelopes via
 * {@link AgentEventWireCodec}.
 *
 * <p>Stateless across connections because Ja's native event schema maps each live event, replayed
 * journal milestone, gap, and heartbeat 1:1 onto one redacted {@link WireFrame.Kind#NAMED_EVENT}
 * frame.
 *
 * @author kongweiguang
 */
public final class DefaultWireEventTranslator implements WireEventTranslator {
    private final AgentEventWireCodec codec;

    /**
     * Creates a native Ja translator backed by the supplied redacted wire codec.
     *
     * @param codec shared redacted wire codec
     */
    public DefaultWireEventTranslator(AgentEventWireCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Opens a stateless native Ja translation session delegating directly to {@link #codec}. */
    @Override
    public WireTranslationSession open(WireSessionContext context) {
        Objects.requireNonNull(context, "context");
        return new DefaultSession(codec);
    }

    /** Stateless native Ja session delegating 1:1 to {@link AgentEventWireCodec}. */
    private static final class DefaultSession implements WireTranslationSession {
        private final AgentEventWireCodec codec;

        private DefaultSession(AgentEventWireCodec codec) {
            this.codec = codec;
        }

        @Override
        public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
            return List.of(codec.eventFrame(
                    liveEvent.event(),
                    effectiveJournalCursor,
                    liveEvent.streamEpoch(),
                    liveEvent.liveSequence(),
                    DeliveryMode.LIVE));
        }

        @Override
        public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
            return List.of(codec.journalFrame(journalEvent, streamEpoch, DeliveryMode.REPLAY));
        }

        @Override
        public List<WireFrame> onGap(
                RunKey runKey, long expectedCursor, long highWatermark, String reason) {
            return List.of(codec.gapFrame(runKey, expectedCursor, highWatermark, reason));
        }

        @Override
        public List<WireFrame> onHeartbeat() {
            return List.of(codec.heartbeatFrame());
        }
    }
}
