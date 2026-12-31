/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import java.time.Duration;

/**
 * Streaming delivery buffer capacity, keep-alive heartbeat interval, journal polling cadence,
 * and maximum stream timeout.
 *
 * @author kongweiguang
 */
public class JaSsePropertiesBase {
    private int bufferSize = 256;
    private Duration heartbeatInterval = Duration.ofSeconds(15L);
    private Duration maxTimeout = Duration.ofMinutes(10L);
    private Duration journalPollInterval = EventDeliveryOptions.DEFAULT_JOURNAL_POLL_INTERVAL;

    /** Returns the bounded per-subscriber live event buffer size. */
    public int getBufferSize() {
        return bufferSize;
    }

    /** Sets the bounded per-subscriber live event buffer size. */
    public void setBufferSize(int bufferSize) {
        this.bufferSize = bufferSize;
    }

    /** Returns the keep-alive heartbeat interval. */
    public Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    /** Sets the keep-alive heartbeat interval. */
    public void setHeartbeatInterval(Duration heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    /** Returns the maximum allowed lifetime for one SSE subscription. */
    public Duration getMaxTimeout() {
        return maxTimeout;
    }

    /** Sets the maximum allowed lifetime for one SSE subscription. */
    public void setMaxTimeout(Duration maxTimeout) {
        this.maxTimeout = maxTimeout;
    }

    /** Returns the coalesced durable journal catch-up poll interval. */
    public Duration getJournalPollInterval() {
        return journalPollInterval;
    }

    /** Sets the coalesced durable journal catch-up poll interval. */
    public void setJournalPollInterval(Duration journalPollInterval) {
        this.journalPollInterval = journalPollInterval;
    }
}
