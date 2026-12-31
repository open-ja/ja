/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import java.time.Duration;

/**
 * Bounded exponential retry policy for provider requests.
 *
 * @author kongweiguang
 */
public class JaRetryPropertiesBase {
    private int maxAttempts = 3;
    private Duration initialDelay = Duration.ofMillis(300L);
    private Duration maxDelay = Duration.ofSeconds(10L);

    /** Returns the maximum attempts including the initial request. */
    public int getMaxAttempts() {
        return maxAttempts;
    }

    /** Sets the maximum attempts including the initial request. */
    public void setMaxAttempts(int maxAttempts) {
        this.maxAttempts = maxAttempts;
    }

    /** Returns the initial retry delay. */
    public Duration getInitialDelay() {
        return initialDelay;
    }

    /** Sets the initial retry delay. */
    public void setInitialDelay(Duration initialDelay) {
        this.initialDelay = initialDelay;
    }

    /** Returns the maximum retry delay. */
    public Duration getMaxDelay() {
        return maxDelay;
    }

    /** Sets the maximum retry delay. */
    public void setMaxDelay(Duration maxDelay) {
        this.maxDelay = maxDelay;
    }
}
