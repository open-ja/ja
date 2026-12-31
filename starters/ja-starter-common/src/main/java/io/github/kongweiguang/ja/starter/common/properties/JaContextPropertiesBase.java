/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import java.time.Duration;

/**
 * Per-turn context assembly configuration bound under {@code ja.agent.context.*}.
 *
 * @author kongweiguang
 */
public class JaContextPropertiesBase {
    private Duration contributorTimeout;

    /**
     * Returns the optional positive timeout applied to each {@code ContextContributor} invocation,
     * or {@code null} to retain the core five-second default.
     */
    public Duration getContributorTimeout() {
        return contributorTimeout;
    }

    /** Sets the optional positive timeout applied to each {@code ContextContributor} invocation. */
    public void setContributorTimeout(Duration contributorTimeout) {
        this.contributorTimeout = contributorTimeout;
    }
}
