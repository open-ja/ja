/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * External Spring Boot configuration for per-turn context assembly bound under
 * {@code ja.agent.context.*}.
 *
 * <p>Exposes {@code contributor-timeout} so hosts plugging external memory or dynamic context
 * contributors can tune the per-contributor deadline without changing core defaults when unset.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent.context")
public class JaContextProperties {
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
