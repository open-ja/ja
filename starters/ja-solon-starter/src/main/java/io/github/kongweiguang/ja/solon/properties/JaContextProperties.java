/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import java.time.Duration;
import org.noear.solon.core.Props;

/**
 * External Solon configuration for per-turn context assembly bound under {@code ja.agent.context.*}.
 *
 * <p>Exposes {@code contributor-timeout} so hosts plugging external memory or dynamic context
 * contributors can tune the per-contributor deadline without changing core defaults when unset.
 * Mirrors Spring Boot's {@code JaContextProperties} 1:1.
 *
 * @author kongweiguang
 */
public class JaContextProperties {
    private Duration contributorTimeout;

    /**
     * Binds {@code ja.agent.context.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound context properties instance
     */
    public static JaContextProperties bind(Props rootProps) {
        JaContextProperties properties = new JaContextProperties();
        if (rootProps == null) {
            return properties;
        }
        Props props = rootProps.getProp("ja.agent.context");
        if (props == null || props.isEmpty()) {
            return properties;
        }
        properties.setContributorTimeout(PropsBindingSupport.readDuration(
                props,
                properties.getContributorTimeout(),
                "contributorTimeout",
                "contributor-timeout"));
        return properties;
    }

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
