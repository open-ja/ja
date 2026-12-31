/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import org.noear.solon.core.Props;

/**
 * External Solon configuration for per-turn context assembly bound under {@code ja.agent.context.*}.
 *
 * @author kongweiguang
 */
public class JaContextProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaContextPropertiesBase {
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
}
