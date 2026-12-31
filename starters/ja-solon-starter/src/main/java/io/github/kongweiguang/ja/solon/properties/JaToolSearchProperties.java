/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import org.noear.solon.core.Props;

/**
 * External Solon configuration for deferred tool search bound under {@code ja.agent.tool-search.*}.
 *
 * @author kongweiguang
 */
public class JaToolSearchProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaToolSearchPropertiesBase {
    /**
     * Binds {@code ja.agent.tool-search.*} (and camelCase {@code ja.agent.toolSearch.*}) keys
     * from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound tool-search properties instance
     */
    public static JaToolSearchProperties bind(Props rootProps) {
        JaToolSearchProperties properties = new JaToolSearchProperties();
        if (rootProps == null) {
            return properties;
        }
        bindSlice(rootProps.getProp("ja.agent.tool-search"), properties);
        bindSlice(rootProps.getProp("ja.agent.toolSearch"), properties);
        return properties;
    }

    /** Binds keys from an already-scoped tool-search properties slice. */
    private static void bindSlice(Props props, JaToolSearchProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(PropsBindingSupport.readBoolean(props, target.isEnabled(), "enabled"));
        target.setDefaultLimit(PropsBindingSupport.readInt(
                props, target.getDefaultLimit(), "defaultLimit", "default-limit"));
        target.setMaxLimit(PropsBindingSupport.readInt(
                props, target.getMaxLimit(), "maxLimit", "max-limit"));
    }
}
