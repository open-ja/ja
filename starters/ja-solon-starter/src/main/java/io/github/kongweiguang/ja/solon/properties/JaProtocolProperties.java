/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import org.noear.solon.core.Props;

/**
 * External Solon configuration for optional wire protocol adapters bound under
 * {@code ja.agent.protocol.*}.
 *
 * @author kongweiguang
 */
public class JaProtocolProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaProtocolPropertiesBase {
    /**
     * Binds {@code ja.agent.protocol.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound protocol properties instance
     */
    public static JaProtocolProperties bind(Props rootProps) {
        JaProtocolProperties properties = new JaProtocolProperties();
        if (rootProps == null) {
            return properties;
        }
        Props props = rootProps.getProp("ja.agent.protocol");
        if (props == null || props.isEmpty()) {
            return properties;
        }
        properties.setEnabled(PropsBindingSupport.readBoolean(
                props, properties.isEnabled(), "enabled"));
        properties.setIncludeReasoning(PropsBindingSupport.readBoolean(
                props, properties.isIncludeReasoning(), "includeReasoning", "include-reasoning"));
        properties.setIncludeUsage(PropsBindingSupport.readBoolean(
                props, properties.isIncludeUsage(), "includeUsage", "include-usage"));
        properties.setEmitToolResultsAsText(PropsBindingSupport.readBoolean(
                props,
                properties.isEmitToolResultsAsText(),
                "emitToolResultsAsText",
                "emit-tool-results-as-text"));
        properties.setAllowRemoteMediaUrls(PropsBindingSupport.readBoolean(
                props,
                properties.isAllowRemoteMediaUrls(),
                "allowRemoteMediaUrls",
                "allow-remote-media-urls"));
        properties.setMaxInlineBytes(PropsBindingSupport.readLong(
                props, properties.getMaxInlineBytes(), "maxInlineBytes", "max-inline-bytes"));
        return properties;
    }
}
