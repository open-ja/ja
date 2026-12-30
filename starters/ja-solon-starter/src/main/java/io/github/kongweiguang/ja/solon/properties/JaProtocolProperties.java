/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import org.noear.solon.core.Props;

/**
 * External Solon configuration for optional wire protocol adapters bound under
 * {@code ja.agent.protocol.*}.
 *
 * <p>Avoids direct type references to optional {@code ja-protocol} classes so property binding
 * remains safe even when {@code ja-protocol} is absent from the classpath. Mirrors Spring Boot's
 * {@code JaProtocolProperties} 1:1.
 *
 * @author kongweiguang
 */
public class JaProtocolProperties {
    /** Default decoded inline media payload ceiling (20 MiB), matching {@code ProtocolMediaPolicy}. */
    public static final long DEFAULT_MAX_INLINE_BYTES = 20L * 1024L * 1024L;

    private boolean enabled = true;
    private boolean includeReasoning = true;
    private boolean includeUsage = true;
    private boolean emitToolResultsAsText;
    private boolean allowRemoteMediaUrls;
    private long maxInlineBytes = DEFAULT_MAX_INLINE_BYTES;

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

    /** Returns whether protocol adapter auto-configuration is active when {@code ja-protocol} is present. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether protocol adapter auto-configuration is active. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns whether outbound protocol streams and responses include reasoning/thinking content. */
    public boolean isIncludeReasoning() {
        return includeReasoning;
    }

    /** Sets whether outbound protocol streams and responses include reasoning/thinking content. */
    public void setIncludeReasoning(boolean includeReasoning) {
        this.includeReasoning = includeReasoning;
    }

    /** Returns whether outbound protocol streams and responses include token usage statistics. */
    public boolean isIncludeUsage() {
        return includeUsage;
    }

    /** Sets whether outbound protocol streams and responses include token usage statistics. */
    public void setIncludeUsage(boolean includeUsage) {
        this.includeUsage = includeUsage;
    }

    /** Returns whether internal tool execution results are echoed as assistant text deltas. */
    public boolean isEmitToolResultsAsText() {
        return emitToolResultsAsText;
    }

    /** Sets whether internal tool execution results are echoed as assistant text deltas. */
    public void setEmitToolResultsAsText(boolean emitToolResultsAsText) {
        this.emitToolResultsAsText = emitToolResultsAsText;
    }

    /** Returns whether inbound requests may reference remote {@code http://} or {@code https://} media URLs. */
    public boolean isAllowRemoteMediaUrls() {
        return allowRemoteMediaUrls;
    }

    /** Sets whether inbound requests may reference remote media URLs (fail-closed {@code false} by default). */
    public void setAllowRemoteMediaUrls(boolean allowRemoteMediaUrls) {
        this.allowRemoteMediaUrls = allowRemoteMediaUrls;
    }

    /** Returns the strictly positive byte ceiling enforced on decoded inline base64 media payloads. */
    public long getMaxInlineBytes() {
        return maxInlineBytes;
    }

    /** Sets the strictly positive byte ceiling enforced on decoded inline base64 media payloads. */
    public void setMaxInlineBytes(long maxInlineBytes) {
        this.maxInlineBytes = maxInlineBytes;
    }
}
