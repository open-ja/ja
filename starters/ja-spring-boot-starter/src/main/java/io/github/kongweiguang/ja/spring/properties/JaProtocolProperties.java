/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * External Spring Boot configuration for optional wire protocol adapters bound under
 * {@code ja.agent.protocol.*}.
 *
 * <p>Avoids direct type references to optional {@code ja-protocol} classes so property binding
 * metadata remains safe even when {@code ja-protocol} is absent from the classpath.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent.protocol")
public class JaProtocolProperties {
    /** Default decoded inline media payload ceiling (20 MiB), matching {@code ProtocolMediaPolicy}. */
    public static final long DEFAULT_MAX_INLINE_BYTES = 20L * 1024L * 1024L;

    private boolean enabled = true;
    private boolean includeReasoning = true;
    private boolean includeUsage = true;
    private boolean emitToolResultsAsText;
    private boolean allowRemoteMediaUrls;
    private long maxInlineBytes = DEFAULT_MAX_INLINE_BYTES;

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
