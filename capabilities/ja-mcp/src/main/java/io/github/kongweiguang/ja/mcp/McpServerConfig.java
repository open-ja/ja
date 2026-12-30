/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable connection and safety policy for one MCP server.
 *
 * @author kongweiguang
 * @param id stable server identity used for diagnostics and default tool names
 * @param endpoint Streamable HTTP endpoint or opaque stdio identity
 * @param headers additional HTTP headers, such as authorization metadata
 * @param timeout maximum time allowed for one transport operation
 * @param requiresApproval whether calls through the adapter require explicit approval
 * @param toolPrefix optional model-facing prefix; blank values mean no custom prefix
 * @param includeUserInSessionScope whether {@code userId} participates in remote MCP session
 *     isolation alongside {@code serverId}, {@code tenantId}, and credential scope hash
 * @param deferTools whether adapted tools from this server start deferred for on-demand discovery
 *     through {@code tool_search}
 * @param trustReadOnlyAnnotations whether server-supplied {@code readOnlyHint} annotations may be
 *     trusted; defaults to {@code false} (fail-closed)
 */
public record McpServerConfig(
        String id,
        URI endpoint,
        Map<String, String> headers,
        Duration timeout,
        boolean requiresApproval,
        String toolPrefix,
        boolean includeUserInSessionScope,
        boolean deferTools,
        boolean trustReadOnlyAnnotations) {
    /** Default per-operation timeout which keeps a broken optional server bounded. */
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30L);

    private static final char[] UPPER_HEX = "0123456789ABCDEF".toCharArray();

    /** Validates the configuration and takes defensive snapshots of mutable values. */
    public McpServerConfig {
        Objects.requireNonNull(id, "id");
        if (id.isBlank()) {
            throw JaException.invalidArgument("MCP server id cannot be blank");
        }
        Objects.requireNonNull(endpoint, "endpoint");
        headers = copyHeaders(Objects.requireNonNull(headers, "headers"));
        timeout = Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw JaException.invalidArgument("MCP server timeout must be positive");
        }
        toolPrefix = toolPrefix == null || toolPrefix.isBlank() ? null : toolPrefix.trim();
    }

    /**
     * Creates a Streamable HTTP configuration with secure defaults (approval required, eager tool
     * exposure, and fail-closed annotation trust).
     */
    public static McpServerConfig http(String id, URI endpoint) {
        return builder(id, endpoint).build();
    }

    /**
     * Creates a stdio configuration with secure defaults and an opaque percent-encoded identity
     * URI.
     */
    public static McpServerConfig stdio(String id) {
        return stdioBuilder(id).build();
    }

    /**
     * Starts a fluent builder for one MCP server endpoint initialized with secure defaults.
     *
     * <p>Using a builder instead of telescoping constructors keeps optional security flags
     * ({@code requiresApproval}, {@code includeUserInSessionScope}, {@code deferTools},
     * {@code trustReadOnlyAnnotations}) self-documenting at every call site.
     */
    public static Builder builder(String id, URI endpoint) {
        return new Builder(
                Objects.requireNonNull(id, "id"),
                Objects.requireNonNull(endpoint, "endpoint"));
    }

    /**
     * Starts a fluent builder for a stdio server whose opaque endpoint contains only the
     * percent-encoded id.
     *
     * <p>UTF-8 bytes outside the RFC 3986 unreserved set are encoded with uppercase hex, preventing
     * command, environment, and filesystem data from acquiring URI semantics.
     */
    public static Builder stdioBuilder(String id) {
        if (id == null || id.isBlank()) {
            throw JaException.invalidArgument("MCP server id cannot be null or blank");
        }
        return new Builder(id, URI.create("stdio:" + percentEncode(id)));
    }

    /** Returns a mutable builder pre-populated with every field of this configuration. */
    public Builder toBuilder() {
        return new Builder(id, endpoint)
                .headers(headers)
                .timeout(timeout)
                .requiresApproval(requiresApproval)
                .toolPrefix(toolPrefix)
                .includeUserInSessionScope(includeUserInSessionScope)
                .deferTools(deferTools)
                .trustReadOnlyAnnotations(trustReadOnlyAnnotations);
    }

    /**
     * Returns a copy of this configuration with deferred tool discovery enabled or disabled.
     *
     * <p>Deferring large MCP catalogs avoids bloating the initial model tool list while keeping
     * all other server identity, header, and session scoping settings unchanged.
     */
    public McpServerConfig withDeferTools(boolean deferTools) {
        return new McpServerConfig(
                id,
                endpoint,
                headers,
                timeout,
                requiresApproval,
                toolPrefix,
                includeUserInSessionScope,
                deferTools,
                trustReadOnlyAnnotations);
    }

    /**
     * Returns a copy of this configuration controlling whether server-supplied
     * {@code readOnlyHint} annotations may be trusted.
     *
     * <p>Kept opt-in ({@code false} by default) so untrusted remote MCP servers cannot self-declare
     * read-only status without explicit operator authorization.
     */
    public McpServerConfig withTrustReadOnlyAnnotations(boolean trustReadOnlyAnnotations) {
        return new McpServerConfig(
                id,
                endpoint,
                headers,
                timeout,
                requiresApproval,
                toolPrefix,
                includeUserInSessionScope,
                deferTools,
                trustReadOnlyAnnotations);
    }

    /** Returns a redacted representation exposing header names only, never credential values or URI secrets. */
    @Override
    public String toString() {
        return "McpServerConfig["
                + "id=" + id
                + ", endpoint=" + redactEndpoint(endpoint)
                + ", headerKeys=" + headers.keySet()
                + ", timeout=" + timeout
                + ", requiresApproval=" + requiresApproval
                + ", toolPrefix=" + toolPrefix
                + ", includeUserInSessionScope=" + includeUserInSessionScope
                + ", deferTools=" + deferTools
                + ", trustReadOnlyAnnotations=" + trustReadOnlyAnnotations
                + "]";
    }

    /** Redacts embedded userinfo, query parameters, and fragments from an endpoint URI for safe diagnostics. */
    private static String redactEndpoint(URI uri) {
        String rawUserInfo = uri.getRawUserInfo();
        String rawQuery = uri.getRawQuery();
        String rawFragment = uri.getRawFragment();
        if (rawUserInfo == null && rawQuery == null && rawFragment == null) {
            return uri.toString();
        }
        StringBuilder redacted = new StringBuilder();
        if (uri.getScheme() != null) {
            redacted.append(uri.getScheme()).append(':');
        }
        if (uri.isOpaque()) {
            redacted.append(uri.getRawSchemeSpecificPart());
        } else {
            String rawAuthority = uri.getRawAuthority();
            if (rawAuthority != null) {
                redacted.append("//");
                if (rawUserInfo != null) {
                    int at = rawAuthority.lastIndexOf('@');
                    redacted.append("[redacted]@")
                            .append(at >= 0 ? rawAuthority.substring(at + 1) : rawAuthority);
                } else {
                    redacted.append(rawAuthority);
                }
            }
            if (uri.getRawPath() != null) {
                redacted.append(uri.getRawPath());
            }
            if (rawQuery != null) {
                redacted.append("?[redacted]");
            }
        }
        if (rawFragment != null) {
            redacted.append("#[redacted]");
        }
        return redacted.toString();
    }

    /** Percent-encodes every non-unreserved UTF-8 byte without introducing URI delimiters. */
    private static String percentEncode(String value) {
        StringBuilder encoded = new StringBuilder(value.length());
        for (byte byteValue : value.getBytes(StandardCharsets.UTF_8)) {
            int current = byteValue & 0xFF;
            if (current >= 'A' && current <= 'Z'
                    || current >= 'a' && current <= 'z'
                    || current >= '0' && current <= '9'
                    || current == '-'
                    || current == '.'
                    || current == '_'
                    || current == '~') {
                encoded.append((char) current);
            } else {
                encoded.append('%')
                        .append(UPPER_HEX[current >>> 4])
                        .append(UPPER_HEX[current & 0x0F]);
            }
        }
        return encoded.toString();
    }

    /** Copies headers while rejecting null names and values at the trust boundary. */
    private static Map<String, String> copyHeaders(Map<String, String> source) {
        if (source.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, String> copy = new LinkedHashMap<>();
        source.forEach((name, value) -> copy.put(
                Objects.requireNonNull(name, "header name"),
                Objects.requireNonNull(value, "header value")));
        return Collections.unmodifiableMap(copy);
    }

    /**
     * Fluent builder for {@link McpServerConfig} with fail-closed security defaults.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private final String id;
        private final URI endpoint;
        private final LinkedHashMap<String, String> headers = new LinkedHashMap<>();
        private Duration timeout = DEFAULT_TIMEOUT;
        private boolean requiresApproval = true;
        private String toolPrefix;
        private boolean includeUserInSessionScope;
        private boolean deferTools;
        private boolean trustReadOnlyAnnotations;

        private Builder(String id, URI endpoint) {
            this.id = id;
            this.endpoint = endpoint;
        }

        /** Replaces all configured HTTP headers after rejecting {@code null} names and values. */
        public Builder headers(Map<String, String> headers) {
            Objects.requireNonNull(headers, "headers");
            LinkedHashMap<String, String> validated = new LinkedHashMap<>();
            headers.forEach((name, value) -> validated.put(
                    Objects.requireNonNull(name, "header name"),
                    Objects.requireNonNull(value, "header value")));
            this.headers.clear();
            this.headers.putAll(validated);
            return this;
        }

        /** Adds or overwrites one HTTP header after rejecting {@code null} names and values. */
        public Builder header(String name, String value) {
            this.headers.put(
                    Objects.requireNonNull(name, "header name"),
                    Objects.requireNonNull(value, "header value"));
            return this;
        }

        /** Sets the positive per-operation transport timeout. */
        public Builder timeout(Duration timeout) {
            this.timeout = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        /** Sets whether adapted tools require explicit human approval before execution. */
        public Builder requiresApproval(boolean requiresApproval) {
            this.requiresApproval = requiresApproval;
            return this;
        }

        /** Sets an optional model-facing prefix; blank values normalize to {@code null}. */
        public Builder toolPrefix(String toolPrefix) {
            this.toolPrefix = toolPrefix;
            return this;
        }

        /** Sets whether {@code userId} participates in remote MCP session isolation. */
        public Builder includeUserInSessionScope(boolean includeUserInSessionScope) {
            this.includeUserInSessionScope = includeUserInSessionScope;
            return this;
        }

        /** Sets whether adapted tools start deferred for discovery via {@code tool_search}. */
        public Builder deferTools(boolean deferTools) {
            this.deferTools = deferTools;
            return this;
        }

        /** Sets whether remote {@code readOnlyHint} annotations may be trusted (default {@code false}). */
        public Builder trustReadOnlyAnnotations(boolean trustReadOnlyAnnotations) {
            this.trustReadOnlyAnnotations = trustReadOnlyAnnotations;
            return this;
        }

        /** Builds and validates an immutable {@link McpServerConfig}. */
        public McpServerConfig build() {
            return new McpServerConfig(
                    id,
                    endpoint,
                    headers,
                    timeout,
                    requiresApproval,
                    toolPrefix,
                    includeUserInSessionScope,
                    deferTools,
                    trustReadOnlyAnnotations);
        }
    }
}
