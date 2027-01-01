/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Policy validating outbound MCP HTTP endpoints before any network request is dispatched.
 *
 * <p>The default policy requires an absolute HTTP(S) URI so local development and internal service
 * deployments continue working unchanged. Deployments connecting to configurable endpoints can
 * compose {@link #allowHosts(Set)} or {@link #rejectPrivateAddresses()} to block SSRF targets
 * before socket creation.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface McpEndpointPolicy {
    /** Validates {@code endpoint} and throws {@link JaException} when rejected. */
    void validate(URI endpoint);

    /** Returns the default policy permitting any absolute {@code http} or {@code https} URI. */
    static McpEndpointPolicy allowAbsoluteHttp() {
        return McpEndpointPolicy::requireAbsoluteHttp;
    }

    /**
     * Returns a policy permitting only exact hostnames (case-insensitive) over absolute HTTP(S).
     *
     * @param allowedHosts non-empty set of permitted hostnames or IP literals
     */
    static McpEndpointPolicy allowHosts(Set<String> allowedHosts) {
        Objects.requireNonNull(allowedHosts, "allowedHosts");
        Set<String> normalized = allowedHosts.stream()
                .filter(Objects::nonNull)
                .map(String::trim)
                .filter(host -> !host.isEmpty())
                .map(host -> host.toLowerCase(Locale.ROOT))
                .collect(Collectors.toUnmodifiableSet());
        if (normalized.isEmpty()) {
            throw JaException.invalidArgument("Allowed MCP host set cannot be empty");
        }
        return endpoint -> {
            requireAbsoluteHttp(endpoint);
            String host = requireHost(endpoint).toLowerCase(Locale.ROOT);
            if (!normalized.contains(host)) {
                throw JaException.invalidArgument("MCP endpoint host is not allowed: " + host);
            }
        };
    }

    /**
     * Validates a resolved IP address before socket connection when supported by this policy,
     * eliminating DNS-rebinding TOCTOU windows inside HTTP clients.
     */
    default void validateResolvedAddress(String host, InetAddress address) {
    }

    /**
     * Returns a policy rejecting loopback, link-local, site-local, multicast, unspecified, CGNAT,
     * benchmark, documentation, NAT64, Teredo, 6to4, and IPv6 ULA addresses both before dispatch
     * and at socket DNS resolution time.
     */
    static McpEndpointPolicy rejectPrivateAddresses() {
        return new McpEndpointPolicy() {
            @Override
            public void validate(URI endpoint) {
                requireAbsoluteHttp(endpoint);
                String host = requireHost(endpoint);
                if ("localhost".equalsIgnoreCase(host)
                        || host.toLowerCase(Locale.ROOT).endsWith(".localhost")) {
                    throw JaException.invalidArgument("MCP endpoint cannot target loopback host: " + host);
                }
                final InetAddress[] addresses;
                try {
                    addresses = InetAddress.getAllByName(host);
                } catch (UnknownHostException error) {
                    throw JaException.invalidArgument(
                            "MCP endpoint host could not be resolved: " + host);
                }
                for (InetAddress address : addresses) {
                    validateResolvedAddress(host, address);
                }
            }

            @Override
            public void validateResolvedAddress(String host, InetAddress address) {
                if (isPrivateOrReserved(address)) {
                    throw JaException.invalidArgument(
                            "MCP endpoint resolves to a forbidden private or reserved address: " + host);
                }
            }
        };
    }

    /** Ensures {@code endpoint} is an absolute HTTP or HTTPS URI. */
    static void requireAbsoluteHttp(URI endpoint) {
        Objects.requireNonNull(endpoint, "endpoint");
        String scheme = endpoint.getScheme();
        if ("stdio".equalsIgnoreCase(scheme)) {
            throw JaException.invalidArgument(
                    "MCP stdio endpoint cannot be used with StreamableHttpMcpClient; "
                            + "use McpExtension.stdio(...) or StdioMcpClient instead");
        }
        if (!endpoint.isAbsolute()
                || scheme == null
                || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw JaException.invalidArgument(
                    "MCP Streamable HTTP endpoint must be an absolute HTTP(S) URI");
        }
    }

    /** Ensures {@code endpoint} specifies a non-blank host component. */
    private static String requireHost(URI endpoint) {
        String host = endpoint.getHost();
        if (host == null || host.isBlank()) {
            throw JaException.invalidArgument("MCP endpoint URI must specify a host");
        }
        return host;
    }

    /** Checks full IANA special-purpose IPv4 and IPv6 ranges to mitigate SSRF bypasses. */
    static boolean isPrivateOrReserved(InetAddress address) {
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }
        byte[] bytes = address.getAddress();
        if (bytes.length == 4) {
            return isReservedIpv4(bytes);
        }
        if (bytes.length == 16) {
            return isReservedIpv6(bytes);
        }
        return false;
    }

    private static boolean isReservedIpv4(byte[] b) {
        int a = b[0] & 0xFF;
        int c = b[1] & 0xFF;
        int d = b[2] & 0xFF;
        return a == 0                                          // 0.0.0.0/8 ("this host")
                || a == 10                                     // 10.0.0.0/8
                || (a == 100 && c >= 64 && c <= 127)           // 100.64.0.0/10 (CGNAT)
                || a == 127                                    // 127.0.0.0/8
                || (a == 169 && c == 254)                      // 169.254.0.0/16
                || (a == 172 && c >= 16 && c <= 31)            // 172.16.0.0/12
                || (a == 192 && c == 0 && d == 0)              // 192.0.0.0/24
                || (a == 192 && c == 0 && d == 2)              // 192.0.2.0/24 (TEST-NET-1)
                || (a == 192 && c == 168)                      // 192.168.0.0/16
                || (a == 198 && (c == 18 || c == 19))          // 198.18.0.0/15 (benchmark)
                || (a == 198 && c == 51 && d == 100)           // 198.51.100.0/24
                || (a == 203 && c == 0 && d == 113)            // 203.0.113.0/24
                || a >= 224;                                   // 224.0.0.0/4 multicast + 240.0.0.0/4 + broadcast
    }

    private static boolean isReservedIpv6(byte[] b) {
        int b0 = b[0] & 0xFF;
        int b1 = b[1] & 0xFF;
        // fc00::/7 (ULA), fe80::/10 (link-local), fec0::/10 (site-local), ff00::/8 (multicast)
        if ((b0 & 0xFE) == 0xFC || (b0 == 0xFE && (b1 & 0xC0) == 0x80) || b0 == 0xFF) {
            return true;
        }
        // ::/96 (IPv4-compatible / unspecified / loopback) and ::ffff:0:0/96 (IPv4-mapped)
        boolean first80Zero = true;
        for (int i = 0; i < 10; i++) {
            if (b[i] != 0) {
                first80Zero = false;
                break;
            }
        }
        if (first80Zero) {
            int w10 = b[10] & 0xFF;
            int w11 = b[11] & 0xFF;
            if ((w10 == 0 && w11 == 0) || (w10 == 0xFF && w11 == 0xFF)) {
                return true;
            }
        }
        // 64:ff9b::/96 and 64:ff9b:1::/48 (NAT64)
        if (b0 == 0x00 && b1 == 0x64 && (b[2] & 0xFF) == 0xFF && (b[3] & 0xFF) == 0x9B) {
            return true;
        }
        // 100::/64 (discard prefix)
        if (b0 == 0x01 && b1 == 0x00 && b[2] == 0 && b[3] == 0 && b[4] == 0 && b[5] == 0 && b[6] == 0 && b[7] == 0) {
            return true;
        }
        // 2001::/32 (Teredo) and 2001:db8::/32 (documentation)
        if (b0 == 0x20 && b1 == 0x01) {
            int b2 = b[2] & 0xFF;
            int b3 = b[3] & 0xFF;
            if ((b2 == 0x00 && b3 == 0x00) || (b2 == 0x0D && b3 == 0xB8)) {
                return true;
            }
        }
        // 2002::/16 (6to4 embedding IPv4)
        return b0 == 0x20 && b1 == 0x02;
    }
}
