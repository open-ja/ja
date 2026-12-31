/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;

/**
 * Shared fail-closed media validation guard enforcing inline Base64 OOM ceilings and SSRF remote
 * URL restrictions uniformly across every {@code ja-protocol} request converter.
 *
 * <p>Validates Base64 string lengths before allocating decoded byte arrays, rejects empty or
 * zero-byte payloads, and parses literal IPv4/IPv6 addresses without triggering DNS lookups so
 * loopback, link-local, RFC1918 private, unspecified, multicast, and IPv6 ULA targets are blocked
 * even when {@link ProtocolMediaPolicy#allowRemoteMediaUrls()} is enabled.
 *
 * @author kongweiguang
 */
public final class ProtocolMediaGuard {
    private static final String DATA_URL_PREFIX = "data:";
    private static final String BASE64_MARKER = ";base64,";
    private static final long MAX_SAFE_INLINE_BYTES = (Long.MAX_VALUE / 4L) * 3L - 2L;

    private ProtocolMediaGuard() {
    }

    /**
     * Parsed components of a validated {@code data:<mime>;base64,<payload>} URI.
     *
     * @author kongweiguang
     * @param mimeType normalized lowercase MIME type
     * @param compactBase64 whitespace-stripped validated Base64 payload
     */
    public record ParsedDataUri(String mimeType, String compactBase64) {
        /** Rejects blank MIME types or Base64 payloads. */
        public ParsedDataUri {
            if (mimeType == null || mimeType.isBlank()) {
                throw JaException.invalidAttachment("Data URI MIME type cannot be blank");
            }
            if (compactBase64 == null || compactBase64.isBlank()) {
                throw JaException.invalidAttachment("Data URI Base64 payload cannot be blank");
            }
        }
    }

    /**
     * Strips whitespace, guards against oversized Base64 allocations prior to decoding, decodes to
     * verify syntax and exact byte bounds, and rejects zero-byte payloads.
     *
     * @param rawBase64 raw caller-supplied Base64 text
     * @param maxInlineBytes strictly positive byte limit from {@link ProtocolMediaPolicy}
     * @param mediaLabel diagnostic label identifying the media kind (for example {@code "image"})
     * @return whitespace-stripped Base64 payload guaranteed to decode within {@code maxInlineBytes}
     */
    public static String validateInlineBase64(
            String rawBase64, long maxInlineBytes, String mediaLabel) {
        if (maxInlineBytes <= 0L) {
            throw JaException.invalidArgument("maxInlineBytes must be positive");
        }
        String label = mediaLabel == null || mediaLabel.isBlank() ? "Inline media" : mediaLabel;
        if (rawBase64 == null) {
            throw JaException.invalidAttachment(label + " base64 payload cannot be null");
        }
        long maxBase64Chars = computeMaxBase64Chars(maxInlineBytes);
        int length = rawBase64.length();
        long nonWhitespaceChars = 0L;
        boolean hasWhitespace = false;
        for (int index = 0; index < length; index++) {
            if (Character.isWhitespace(rawBase64.charAt(index))) {
                hasWhitespace = true;
            } else {
                nonWhitespaceChars++;
                if (nonWhitespaceChars > maxBase64Chars) {
                    throw JaException.attachmentTooLarge(
                            label + " exceeds maxInlineBytes (" + maxInlineBytes + ")");
                }
            }
        }
        if (nonWhitespaceChars == 0L) {
            throw JaException.invalidAttachment(label + " base64 payload cannot be empty");
        }
        String compact;
        if (!hasWhitespace) {
            compact = rawBase64;
        } else {
            StringBuilder builder = new StringBuilder((int) nonWhitespaceChars);
            for (int index = 0; index < length; index++) {
                char ch = rawBase64.charAt(index);
                if (!Character.isWhitespace(ch)) {
                    builder.append(ch);
                }
            }
            compact = builder.toString();
        }
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(compact);
        } catch (IllegalArgumentException error) {
            throw JaException.invalidAttachment("Invalid base64 " + label + " payload", error);
        }
        if (decoded.length == 0) {
            throw JaException.invalidAttachment(label + " payload decoded to zero bytes");
        }
        if (decoded.length > maxInlineBytes) {
            throw JaException.attachmentTooLarge(
                    label + " exceeds maxInlineBytes (" + maxInlineBytes + ")");
        }
        return compact;
    }

    /**
     * Parses and validates a {@code data:<mime>;base64,<payload>} URI against {@code policy}.
     *
     * @param dataUri raw data URI string
     * @param fallbackMimeType optional MIME type used when the URI header omits one
     * @param policy active media security policy
     * @param mediaLabel diagnostic label for error reporting
     * @return validated MIME type and compact Base64 payload
     */
    public static ParsedDataUri parseBase64DataUri(
            String dataUri, String fallbackMimeType, ProtocolMediaPolicy policy, String mediaLabel) {
        Objects.requireNonNull(policy, "policy");
        if (dataUri == null) {
            throw JaException.invalidAttachment(
                    "Inline media data URI must use 'data:<mime>;base64,<payload>' format");
        }
        String trimmed = dataUri.stripLeading();
        if (!trimmed.regionMatches(true, 0, DATA_URL_PREFIX, 0, DATA_URL_PREFIX.length())) {
            throw JaException.invalidAttachment(
                    "Inline media data URI must use 'data:<mime>;base64,<payload>' format");
        }
        int firstComma = trimmed.indexOf(',');
        int markerIndex = indexOfIgnoreCase(trimmed, BASE64_MARKER);
        if (markerIndex < DATA_URL_PREFIX.length()
                || markerIndex + BASE64_MARKER.length() - 1 != firstComma) {
            throw JaException.invalidAttachment(
                    "Inline media data URI must use 'data:<mime>;base64,<payload>' format");
        }
        String header = trimmed.substring(DATA_URL_PREFIX.length(), markerIndex);
        int paramIndex = header.indexOf(';');
        String parsedMime = paramIndex >= 0 ? header.substring(0, paramIndex) : header;
        String effectiveMime = parsedMime.isBlank() ? fallbackMimeType : parsedMime;
        if (effectiveMime == null || effectiveMime.isBlank()) {
            throw JaException.invalidAttachment("Inline media data URI requires a MIME type");
        }
        String normalizedMime = effectiveMime.strip().toLowerCase(Locale.ROOT);
        String rawPayload = trimmed.substring(markerIndex + BASE64_MARKER.length());
        String compact = validateInlineBase64(rawPayload, policy.maxInlineBytes(), mediaLabel);
        return new ParsedDataUri(normalizedMime, compact);
    }

    /** Returns whether {@code value} begins with the {@code data:} URI scheme (case-insensitive). */
    public static boolean isDataUri(String value) {
        if (value == null) {
            return false;
        }
        String trimmed = value.stripLeading();
        return trimmed.regionMatches(true, 0, DATA_URL_PREFIX, 0, DATA_URL_PREFIX.length());
    }

    /**
     * Validates a remote media URL against {@link ProtocolMediaPolicy} and SSRF host/CIDR rules,
     * rejecting policy, scheme, and host violations uniformly as {@code INVALID_ARGUMENT}
     * (HTTP 400).
     *
     * <p>Blocks {@code file://} and all non-{@code http(s)} schemes, embedded userinfo, local or
     * internal DNS suffixes ({@code localhost}, {@code .local}, {@code .internal}, metadata hosts),
     * non-canonical numeric IP obfuscations, and literal IPv4/IPv6 addresses in loopback,
     * link-local, RFC1918 private, unspecified, multicast, CGNAT, IPv6 ULA, IPv4-translated, or
     * NAT64 ranges.
     *
     * @param rawUrl caller-supplied remote URL
     * @param policy active media security policy
     * @return validated {@link URI}
     */
    /** Injectable DNS resolver enabling deterministic SSRF tests without live network lookups. */
    @FunctionalInterface
    interface HostAddressResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    public static URI validateRemoteMediaUrl(String rawUrl, ProtocolMediaPolicy policy) {
        return validateRemoteMediaUrl(rawUrl, policy, InetAddress::getAllByName);
    }

    /** Validates a remote media URL using the supplied {@link HostAddressResolver}. */
    static URI validateRemoteMediaUrl(
            String rawUrl, ProtocolMediaPolicy policy, HostAddressResolver resolver) {
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(resolver, "resolver");
        if (rawUrl == null || rawUrl.isBlank()) {
            throw JaException.invalidArgument("Remote media URL cannot be blank");
        }
        String trimmed = rawUrl.strip();
        if (trimmed.regionMatches(true, 0, "file:", 0, 5)) {
            throw JaException.invalidArgument("file:// media URLs are not permitted");
        }
        if (!policy.allowRemoteMediaUrls()) {
            throw JaException.invalidArgument(
                    "Remote media URLs are disabled by ProtocolMediaPolicy");
        }
        URI uri;
        try {
            uri = URI.create(trimmed);
        } catch (IllegalArgumentException error) {
            throw JaException.invalidArgument("Malformed remote media URL");
        }
        String scheme = uri.getScheme();
        if (scheme == null
                || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
            throw JaException.invalidArgument(
                    "Unsupported remote media URL scheme: " + (scheme == null ? "<none>" : scheme));
        }
        if (uri.getRawUserInfo() != null || uri.getUserInfo() != null) {
            throw JaException.invalidArgument(
                    "Remote media URL must not contain embedded userinfo");
        }
        String rawHost = uri.getHost();
        if (rawHost == null || rawHost.isBlank()) {
            throw JaException.invalidArgument("Remote media URL must include a host");
        }
        if (isBlockedHost(rawHost, resolver, false)) {
            throw JaException.invalidArgument("Blocked remote media URL host");
        }
        return uri;
    }

    /** Computes the exact maximum Base64 character count for {@code maxInlineBytes} without overflow. */
    static long computeMaxBase64Chars(long maxInlineBytes) {
        if (maxInlineBytes > MAX_SAFE_INLINE_BYTES) {
            return Long.MAX_VALUE;
        }
        return ((maxInlineBytes + 2L) / 3L) * 4L;
    }

    /** Evaluates hostname suffix rules, literal IP CIDR blocks, and DNS-resolved IP blocks. */
    static boolean isBlockedHost(String rawHost) {
        return isBlockedHost(rawHost, InetAddress::getAllByName, false);
    }

    /** Evaluates hostname suffix rules, literal IP blocks, and DNS-resolved addresses. */
    static boolean isBlockedHost(
            String rawHost, HostAddressResolver resolver, boolean failClosedOnDnsError) {
        String host = rawHost.strip().toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]") && host.length() >= 2) {
            host = host.substring(1, host.length() - 1);
        }
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (host.isEmpty()) {
            return true;
        }
        if ("localhost".equals(host)
                || host.endsWith(".localhost")
                || host.endsWith(".local")
                || host.endsWith(".internal")
                || host.endsWith(".nip.io")
                || host.endsWith(".sslip.io")
                || host.endsWith(".xip.io")
                || "localtest.me".equals(host)
                || host.endsWith(".localtest.me")
                || "lvh.me".equals(host)
                || host.endsWith(".lvh.me")
                || "metadata".equals(host)
                || "metadata.goog".equals(host)
                || "instance-data".equals(host)) {
            return true;
        }
        if (host.indexOf(':') >= 0) {
            return isBlockedIpv6Literal(host);
        }
        if (looksLikeNumericHost(host)) {
            byte[] ipv4 = parseCanonicalIpv4(host);
            if (ipv4 == null) {
                // Reject obfuscated numeric IP literals (decimal integer, hex, octal, short-form).
                return true;
            }
            return isBlockedIpBytes(ipv4);
        }
        try {
            InetAddress[] resolved = resolver.resolve(host);
            if (resolved != null) {
                for (InetAddress address : resolved) {
                    if (address != null && isBlockedIpBytes(address.getAddress())) {
                        return true;
                    }
                }
            }
            return false;
        } catch (UnknownHostException error) {
            return failClosedOnDnsError;
        }
    }

    /** Parses a bracket-stripped IPv6 literal without DNS and checks restricted CIDR ranges. */
    private static boolean isBlockedIpv6Literal(String host) {
        int zoneIndex = host.indexOf('%');
        String literal = zoneIndex >= 0 ? host.substring(0, zoneIndex) : host;
        byte[] bytes = parseIpv6Bytes(literal);
        if (bytes == null) {
            return true;
        }
        return isBlockedIpBytes(bytes);
    }

    /** Checks an IPv4 (4-byte) or IPv6 (16-byte) address against all non-public/SSRF ranges. */
    private static boolean isBlockedIpBytes(byte[] rawBytes) {
        InetAddress address;
        try {
            address = InetAddress.getByAddress(rawBytes);
        } catch (UnknownHostException error) {
            return true;
        }
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }
        byte[] normalized = address.getAddress();
        if (normalized.length == 4) {
            return isBlockedIpv4Bytes(normalized);
        }
        if (normalized.length == 16) {
            int b0 = normalized[0] & 0xFF;
            // IPv6 Unique Local Addresses (fc00::/7).
            if ((b0 & 0xFE) == 0xFC) {
                return true;
            }
            // IPv4-compatible IPv6 (::a.b.c.d) with 12 leading zero bytes.
            if (allZero(normalized, 0, 12)) {
                byte[] embedded = new byte[] {
                        normalized[12], normalized[13], normalized[14], normalized[15]
                };
                return isBlockedIpBytes(embedded);
            }
            // IPv4-translated IPv6 (::ffff:0:0/96, RFC 2765 SIIT).
            if (allZero(normalized, 0, 8)
                    && (normalized[8] & 0xFF) == 0xFF
                    && (normalized[9] & 0xFF) == 0xFF
                    && normalized[10] == 0
                    && normalized[11] == 0) {
                return true;
            }
            // RFC 8215 local-use NAT64 prefix (64:ff9b:1::/48).
            if (normalized[0] == 0x00
                    && normalized[1] == 0x64
                    && (normalized[2] & 0xFF) == 0xFF
                    && (normalized[3] & 0xFF) == 0x9B
                    && normalized[4] == 0x00
                    && normalized[5] == 0x01) {
                return true;
            }
            // NAT64 well-known prefix (64:ff9b::/96).
            if (normalized[0] == 0x00
                    && normalized[1] == 0x64
                    && (normalized[2] & 0xFF) == 0xFF
                    && (normalized[3] & 0xFF) == 0x9B
                    && allZero(normalized, 4, 12)) {
                byte[] embedded = new byte[] {
                        normalized[12], normalized[13], normalized[14], normalized[15]
                };
                return isBlockedIpBytes(embedded);
            }
        }
        return false;
    }

    /** Checks additional non-routable IPv4 CIDR ranges beyond {@link InetAddress} predicates. */
    private static boolean isBlockedIpv4Bytes(byte[] bytes) {
        int b0 = bytes[0] & 0xFF;
        int b1 = bytes[1] & 0xFF;
        // 0.0.0.0/8 ("this network")
        if (b0 == 0) {
            return true;
        }
        // 100.64.0.0/10 (Carrier-Grade NAT / shared address space)
        if (b0 == 100 && (b1 & 0xC0) == 64) {
            return true;
        }
        // 198.18.0.0/15 (network interconnect benchmarking)
        if (b0 == 198 && (b1 == 18 || b1 == 19)) {
            return true;
        }
        // 240.0.0.0/4 (reserved & limited broadcast 255.255.255.255)
        return b0 >= 240;
    }

    /**
     * Detects hostnames whose labels are purely numeric/hex/octal so non-canonical IPv4 forms such
     * as {@code 2130706433}, {@code 0x7f000001}, {@code 0177.0.0.1}, or {@code 127.1} cannot
     * bypass dotted-quad validation.
     */
    private static boolean looksLikeNumericHost(String host) {
        String[] labels = host.split("\\.", -1);
        if (labels.length == 0 || labels.length > 4) {
            return false;
        }
        for (String label : labels) {
            if (label.isEmpty()) {
                return true;
            }
            if (!isNumericOrHexLabel(label)) {
                return false;
            }
        }
        return true;
    }

    /** Returns whether a label is pure decimal digits or a {@code 0x}-prefixed hex integer. */
    private static boolean isNumericOrHexLabel(String label) {
        if (label.startsWith("0x") && label.length() > 2) {
            for (int i = 2; i < label.length(); i++) {
                if (Character.digit(label.charAt(i), 16) < 0) {
                    return false;
                }
            }
            return true;
        }
        for (int i = 0; i < label.length(); i++) {
            char ch = label.charAt(i);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    /** Parses a strict canonical 4-octet decimal IPv4 address (rejecting leading zeros). */
    private static byte[] parseCanonicalIpv4(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        byte[] bytes = new byte[4];
        for (int i = 0; i < 4; i++) {
            String octet = parts[i];
            if (octet.isEmpty() || octet.length() > 3 || (octet.length() > 1 && octet.charAt(0) == '0')) {
                return null;
            }
            int value = 0;
            for (int j = 0; j < octet.length(); j++) {
                char ch = octet.charAt(j);
                if (ch < '0' || ch > '9') {
                    return null;
                }
                value = value * 10 + (ch - '0');
            }
            if (value > 255) {
                return null;
            }
            bytes[i] = (byte) value;
        }
        return bytes;
    }

    /** Parses a standard RFC 4291 IPv6 literal (including {@code ::} and embedded IPv4) into 16 bytes. */
    private static byte[] parseIpv6Bytes(String literal) {
        if (literal.isEmpty()) {
            return null;
        }
        int doubleColon = literal.indexOf("::");
        if (doubleColon >= 0 && literal.indexOf("::", doubleColon + 2) >= 0) {
            return null;
        }
        String leftPart = doubleColon >= 0 ? literal.substring(0, doubleColon) : literal;
        String rightPart = doubleColon >= 0 ? literal.substring(doubleColon + 2) : "";

        int[] leftGroups = parseIpv6Side(leftPart, doubleColon < 0);
        if (leftGroups == null) {
            return null;
        }
        int[] rightGroups = doubleColon >= 0 ? parseIpv6Side(rightPart, true) : new int[0];
        if (rightGroups == null) {
            return null;
        }

        int totalGroups = leftGroups.length + rightGroups.length;
        if (doubleColon < 0) {
            if (totalGroups != 8) {
                return null;
            }
        } else if (totalGroups >= 8) {
            return null;
        }

        byte[] result = new byte[16];
        int bytePos = 0;
        for (int group : leftGroups) {
            result[bytePos++] = (byte) ((group >>> 8) & 0xFF);
            result[bytePos++] = (byte) (group & 0xFF);
        }
        int zeroGroups = 8 - totalGroups;
        bytePos += zeroGroups * 2;
        for (int group : rightGroups) {
            result[bytePos++] = (byte) ((group >>> 8) & 0xFF);
            result[bytePos++] = (byte) (group & 0xFF);
        }
        return result;
    }

    /** Parses one half of an IPv6 literal into 16-bit hextets, supporting trailing dotted IPv4. */
    private static int[] parseIpv6Side(String side, boolean allowTrailingIpv4) {
        if (side.isEmpty()) {
            return new int[0];
        }
        String[] tokens = side.split(":", -1);
        int capacity = tokens.length + 1;
        int[] groups = new int[capacity];
        int count = 0;
        for (int i = 0; i < tokens.length; i++) {
            String token = tokens[i];
            if (token.isEmpty()) {
                return null;
            }
            if (token.indexOf('.') >= 0) {
                if (!allowTrailingIpv4 || i != tokens.length - 1) {
                    return null;
                }
                byte[] ipv4 = parseCanonicalIpv4(token);
                if (ipv4 == null) {
                    return null;
                }
                groups[count++] = ((ipv4[0] & 0xFF) << 8) | (ipv4[1] & 0xFF);
                groups[count++] = ((ipv4[2] & 0xFF) << 8) | (ipv4[3] & 0xFF);
            } else {
                if (token.length() > 4) {
                    return null;
                }
                int value = 0;
                for (int j = 0; j < token.length(); j++) {
                    int digit = Character.digit(token.charAt(j), 16);
                    if (digit < 0) {
                        return null;
                    }
                    value = (value << 4) | digit;
                }
                groups[count++] = value;
            }
        }
        int[] trimmed = new int[count];
        System.arraycopy(groups, 0, trimmed, 0, count);
        return trimmed;
    }

    /** Checks whether all bytes in {@code [from, toExclusive)} are zero. */
    private static boolean allZero(byte[] bytes, int from, int toExclusive) {
        for (int i = from; i < toExclusive; i++) {
            if (bytes[i] != 0) {
                return false;
            }
        }
        return true;
    }

    /** Performs ASCII case-insensitive substring search without allocating lowercased copies. */
    private static int indexOfIgnoreCase(String source, String target) {
        int limit = source.length() - target.length();
        for (int index = 0; index <= limit; index++) {
            if (source.regionMatches(true, index, target, 0, target.length())) {
                return index;
            }
        }
        return -1;
    }
}
