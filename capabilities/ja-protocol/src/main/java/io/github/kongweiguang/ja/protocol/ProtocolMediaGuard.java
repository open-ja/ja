/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Shared fail-closed media validation guard enforcing inline Base64 OOM ceilings and SSRF remote
 * URL restrictions uniformly across every {@code ja-protocol} request converter.
 *
 * <p>Validates literal IPv4/IPv6 syntax before delegating to {@link InetAddress} so loopback,
 * link-local, RFC1918 private, unspecified, multicast, CGNAT, IPv6 ULA, IPv4-mapped/translated,
 * NAT64, 6to4, and Teredo targets are blocked without accidental DNS lookups.
 *
 * @author kongweiguang
 */
public final class ProtocolMediaGuard {
    private static final String DATA_URL_PREFIX = "data:";
    private static final String BASE64_MARKER = ";base64,";
    private static final long MAX_SAFE_INLINE_BYTES = (Long.MAX_VALUE / 4L) * 3L - 2L;
    private static final Set<String> BLOCKED_EXACT_HOSTS = Set.of(
            "localhost", "localtest.me", "lvh.me", "metadata", "metadata.goog", "instance-data");
    private static final List<String> BLOCKED_SUFFIXES = List.of(
            ".localhost", ".local", ".internal", ".nip.io", ".sslip.io", ".xip.io",
            ".localtest.me", ".lvh.me");

    private static final String IPV4_OCTET = "(?:25[0-5]|2[0-4]\\d|1\\d\\d|[1-9]?\\d)";
    private static final String IPV4_PART = IPV4_OCTET + "(?:\\." + IPV4_OCTET + "){3}";
    private static final String H16 = "[0-9a-f]{1,4}";
    private static final String LS32 = "(?:" + H16 + ":" + H16 + "|" + IPV4_PART + ")";
    private static final Pattern CANONICAL_IPV4 = Pattern.compile("^" + IPV4_PART + "$");
    private static final Pattern NUMERIC_LABEL = Pattern.compile("^(?:0x[0-9a-f]+|\\d*)$");
    // Strict RFC 3986 IPv6 grammar ensures InetAddress.getByName("[...]") never triggers DNS.
    private static final Pattern CANONICAL_IPV6 = Pattern.compile("^(?:"
            + "(?:" + H16 + ":){6}" + LS32
            + "|::(?:" + H16 + ":){5}" + LS32
            + "|(?:" + H16 + ")?::(?:" + H16 + ":){4}" + LS32
            + "|(?:(?:" + H16 + ":){0,1}" + H16 + ")?::(?:" + H16 + ":){3}" + LS32
            + "|(?:(?:" + H16 + ":){0,2}" + H16 + ")?::(?:" + H16 + ":){2}" + LS32
            + "|(?:(?:" + H16 + ":){0,3}" + H16 + ")?::" + H16 + ":" + LS32
            + "|(?:(?:" + H16 + ":){0,4}" + H16 + ")?::" + LS32
            + "|(?:(?:" + H16 + ":){0,5}" + H16 + ")?::" + H16
            + "|(?:(?:" + H16 + ":){0,6}" + H16 + ")?::)$");

    private ProtocolMediaGuard() {
    }

    /** Parsed components of a validated {@code data:<mime>;base64,<payload>} URI. */
    public record ParsedDataUri(String mimeType, String compactBase64) {
        public ParsedDataUri {
            if (mimeType == null || mimeType.isBlank()) {
                throw JaException.invalidAttachment("Data URI MIME type cannot be blank");
            }
            if (compactBase64 == null || compactBase64.isBlank()) {
                throw JaException.invalidAttachment("Data URI Base64 payload cannot be blank");
            }
        }
    }

    /** Injectable DNS resolver enabling deterministic SSRF tests without live network lookups. */
    @FunctionalInterface
    interface HostAddressResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    /** Validates and strips whitespace from an inline Base64 payload before allocating decode buffers. */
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
        long nonWs = 0L;
        boolean hasWs = false;
        for (int i = 0; i < rawBase64.length(); i++) {
            if (Character.isWhitespace(rawBase64.charAt(i))) {
                hasWs = true;
            } else if (++nonWs > maxBase64Chars) {
                throw JaException.attachmentTooLarge(label + " exceeds maxInlineBytes (" + maxInlineBytes + ")");
            }
        }
        if (nonWs == 0L) {
            throw JaException.invalidAttachment(label + " base64 payload cannot be empty");
        }
        String compact = hasWs ? stripWhitespace(rawBase64, (int) nonWs) : rawBase64;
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
            throw JaException.attachmentTooLarge(label + " exceeds maxInlineBytes (" + maxInlineBytes + ")");
        }
        return compact;
    }

    /** Parses and validates a {@code data:<mime>;base64,<payload>} URI against {@code policy}. */
    public static ParsedDataUri parseBase64DataUri(
            String dataUri, String fallbackMimeType, ProtocolMediaPolicy policy, String mediaLabel) {
        Objects.requireNonNull(policy, "policy");
        String trimmed = dataUri == null ? "" : dataUri.stripLeading();
        if (!trimmed.regionMatches(true, 0, DATA_URL_PREFIX, 0, DATA_URL_PREFIX.length())) {
            throw invalidDataUri();
        }
        int markerIndex = indexOfIgnoreCase(trimmed, BASE64_MARKER);
        if (markerIndex < DATA_URL_PREFIX.length()
                || markerIndex + BASE64_MARKER.length() - 1 != trimmed.indexOf(',')) {
            throw invalidDataUri();
        }
        String header = trimmed.substring(DATA_URL_PREFIX.length(), markerIndex);
        int paramIndex = header.indexOf(';');
        String parsedMime = paramIndex >= 0 ? header.substring(0, paramIndex) : header;
        String effectiveMime = parsedMime.isBlank() ? fallbackMimeType : parsedMime;
        if (effectiveMime == null || effectiveMime.isBlank()) {
            throw JaException.invalidAttachment("Inline media data URI requires a MIME type");
        }
        String compact = validateInlineBase64(
                trimmed.substring(markerIndex + BASE64_MARKER.length()),
                policy.maxInlineBytes(),
                mediaLabel);
        return new ParsedDataUri(effectiveMime.strip().toLowerCase(Locale.ROOT), compact);
    }

    /** Returns whether {@code value} begins with the {@code data:} URI scheme (case-insensitive). */
    public static boolean isDataUri(String value) {
        if (value == null) {
            return false;
        }
        String trimmed = value.stripLeading();
        return trimmed.regionMatches(true, 0, DATA_URL_PREFIX, 0, DATA_URL_PREFIX.length());
    }

    /** Validates a remote media URL against {@link ProtocolMediaPolicy} and SSRF host/CIDR rules. */
    public static URI validateRemoteMediaUrl(String rawUrl, ProtocolMediaPolicy policy) {
        return validateRemoteMediaUrl(rawUrl, policy, InetAddress::getAllByName);
    }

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
            throw JaException.invalidArgument("Remote media URLs are disabled by ProtocolMediaPolicy");
        }
        URI uri;
        try {
            uri = URI.create(trimmed);
        } catch (IllegalArgumentException error) {
            throw JaException.invalidArgument("Malformed remote media URL");
        }
        String scheme = uri.getScheme();
        if (scheme == null || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
            throw JaException.invalidArgument(
                    "Unsupported remote media URL scheme: " + (scheme == null ? "<none>" : scheme));
        }
        if (uri.getRawUserInfo() != null || uri.getUserInfo() != null) {
            throw JaException.invalidArgument("Remote media URL must not contain embedded userinfo");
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

    static long computeMaxBase64Chars(long maxInlineBytes) {
        return maxInlineBytes > MAX_SAFE_INLINE_BYTES ? Long.MAX_VALUE : ((maxInlineBytes + 2L) / 3L) * 4L;
    }

    static boolean isBlockedHost(String rawHost) {
        return isBlockedHost(rawHost, InetAddress::getAllByName, false);
    }

    static boolean isBlockedHost(
            String rawHost, HostAddressResolver resolver, boolean failClosedOnDnsError) {
        String host = rawHost.strip().toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]") && host.length() >= 2) {
            host = host.substring(1, host.length() - 1);
        }
        if (host.startsWith(".") || host.contains("..")) {
            return true;
        }
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (host.isEmpty() || BLOCKED_EXACT_HOSTS.contains(host)
                || BLOCKED_SUFFIXES.stream().anyMatch(host::endsWith)) {
            return true;
        }
        if (host.indexOf(':') >= 0) {
            return isBlockedIpv6Literal(host);
        }
        if (looksLikeNumericHost(host)) {
            return !CANONICAL_IPV4.matcher(host).matches() || isBlockedIpBytes(parseCanonicalIpv4Bytes(host));
        }
        try {
            InetAddress[] resolved = resolver.resolve(host);
            if (resolved != null) {
                for (InetAddress address : resolved) {
                    if (address != null && isBlockedAddress(address)) {
                        return true;
                    }
                }
            }
            return false;
        } catch (UnknownHostException error) {
            return failClosedOnDnsError;
        }
    }

    private static boolean isBlockedIpv6Literal(String host) {
        if (host.indexOf('%') >= 0 || !CANONICAL_IPV6.matcher(host).matches()) {
            return true;
        }
        try {
            // Brackets force InetAddress to treat the input strictly as an IPv6 literal (zero DNS).
            return isBlockedAddress(InetAddress.getByName("[" + host + "]"));
        } catch (UnknownHostException error) {
            return true;
        }
    }

    private static boolean isBlockedIpBytes(byte[] rawBytes) {
        try {
            return isBlockedAddress(InetAddress.getByAddress(rawBytes));
        } catch (UnknownHostException error) {
            return true;
        }
    }

    private static boolean isBlockedAddress(InetAddress address) {
        if (address.isAnyLocalAddress() || address.isLoopbackAddress() || address.isLinkLocalAddress()
                || address.isSiteLocalAddress() || address.isMulticastAddress()) {
            return true;
        }
        byte[] bytes = address.getAddress();
        if (bytes.length == 4) {
            int b0 = bytes[0] & 0xFF;
            int b1 = bytes[1] & 0xFF;
            // 0.0.0.0/8, 100.64.0.0/10 (CGNAT), 198.18.0.0/15 (benchmarking), 240.0.0.0/4.
            return b0 == 0 || (b0 == 100 && (b1 & 0xC0) == 64)
                    || (b0 == 198 && (b1 == 18 || b1 == 19)) || b0 >= 240;
        }
        if (bytes.length == 16) {
            // fc00::/7 (ULA), ::ffff:0:0/96 (IPv4-translated), 64:ff9b:1::/48 (local NAT64),
            // 2002::/16 (6to4), 2001:0000::/32 (Teredo).
            if (((bytes[0] & 0xFF) & 0xFE) == 0xFC
                    || matchesPrefix(bytes, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF, 0, 0)
                    || matchesPrefix(bytes, 0, 0x64, 0xFF, 0x9B, 0, 1)
                    || matchesPrefix(bytes, 0x20, 0x02)
                    || matchesPrefix(bytes, 0x20, 0x01, 0, 0)) {
                return true;
            }
            // IPv4-compatible (::a.b.c.d) and well-known NAT64 (64:ff9b::/96).
            if (matchesPrefix(bytes, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
                    || matchesPrefix(bytes, 0, 0x64, 0xFF, 0x9B, 0, 0, 0, 0, 0, 0, 0, 0)) {
                return isBlockedIpBytes(new byte[] {bytes[12], bytes[13], bytes[14], bytes[15]});
            }
        }
        return false;
    }

    private static boolean looksLikeNumericHost(String host) {
        String[] labels = host.split("\\.", -1);
        if (labels.length == 0 || labels.length > 4) {
            return false;
        }
        for (String label : labels) {
            if (!NUMERIC_LABEL.matcher(label).matches()) {
                return false;
            }
        }
        return true;
    }

    private static byte[] parseCanonicalIpv4Bytes(String host) {
        String[] parts = host.split("\\.", -1);
        byte[] bytes = new byte[4];
        for (int i = 0; i < 4; i++) {
            bytes[i] = (byte) Integer.parseInt(parts[i]);
        }
        return bytes;
    }

    private static boolean matchesPrefix(byte[] bytes, int... prefix) {
        for (int i = 0; i < prefix.length; i++) {
            if ((bytes[i] & 0xFF) != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static String stripWhitespace(String source, int capacity) {
        StringBuilder builder = new StringBuilder(capacity);
        for (int i = 0; i < source.length(); i++) {
            if (!Character.isWhitespace(source.charAt(i))) {
                builder.append(source.charAt(i));
            }
        }
        return builder.toString();
    }

    private static JaException invalidDataUri() {
        return JaException.invalidAttachment(
                "Inline media data URI must use 'data:<mime>;base64,<payload>' format");
    }

    private static int indexOfIgnoreCase(String source, String target) {
        int limit = source.length() - target.length();
        for (int i = 0; i <= limit; i++) {
            if (source.regionMatches(true, i, target, 0, target.length())) {
                return i;
            }
        }
        return -1;
    }
}
