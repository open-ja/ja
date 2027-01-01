/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.URI;
import java.util.Locale;

/**
 * Syntactic SSRF-hardened validator and log redactor for remote HTTP/HTTPS image URLs.
 *
 * <p>Validation intentionally avoids DNS resolution so untrusted URLs can never block request
 * threads or probe internal name servers; literal IPv4, non-canonical numeric shorthand IPv4, and
 * bracketed IPv6 addresses are parsed directly into bytes and checked against private, loopback,
 * link-local, metadata, CGNAT, multicast, and reserved ranges.
 *
 * @author kongweiguang
 */
public final class ImageUrlValidator {
    /** Maximum permitted trimmed length for an external image URL. */
    public static final int MAX_URL_LENGTH = 8192;

    /** Prevents instantiation of this static utility class. */
    private ImageUrlValidator() {
    }

    /**
     * Validates and returns the trimmed remote image URL, rejecting unsafe schemes, credentials,
     * local hostnames, non-canonical numeric hosts, and private/special-use IP literals.
     *
     * @param rawUrl caller-supplied image URL
     * @return trimmed validated HTTP/HTTPS URL
     */
    public static String validate(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw JaException.invalidAttachment("Image URL must not be blank");
        }
        // Reject ISO control characters across the full input before trimming so trailing CR/LF/NUL
        // cannot be stripped away silently.
        for (int index = 0; index < rawUrl.length(); index++) {
            if (Character.isISOControl(rawUrl.charAt(index))) {
                throw JaException.invalidAttachment(
                        "Image URL must not contain control characters");
            }
        }
        String trimmed = rawUrl.trim();
        if (trimmed.isEmpty()) {
            throw JaException.invalidAttachment("Image URL must not be blank");
        }
        if (trimmed.length() > MAX_URL_LENGTH) {
            throw JaException.invalidAttachment(
                    "Image URL exceeds maximum length of " + MAX_URL_LENGTH + " characters");
        }
        for (int index = 0; index < trimmed.length(); index++) {
            char ch = trimmed.charAt(index);
            if (Character.isWhitespace(ch) || Character.isISOControl(ch)) {
                throw JaException.invalidAttachment(
                        "Image URL must not contain whitespace or control characters");
            }
        }
        URI uri;
        try {
            uri = URI.create(trimmed);
        } catch (IllegalArgumentException error) {
            throw JaException.invalidAttachment(
                    "Image URL is malformed: " + redactForLog(trimmed));
        }
        String scheme = uri.getScheme();
        if (scheme == null
                || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
            throw JaException.invalidAttachment(
                    "Image URL scheme must be http or https");
        }
        if (uri.getRawUserInfo() != null || uri.getUserInfo() != null) {
            throw JaException.invalidAttachment("Image URL must not contain userinfo");
        }
        String rawAuthority = uri.getRawAuthority();
        if (rawAuthority != null && rawAuthority.indexOf('%') >= 0) {
            throw JaException.invalidAttachment(
                    "Image URL host must not contain percent-encoded sequences or zone IDs");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw JaException.invalidAttachment("Image URL must specify a valid host");
        }
        int port = uri.getPort();
        if (port != -1 && (port < 1 || port > 65535)) {
            throw JaException.invalidAttachment("Image URL port must be between 1 and 65535");
        }
        validateHost(host);
        // Normalize only the scheme prefix so case-sensitive presigned paths and queries stay intact.
        String normalizedScheme = scheme.toLowerCase(Locale.ROOT);
        if (trimmed.startsWith(normalizedScheme + "://")) {
            return trimmed;
        }
        return normalizedScheme + trimmed.substring(scheme.length());
    }

    /**
     * Redacts query parameters, fragments, and any userinfo so presigned URL tokens never leak into
     * logs, {@code toString()} output, or exception messages.
     *
     * @param url candidate URL string, possibly null or malformed
     * @return safe redacted representation without throwing
     */
    public static String redactForLog(String url) {
        if (url == null) {
            return "null";
        }
        String trimmed = url.trim();
        if (trimmed.isEmpty()) {
            return "";
        }
        try {
            URI uri = URI.create(trimmed);
            String scheme = uri.getScheme();
            String host = uri.getHost();
            if (scheme == null || host == null) {
                return "<invalid-url>";
            }
            StringBuilder out = new StringBuilder();
            out.append(scheme).append("://").append(host);
            if (uri.getPort() != -1) {
                out.append(':').append(uri.getPort());
            }
            String path = uri.getRawPath();
            if (path != null) {
                out.append(path);
            }
            if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
                out.append("?<redacted>");
            }
            return out.toString();
        } catch (IllegalArgumentException error) {
            return "<invalid-url>";
        }
    }

    /** Validates host syntax, localhost aliases, and literal IPv4/IPv6 ranges without DNS. */
    private static void validateHost(String host) {
        if (host.startsWith(".") || host.contains("..") || host.indexOf('%') >= 0) {
            throw JaException.invalidAttachment("Image URL host is invalid");
        }
        String lower = host.toLowerCase(Locale.ROOT);
        String withoutTrailingDot = lower.endsWith(".")
                ? lower.substring(0, lower.length() - 1)
                : lower;
        if ("localhost".equals(withoutTrailingDot)
                || withoutTrailingDot.endsWith(".localhost")
                || withoutTrailingDot.endsWith(".local")
                || withoutTrailingDot.endsWith(".internal")) {
            throw JaException.invalidAttachment("Image URL must not target a local or internal host");
        }
        if (host.startsWith("[") && host.endsWith("]")) {
            String literal = host.substring(1, host.length() - 1);
            byte[] ipv6 = parseIpv6Bytes(literal);
            if (ipv6 == null) {
                throw JaException.invalidAttachment("Image URL contains an invalid IPv6 literal");
            }
            if (isBlockedIpv6(ipv6)) {
                throw JaException.invalidAttachment(
                        "Image URL must not target a private or reserved IPv6 address");
            }
            return;
        }
        if (host.indexOf('[') >= 0 || host.indexOf(']') >= 0) {
            throw JaException.invalidAttachment("Image URL host contains invalid brackets");
        }
        if (withoutTrailingDot.indexOf('.') < 0) {
            throw JaException.invalidAttachment(
                    "Image URL must not target a single-label internal hostname");
        }
        checkIpv4OrShorthand(withoutTrailingDot);
    }

    /**
     * Rejects non-canonical numeric/shorthand IPv4 forms (decimal, hex, octal, or fewer than four
     * octets) and blocks private, loopback, link-local, CGNAT, multicast, and reserved IPv4 ranges.
     */
    private static void checkIpv4OrShorthand(String host) {
        if (host.isEmpty()) {
            throw JaException.invalidAttachment("Image URL host must not be empty");
        }
        String[] labels = host.split("\\.", -1);
        boolean allNumeric = true;
        for (String label : labels) {
            if (!isNumericIpv4Label(label)) {
                allNumeric = false;
                break;
            }
        }
        if (!allNumeric) {
            // Also block hosts whose final label is purely numeric or hex (e.g., 127.0x1 or
            // ambiguous non-standard forms rejected by RFC 1123 public DNS).
            String last = labels[labels.length - 1];
            if (isNumericIpv4Label(last)) {
                throw JaException.invalidAttachment(
                        "Image URL must not use a non-canonical numeric IPv4 host");
            }
            return;
        }
        if (labels.length != 4) {
            throw JaException.invalidAttachment(
                    "Image URL must not use a shorthand numeric IPv4 host");
        }
        int[] octets = new int[4];
        for (int index = 0; index < 4; index++) {
            String label = labels[index];
            if (!isCanonicalDecimalOctet(label)) {
                throw JaException.invalidAttachment(
                        "Image URL must not use a non-canonical IPv4 host");
            }
            int value = Integer.parseInt(label);
            if (value < 0 || value > 255) {
                throw JaException.invalidAttachment("Image URL contains an invalid IPv4 address");
            }
            octets[index] = value;
        }
        if (isBlockedIpv4(octets[0], octets[1], octets[2], octets[3])) {
            throw JaException.invalidAttachment(
                    "Image URL must not target a private or reserved IPv4 address");
        }
    }

    /** Returns true for decimal digits or 0x-prefixed hexadecimal labels. */
    private static boolean isNumericIpv4Label(String label) {
        if (label.isEmpty()) {
            return false;
        }
        if (label.startsWith("0x")) {
            if (label.length() == 2) {
                return false;
            }
            for (int index = 2; index < label.length(); index++) {
                if (Character.digit(label.charAt(index), 16) < 0) {
                    return false;
                }
            }
            return true;
        }
        for (int index = 0; index < label.length(); index++) {
            char ch = label.charAt(index);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    /** Returns true for pure base-10 octets without redundant leading zeros. */
    private static boolean isCanonicalDecimalOctet(String label) {
        if (label.isEmpty() || label.length() > 3) {
            return false;
        }
        if (label.length() > 1 && label.charAt(0) == '0') {
            return false;
        }
        for (int index = 0; index < label.length(); index++) {
            char ch = label.charAt(index);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    /** Returns whether an IPv4 address falls inside any SSRF-blocked range. */
    private static boolean isBlockedIpv4(int b0, int b1, int b2, int b3) {
        if (b0 == 0) {
            return true; // 0.0.0.0/8 (this network / unspecified)
        }
        if (b0 == 10) {
            return true; // 10.0.0.0/8 (RFC 1918)
        }
        if (b0 == 100 && b1 >= 64 && b1 <= 127) {
            return true; // 100.64.0.0/10 (CGNAT)
        }
        if (b0 == 127) {
            return true; // 127.0.0.0/8 (loopback)
        }
        if (b0 == 169 && b1 == 254) {
            return true; // 169.254.0.0/16 (link-local / cloud metadata)
        }
        if (b0 == 172 && b1 >= 16 && b1 <= 31) {
            return true; // 172.16.0.0/12 (RFC 1918)
        }
        if (b0 == 192 && b1 == 0 && b2 == 0) {
            return true; // 192.0.0.0/24 (IETF protocol assignments)
        }
        if (b0 == 192 && b1 == 0 && b2 == 2) {
            return true; // 192.0.2.0/24 (TEST-NET-1)
        }
        if (b0 == 192 && b1 == 168) {
            return true; // 192.168.0.0/16 (RFC 1918)
        }
        if (b0 == 198 && (b1 == 18 || b1 == 19)) {
            return true; // 198.18.0.0/15 (benchmarking)
        }
        if (b0 == 198 && b1 == 51 && b2 == 100) {
            return true; // 198.51.100.0/24 (TEST-NET-2)
        }
        if (b0 == 203 && b1 == 0 && b2 == 113) {
            return true; // 203.0.113.0/24 (TEST-NET-3)
        }
        if (b0 >= 224 && b0 <= 239) {
            return true; // 224.0.0.0/4 (multicast)
        }
        return b0 >= 240; // 240.0.0.0/4 (reserved / broadcast)
    }

    /** Returns whether a 16-byte IPv6 address falls inside any SSRF-blocked range. */
    private static boolean isBlockedIpv6(byte[] bytes) {
        // ::/96 covers ::, ::1, and all deprecated RFC 4291 IPv4-compatible addresses.
        if (isZeroRange(bytes, 0, 12)) {
            return true;
        }
        // ::ffff:0:0/96 (IPv4-mapped IPv6)
        if (isZeroRange(bytes, 0, 10)
                && (bytes[10] & 0xFF) == 0xFF
                && (bytes[11] & 0xFF) == 0xFF) {
            return isBlockedIpv4(
                    bytes[12] & 0xFF, bytes[13] & 0xFF, bytes[14] & 0xFF, bytes[15] & 0xFF);
        }
        // ::ffff:0:0:0/96 (IPv4-translated RFC 2765)
        if (isZeroRange(bytes, 0, 8)
                && (bytes[8] & 0xFF) == 0xFF
                && (bytes[9] & 0xFF) == 0xFF
                && bytes[10] == 0
                && bytes[11] == 0) {
            return true;
        }
        int b0 = bytes[0] & 0xFF;
        int b1 = bytes[1] & 0xFF;
        int b2 = bytes[2] & 0xFF;
        int b3 = bytes[3] & 0xFF;
        int b4 = bytes[4] & 0xFF;
        int b5 = bytes[5] & 0xFF;
        // 64:ff9b::/96 (NAT64 well-known RFC 6052)
        if (b0 == 0x00 && b1 == 0x64 && b2 == 0xFF && b3 == 0x9B && isZeroRange(bytes, 4, 12)) {
            return true;
        }
        // 64:ff9b:1::/48 (NAT64 local-use RFC 8215)
        if (b0 == 0x00 && b1 == 0x64 && b2 == 0xFF && b3 == 0x9B && b4 == 0x00 && b5 == 0x01) {
            return true;
        }
        // 100::/64 (discard RFC 6666)
        if (b0 == 0x01 && b1 == 0x00 && isZeroRange(bytes, 2, 8)) {
            return true;
        }
        // 2001:0000::/32 (Teredo RFC 4380)
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x00 && b3 == 0x00) {
            return true;
        }
        // 2001:2::/48 (benchmarking RFC 5180)
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x00 && b3 == 0x02 && b4 == 0x00 && b5 == 0x00) {
            return true;
        }
        // 2001:db8::/32 (documentation RFC 3849)
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x0D && b3 == 0xB8) {
            return true;
        }
        // 2002::/16 (6to4 RFC 3056)
        if (b0 == 0x20 && b1 == 0x02) {
            return true;
        }
        // fe80::/10 (link-local)
        if (b0 == 0xFE && (b1 & 0xC0) == 0x80) {
            return true;
        }
        // fec0::/10 (deprecated site-local RFC 3879)
        if (b0 == 0xFE && (b1 & 0xC0) == 0xC0) {
            return true;
        }
        // fc00::/7 (unique local)
        if ((b0 & 0xFE) == 0xFC) {
            return true;
        }
        // ff00::/8 (multicast)
        return b0 == 0xFF;
    }

    /** Returns true when every byte in {@code [from, toExclusive)} is zero. */
    private static boolean isZeroRange(byte[] bytes, int from, int toExclusive) {
        for (int index = from; index < toExclusive; index++) {
            if (bytes[index] != 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Syntactically parses an unbracketed IPv6 literal (including {@code ::} compression and an
     * optional trailing dotted-quad IPv4 suffix) into 16 bytes without performing DNS lookups.
     */
    private static byte[] parseIpv6Bytes(String literal) {
        if (literal.isEmpty() || literal.indexOf('%') >= 0) {
            return null;
        }
        int doubleColon = literal.indexOf("::");
        if (doubleColon >= 0 && literal.indexOf("::", doubleColon + 2) >= 0) {
            return null;
        }
        String leftPart;
        String rightPart;
        if (doubleColon >= 0) {
            leftPart = literal.substring(0, doubleColon);
            rightPart = literal.substring(doubleColon + 2);
        } else {
            leftPart = literal;
            rightPart = null;
        }
        int[] leftGroups = parseIpv6Segment(leftPart, false);
        if (leftGroups == null) {
            return null;
        }
        int[] rightGroups;
        if (rightPart == null) {
            rightGroups = new int[0];
            if (leftGroups.length != 8) {
                return null;
            }
        } else {
            rightGroups = parseIpv6Segment(rightPart, true);
            if (rightGroups == null || leftGroups.length + rightGroups.length >= 8) {
                return null;
            }
        }
        byte[] result = new byte[16];
        int writeIndex = 0;
        for (int group : leftGroups) {
            result[writeIndex++] = (byte) ((group >>> 8) & 0xFF);
            result[writeIndex++] = (byte) (group & 0xFF);
        }
        int zeroGroups = 8 - leftGroups.length - rightGroups.length;
        writeIndex += zeroGroups * 2;
        for (int group : rightGroups) {
            result[writeIndex++] = (byte) ((group >>> 8) & 0xFF);
            result[writeIndex++] = (byte) (group & 0xFF);
        }
        return result;
    }

    /** Parses one side of an IPv6 literal into 16-bit integer groups. */
    private static int[] parseIpv6Segment(String segment, boolean allowTrailingIpv4) {
        if (segment.isEmpty()) {
            return new int[0];
        }
        String[] parts = segment.split(":", -1);
        int extraIpv4Group = 0;
        int groupCount = parts.length;
        int[] ipv4Groups = null;
        String last = parts[parts.length - 1];
        if (last.indexOf('.') >= 0) {
            if (!allowTrailingIpv4 && parts.length != 7) {
                return null;
            }
            ipv4Groups = parseEmbeddedIpv4Groups(last);
            if (ipv4Groups == null) {
                return null;
            }
            groupCount = parts.length - 1;
            extraIpv4Group = 2;
        }
        int[] groups = new int[groupCount + extraIpv4Group];
        for (int index = 0; index < groupCount; index++) {
            String part = parts[index];
            if (part.isEmpty() || part.length() > 4) {
                return null;
            }
            int value = 0;
            for (int charIndex = 0; charIndex < part.length(); charIndex++) {
                int digit = Character.digit(part.charAt(charIndex), 16);
                if (digit < 0) {
                    return null;
                }
                value = (value << 4) | digit;
            }
            groups[index] = value;
        }
        if (ipv4Groups != null) {
            groups[groupCount] = ipv4Groups[0];
            groups[groupCount + 1] = ipv4Groups[1];
        }
        return groups;
    }

    /** Parses a trailing canonical dotted-quad IPv4 suffix into two 16-bit IPv6 groups. */
    private static int[] parseEmbeddedIpv4Groups(String ipv4) {
        String[] octets = ipv4.split("\\.", -1);
        if (octets.length != 4) {
            return null;
        }
        int[] values = new int[4];
        for (int index = 0; index < 4; index++) {
            if (!isCanonicalDecimalOctet(octets[index])) {
                return null;
            }
            int value = Integer.parseInt(octets[index]);
            if (value < 0 || value > 255) {
                return null;
            }
            values[index] = value;
        }
        return new int[] {(values[0] << 8) | values[1], (values[2] << 8) | values[3]};
    }
}
