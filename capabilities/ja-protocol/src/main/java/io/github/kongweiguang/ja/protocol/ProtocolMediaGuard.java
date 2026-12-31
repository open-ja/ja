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
 * Minimal fail-closed media validation guard enforcing inline Base64 OOM ceilings and baseline
 * remote URL checks across {@code ja-protocol} request converters.
 *
 * <p>Custom SSRF firewalls, domain allowlists, CIDR rules, and DNS pinning should be plugged in
 * through {@link MediaUrlPolicy}.
 *
 * @author kongweiguang
 */
public final class ProtocolMediaGuard {
    private static final String DATA_URL_PREFIX = "data:";
    private static final String BASE64_MARKER = ";base64,";
    private static final long MAX_SAFE_INLINE_BYTES = (Long.MAX_VALUE / 4L) * 3L - 2L;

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

    /** Validates and strips whitespace from an inline Base64 payload before decoding. */
    public static String validateInlineBase64(String rawBase64, long maxInlineBytes, String mediaLabel) {
        if (maxInlineBytes <= 0L) {
            throw JaException.invalidArgument("maxInlineBytes must be positive");
        }
        String label = mediaLabel == null || mediaLabel.isBlank() ? "Inline media" : mediaLabel;
        if (rawBase64 == null) {
            throw JaException.invalidAttachment(label + " base64 payload cannot be null");
        }
        long maxChars = maxInlineBytes > MAX_SAFE_INLINE_BYTES ? Long.MAX_VALUE : ((maxInlineBytes + 2L) / 3L) * 4L;
        long nonWs = 0L;
        boolean hasWs = false;
        for (int i = 0; i < rawBase64.length(); i++) {
            if (Character.isWhitespace(rawBase64.charAt(i))) {
                hasWs = true;
            } else if (++nonWs > maxChars) {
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
        int comma = trimmed.indexOf(',');
        int markerStart = comma - (BASE64_MARKER.length() - 1);
        if (!trimmed.regionMatches(true, 0, DATA_URL_PREFIX, 0, DATA_URL_PREFIX.length())
                || markerStart < DATA_URL_PREFIX.length()
                || !trimmed.regionMatches(true, markerStart, BASE64_MARKER, 0, BASE64_MARKER.length())) {
            throw JaException.invalidAttachment(
                    "Inline media data URI must use 'data:<mime>;base64,<payload>' format");
        }
        String header = trimmed.substring(DATA_URL_PREFIX.length(), markerStart);
        int paramIndex = header.indexOf(';');
        String parsedMime = paramIndex >= 0 ? header.substring(0, paramIndex) : header;
        String effectiveMime = parsedMime.isBlank() ? fallbackMimeType : parsedMime;
        if (effectiveMime == null || effectiveMime.isBlank()) {
            throw JaException.invalidAttachment("Inline media data URI requires a MIME type");
        }
        String compact = validateInlineBase64(trimmed.substring(comma + 1), policy.maxInlineBytes(), mediaLabel);
        return new ParsedDataUri(effectiveMime.strip().toLowerCase(Locale.ROOT), compact);
    }

    /** Returns whether {@code value} begins with the {@code data:} URI scheme (case-insensitive). */
    public static boolean isDataUri(String value) {
        return value != null
                && value.stripLeading().regionMatches(true, 0, DATA_URL_PREFIX, 0, DATA_URL_PREFIX.length());
    }

    /** Validates a remote media URL against {@link ProtocolMediaPolicy} and baseline host checks. */
    public static URI validateRemoteMediaUrl(String rawUrl, ProtocolMediaPolicy policy) {
        return validateRemoteMediaUrl(rawUrl, policy, null);
    }

    /** Validates a remote media URL using baseline checks followed by an optional {@link MediaUrlPolicy}. */
    public static URI validateRemoteMediaUrl(
            String rawUrl, ProtocolMediaPolicy policy, MediaUrlPolicy customPolicy) {
        Objects.requireNonNull(policy, "policy");
        if (rawUrl == null || rawUrl.isBlank()) {
            throw JaException.invalidArgument("Remote media URL cannot be blank");
        }
        if (!policy.allowRemoteMediaUrls()) {
            throw JaException.invalidArgument("Remote media URLs are disabled by ProtocolMediaPolicy");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.strip());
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
        if (rawHost == null || rawHost.isBlank() || isBlockedHost(rawHost)) {
            throw JaException.invalidArgument("Blocked remote media URL host");
        }
        if (customPolicy != null) {
            customPolicy.validate(uri);
        }
        return uri;
    }

    /** Rejects empty DNS labels, IPv6 zone IDs, localhost, and JDK local/private addresses. */
    static boolean isBlockedHost(String rawHost) {
        String host = rawHost.strip().toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]") && host.length() >= 2) {
            host = host.substring(1, host.length() - 1);
        }
        if (host.startsWith(".") || host.contains("..") || host.indexOf('%') >= 0) {
            return true;
        }
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (host.isEmpty() || "localhost".equals(host) || host.endsWith(".localhost")) {
            return true;
        }
        try {
            // Bracket IPv6 literals so InetAddress parses them strictly without DNS lookups.
            for (InetAddress address : InetAddress.getAllByName(host.indexOf(':') >= 0 ? "[" + host + "]" : host)) {
                if (address.isAnyLocalAddress() || address.isLoopbackAddress()
                        || address.isLinkLocalAddress() || address.isSiteLocalAddress()
                        || address.isMulticastAddress()) {
                    return true;
                }
            }
            return false;
        } catch (UnknownHostException error) {
            return false;
        }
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
}
