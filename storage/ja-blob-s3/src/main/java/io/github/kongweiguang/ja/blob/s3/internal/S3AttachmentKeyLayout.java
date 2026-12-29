/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.blob.s3.internal;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Deterministic, tenant-isolated S3 object key layout for attachment blobs.
 *
 * <p>Keys follow {@code {prefix}/{sha256(tenantId)}/{sha256(userId)}/{sha256(sessionId)}/{attachmentId}}
 * (omitting the leading {@code {prefix}/} when the configured prefix is empty). Hashing the
 * partition identities keeps raw tenant, user, and session identifiers out of object keys and
 * prevents delimiter collisions across arbitrary Unicode identities.
 *
 * @author kongweiguang
 */
public final class S3AttachmentKeyLayout {
    private static final Pattern SAFE_ATTACHMENT_ID = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._-]{0,254}$");

    private final String prefix;

    /** Creates a key layout using a validated, slash-trimmed optional prefix. */
    public S3AttachmentKeyLayout(String prefix) {
        this.prefix = normalizePrefix(prefix);
    }

    /** Returns the normalized prefix without leading or trailing slashes (empty when unset). */
    public String prefix() {
        return prefix;
    }

    /**
     * Builds the full object key for one attachment within {@code sessionKey}.
     *
     * @param sessionKey owning session partition
     * @param attachmentId validated single-segment attachment identifier
     * @return deterministic isolated S3 object key
     */
    public String objectKey(SessionKey sessionKey, String attachmentId) {
        return sessionPrefix(sessionKey) + validateAttachmentId(attachmentId);
    }

    /**
     * Builds the trailing-slash listing prefix that matches exactly the objects of {@code sessionKey}.
     *
     * @param sessionKey owning session partition
     * @return prefix ending with {@code /}
     */
    public String sessionPrefix(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        StringBuilder builder = new StringBuilder(224);
        if (!prefix.isEmpty()) {
            builder.append(prefix).append('/');
        }
        builder.append(sha256Hex(sessionKey.tenantId()))
                .append('/')
                .append(sha256Hex(sessionKey.userId()))
                .append('/')
                .append(sha256Hex(sessionKey.sessionId()))
                .append('/');
        return builder.toString();
    }

    /**
     * Verifies that {@code storageKey} belongs strictly to {@code sessionKey} and addresses a valid
     * single attachment segment without traversal or nested separators.
     *
     * @param sessionKey requesting session partition
     * @param storageKey opaque object key to verify
     * @throws SecurityException when the key belongs to another partition or violates segment safety
     */
    public void validateOwnership(SessionKey sessionKey, String storageKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(storageKey, "storageKey");
        if (storageKey.isBlank()) {
            throw new IllegalArgumentException("storageKey cannot be blank");
        }
        String expectedPrefix = sessionPrefix(sessionKey);
        if (!storageKey.startsWith(expectedPrefix)) {
            throw new SecurityException("Storage key does not belong to the requested session partition");
        }
        String attachmentSegment = storageKey.substring(expectedPrefix.length());
        try {
            validateAttachmentId(attachmentSegment);
        } catch (IllegalArgumentException invalid) {
            throw new SecurityException(
                    "Storage key contains an invalid attachment segment: " + invalid.getMessage(),
                    invalid);
        }
    }

    /**
     * Normalizes an optional object prefix by stripping outer slashes and rejecting traversal or
     * empty interior segments.
     */
    public static String normalizePrefix(String rawPrefix) {
        if (rawPrefix == null || rawPrefix.isBlank()) {
            return "";
        }
        if (!rawPrefix.equals(rawPrefix.trim())) {
            throw new IllegalArgumentException("prefix cannot have leading or trailing whitespace");
        }
        if (rawPrefix.indexOf('\\') >= 0 || rawPrefix.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("prefix cannot contain backslashes or NUL bytes");
        }
        int start = 0;
        int end = rawPrefix.length();
        while (start < end && rawPrefix.charAt(start) == '/') {
            start++;
        }
        while (end > start && rawPrefix.charAt(end - 1) == '/') {
            end--;
        }
        if (start == end) {
            return "";
        }
        String trimmed = rawPrefix.substring(start, end);
        String[] segments = trimmed.split("/", -1);
        for (String segment : segments) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new IllegalArgumentException(
                        "prefix cannot contain empty, '.', or '..' path segments");
            }
            for (int index = 0; index < segment.length(); index++) {
                char character = segment.charAt(index);
                if (character < 0x20 || character == 0x7F) {
                    throw new IllegalArgumentException("prefix cannot contain control characters");
                }
            }
        }
        return trimmed;
    }

    /**
     * Rejects blank, slash-bearing, control-character, or traversal-capable attachment identifiers
     * so an attachment ID can never escape its owning session prefix.
     */
    public static String validateAttachmentId(String attachmentId) {
        Objects.requireNonNull(attachmentId, "attachmentId");
        if (attachmentId.isBlank()) {
            throw new IllegalArgumentException("attachmentId cannot be blank");
        }
        if (attachmentId.contains("..") || !SAFE_ATTACHMENT_ID.matcher(attachmentId).matches()) {
            throw new IllegalArgumentException(
                    "attachmentId contains disallowed characters or path traversal sequence");
        }
        return attachmentId;
    }

    /** Computes the lowercase hexadecimal SHA-256 digest of a UTF-8 partition identifier. */
    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", error);
        }
    }
}
