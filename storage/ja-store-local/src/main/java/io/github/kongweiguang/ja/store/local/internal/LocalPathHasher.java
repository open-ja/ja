/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local.internal;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Deterministic tenant/user/session SHA-256 partitioning and strict path-segment safety helpers
 * shared across local file stores.
 *
 * <p>Hashing partition identities keeps raw tenant, user, and session names out of filesystem paths
 * while preventing delimiter collisions across arbitrary Unicode identifiers.
 *
 * @author kongweiguang
 */
public final class LocalPathHasher {
    private static final int MAX_SEGMENT_LENGTH = 256;

    private LocalPathHasher() {
    }

    /** Computes the lowercase hexadecimal SHA-256 digest of a UTF-8 string. */
    public static String sha256Hex(String value) {
        Objects.requireNonNull(value, "value");
        return sha256Hex(value.getBytes(StandardCharsets.UTF_8));
    }

    /** Computes the lowercase hexadecimal SHA-256 digest of raw bytes. */
    public static String sha256Hex(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", error);
        }
    }

    /**
     * Validates that a single filename segment cannot escape its owning directory on POSIX or
     * Windows filesystems.
     *
     * <p>Rejects blank values, path separators, parent/self traversal tokens, drive letters, NUL
     * bytes, and ISO control characters.
     */
    public static String validateSafeSegment(String segment, String fieldName) {
        Objects.requireNonNull(segment, fieldName);
        if (segment.isBlank()) {
            throw new IllegalArgumentException(fieldName + " cannot be blank");
        }
        if (segment.length() > MAX_SEGMENT_LENGTH) {
            throw new IllegalArgumentException(
                    fieldName + " exceeds maximum length of " + MAX_SEGMENT_LENGTH);
        }
        if (!segment.equals(segment.trim())) {
            throw new IllegalArgumentException(
                    fieldName + " cannot have leading or trailing whitespace");
        }
        if (".".equals(segment) || "..".equals(segment) || segment.contains("..")) {
            throw new IllegalArgumentException(
                    fieldName + " contains an unsafe path traversal segment");
        }
        for (int index = 0; index < segment.length(); index++) {
            char character = segment.charAt(index);
            if (character == '/' || character == '\\' || character == ':'
                    || character == '\u0000' || Character.isISOControl(character)) {
                throw new IllegalArgumentException(
                        fieldName + " contains an unsafe path character");
            }
        }
        return segment;
    }

    /**
     * Computes the single length-prefixed SHA-256 digest identifying a session partition without
     * nesting three 64-character hash directories (which risks Windows {@code MAX_PATH} exhaustion).
     */
    private static String sessionHash(SessionKey sessionKey) {
        String tenantId = sessionKey.tenantId();
        String userId = sessionKey.userId();
        String sessionId = sessionKey.sessionId();
        return sha256Hex(
                tenantId.length()
                        + ":"
                        + tenantId
                        + "|"
                        + userId.length()
                        + ":"
                        + userId
                        + "|"
                        + sessionId.length()
                        + ":"
                        + sessionId);
    }

    /**
     * Builds the relative slash-separated single-hash session partition prefix
     * {@code {sha256(len:tenant|len:user|len:session)}/}.
     */
    public static String sessionRelativePrefix(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        return sessionHash(sessionKey) + '/';
    }

    /** Resolves the single-hash session directory strictly inside {@code root}. */
    public static Path sessionDirectory(Path root, SessionKey sessionKey) {
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(sessionKey, "sessionKey");
        return resolveInside(root, sessionHash(sessionKey));
    }

    /**
     * Verifies that {@code storageKey} belongs strictly to {@code sessionKey} and addresses a
     * valid single segment beneath that session partition.
     *
     * @return the validated trailing segment name
     * @throws SecurityException when the key belongs to another partition or violates segment safety
     */
    public static String validateOwnershipAndExtractSegment(
            SessionKey sessionKey, String storageKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(storageKey, "storageKey");
        if (storageKey.isBlank()) {
            throw new IllegalArgumentException("storageKey cannot be blank");
        }
        String expectedPrefix = sessionRelativePrefix(sessionKey);
        if (!storageKey.startsWith(expectedPrefix)) {
            throw new SecurityException(
                    "Storage key does not belong to the requested session partition");
        }
        String segment = storageKey.substring(expectedPrefix.length());
        try {
            return validateSafeSegment(segment, "storageKey segment");
        } catch (IllegalArgumentException invalid) {
            throw new SecurityException(
                    "Storage key contains an invalid path segment: " + invalid.getMessage(),
                    invalid);
        }
    }

    /** Resolves a normalized relative path and guarantees containment strictly inside {@code root}. */
    public static Path resolveInside(Path root, String relativePath) {
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(relativePath, "relativePath");
        if (relativePath.isBlank()) {
            throw new IllegalArgumentException("relativePath cannot be blank");
        }
        if (relativePath.startsWith("/") || relativePath.indexOf('\\') >= 0
                || relativePath.indexOf('\0') >= 0 || relativePath.indexOf(':') >= 0) {
            throw new SecurityException("Unsafe relative path rejected: " + relativePath);
        }
        Path normalizedRoot = root.toAbsolutePath().normalize();
        Path resolved = normalizedRoot.resolve(relativePath).normalize();
        if (!resolved.startsWith(normalizedRoot) || resolved.equals(normalizedRoot)) {
            throw new SecurityException("Resolved path escapes storage root: " + relativePath);
        }
        return resolved;
    }
}
