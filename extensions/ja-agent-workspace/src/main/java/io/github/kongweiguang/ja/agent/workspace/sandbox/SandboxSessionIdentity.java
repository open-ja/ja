/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.workspace.sandbox;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Shared tenant-safe hashing helpers used by {@link ManagedSandboxWorkspaceProvider} and sandbox
 * backends to derive collision-resistant identifiers without leaking raw tenant or session IDs.
 *
 * @author kongweiguang
 */
public final class SandboxSessionIdentity {
    private SandboxSessionIdentity() {
    }

    /**
     * Hashes {@code (tenantId, userId, sessionId)} with explicit length prefixes so delimiter or
     * traversal characters in hostile identities can never collide across tenants.
     */
    public static String sessionHash(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        String canonical = sessionKey.tenantId().length() + ":" + sessionKey.tenantId()
                + "|" + sessionKey.userId().length() + ":" + sessionKey.userId()
                + "|" + sessionKey.sessionId().length() + ":" + sessionKey.sessionId();
        return sha256Hex(canonical);
    }

    /**
     * Computes a lowercase SHA-256 hex digest using strict UTF-8 encoding so invalid UTF-16
     * surrogate sequences cannot silently collapse into identical replacement characters.
     */
    public static String sha256Hex(String value) {
        Objects.requireNonNull(value, "value");
        try {
            ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(value));
            byte[] bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(bytes));
        } catch (CharacterCodingException error) {
            throw new IllegalArgumentException("Identifier contains invalid UTF-16 sequence", error);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable", error);
        }
    }
}
