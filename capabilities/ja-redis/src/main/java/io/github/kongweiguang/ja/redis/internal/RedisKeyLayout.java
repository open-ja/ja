/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis.internal;

import io.github.kongweiguang.ja.agent.run.RunKey;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Deterministic Redis key and Pub/Sub channel naming helper.
 *
 * <p>Run identifiers are hashed as a single length-prefixed tuple using SHA-256 so arbitrary
 * Unicode characters, whitespace, or delimiters cannot collide or leak raw tenant, user, session,
 * or run identifiers in broker key scans.
 *
 * @author kongweiguang
 */
public final class RedisKeyLayout {
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private RedisKeyLayout() {
    }

    /** Returns the Pub/Sub channel for live streaming events of one run. */
    public static String liveChannel(String keyPrefix, RunKey runKey) {
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        Objects.requireNonNull(runKey, "runKey");
        return keyPrefix + ":live:" + hashRunKey(runKey);
    }

    /** Returns the ZSET key tracking global active run admission permits. */
    public static String globalRunsKey(String keyPrefix) {
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        return keyPrefix + ":admission:runs:global";
    }

    /** Returns the ZSET key tracking active run admission permits for one tenant. */
    public static String tenantRunsKey(String keyPrefix, String tenantId) {
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        Objects.requireNonNull(tenantId, "tenantId");
        return keyPrefix + ":admission:runs:tenant:" + sha256Hex(tenantId);
    }

    /** Returns the ZSET key tracking global active tool admission permits. */
    public static String globalToolsKey(String keyPrefix) {
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        return keyPrefix + ":admission:tools:global";
    }

    /** Returns the ZSET key tracking active tool admission permits for one run. */
    public static String runToolsKey(String keyPrefix, RunKey runKey) {
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        Objects.requireNonNull(runKey, "runKey");
        return keyPrefix + ":admission:tools:run:" + hashRunKey(runKey);
    }

    /**
     * Hashes the full {@link RunKey} tuple in one digest using length-prefixed framing to prevent
     * delimiter collisions while keeping Redis keys compact and opaque.
     */
    private static String hashRunKey(RunKey runKey) {
        String framed = runKey.tenantId().length() + ":" + runKey.tenantId()
                + "|" + runKey.userId().length() + ":" + runKey.userId()
                + "|" + runKey.sessionId().length() + ":" + runKey.sessionId()
                + "|" + runKey.runId().length() + ":" + runKey.runId();
        return sha256Hex(framed);
    }

    /** Computes lowercase hex-encoded SHA-256 over the UTF-8 representation of {@code value}. */
    public static String sha256Hex(String value) {
        Objects.requireNonNull(value, "value");
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return LOWER_HEX.formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 MessageDigest is unavailable", impossible);
        }
    }
}
