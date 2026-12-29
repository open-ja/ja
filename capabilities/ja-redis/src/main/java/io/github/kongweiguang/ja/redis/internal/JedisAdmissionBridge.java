/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis.internal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.exceptions.JedisNoScriptException;

/**
 * Lua-scripted {@link RedisAdmissionBridge} executing atomic TTL-pruned ZSET lease operations.
 *
 * <p>Every script reads Redis server time via {@code TIME} so lease pruning and renewal are immune
 * to JVM clock skew across cluster nodes. Scripts are dispatched via {@code EVALSHA} with automatic
 * fallback to {@code EVAL} only on {@link JedisNoScriptException}.
 *
 * @author kongweiguang
 */
public final class JedisAdmissionBridge implements RedisAdmissionBridge {
    private static final Logger LOGGER = LoggerFactory.getLogger(JedisAdmissionBridge.class);
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private static final String ACQUIRE_LUA = """
            local t = redis.call('TIME')
            local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', nowMs)
            if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[3]) then
                local expireAtMs = nowMs + tonumber(ARGV[1])
                local pexpireMs = tonumber(ARGV[2])
                redis.call('ZADD', KEYS[1], expireAtMs, ARGV[4])
                if redis.call('PTTL', KEYS[1]) < pexpireMs then
                    redis.call('PEXPIRE', KEYS[1], pexpireMs)
                end
                return 1
            end
            return 0
            """;

    private static final String RENEW_LUA = """
            local t = redis.call('TIME')
            local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            local score = redis.call('ZSCORE', KEYS[1], ARGV[3])
            if score and tonumber(score) > nowMs then
                local expireAtMs = nowMs + tonumber(ARGV[1])
                local pexpireMs = tonumber(ARGV[2])
                redis.call('ZADD', KEYS[1], expireAtMs, ARGV[3])
                if redis.call('PTTL', KEYS[1]) < pexpireMs then
                    redis.call('PEXPIRE', KEYS[1], pexpireMs)
                end
                return 1
            end
            return 0
            """;

    private static final String COUNT_LUA = """
            local t = redis.call('TIME')
            local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', nowMs)
            return redis.call('ZCARD', KEYS[1])
            """;

    private static final String ACQUIRE_SHA = sha1Hex(ACQUIRE_LUA);
    private static final String RENEW_SHA = sha1Hex(RENEW_LUA);
    private static final String COUNT_SHA = sha1Hex(COUNT_LUA);

    private final JedisPool jedisPool;
    private final boolean ownsPool;

    /** Creates an admission bridge over a {@link JedisPool} with explicit ownership semantics. */
    public JedisAdmissionBridge(JedisPool jedisPool, boolean ownsPool) {
        this.jedisPool = Objects.requireNonNull(jedisPool, "jedisPool");
        this.ownsPool = ownsPool;
    }

    @Override
    public boolean tryAcquire(
            String key, long ttlMs, long pexpireMs, int maxPermits, String member) {
        try (Jedis jedis = jedisPool.getResource()) {
            Object result = evalWithCache(
                    jedis,
                    ACQUIRE_LUA,
                    ACQUIRE_SHA,
                    List.of(key),
                    List.of(
                            Long.toString(ttlMs),
                            Long.toString(pexpireMs),
                            Integer.toString(maxPermits),
                            member));
            return Long.valueOf(1L).equals(result);
        }
    }

    @Override
    public boolean renew(String key, long ttlMs, long pexpireMs, String member) {
        try (Jedis jedis = jedisPool.getResource()) {
            Object result = evalWithCache(
                    jedis,
                    RENEW_LUA,
                    RENEW_SHA,
                    List.of(key),
                    List.of(Long.toString(ttlMs), Long.toString(pexpireMs), member));
            return Long.valueOf(1L).equals(result);
        }
    }

    /** Executes {@code ZREM} directly instead of wrapping a single atomic command in Lua. */
    @Override
    public void release(String key, String member) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.zrem(key, member);
        }
    }

    @Override
    public int count(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            Object result = evalWithCache(jedis, COUNT_LUA, COUNT_SHA, List.of(key), List.of());
            if (result instanceof Number number) {
                long value = number.longValue();
                if (value <= 0L) {
                    return 0;
                }
                return (int) Math.min(Integer.MAX_VALUE, value);
            }
            return 0;
        }
    }

    @Override
    public void close() {
        if (ownsPool) {
            try {
                jedisPool.close();
            } catch (RuntimeException failure) {
                LOGGER.warn(
                        "Failed closing owned JedisPool: {}",
                        failure.getMessage() == null
                                ? failure.getClass().getSimpleName()
                                : failure.getMessage());
            }
        }
    }

    /** Attempts {@code EVALSHA} first and falls back to {@code EVAL} only on script-cache misses. */
    private static Object evalWithCache(
            Jedis jedis, String script, String sha1, List<String> keys, List<String> args) {
        try {
            return jedis.evalsha(sha1, keys, args);
        } catch (JedisNoScriptException missing) {
            return jedis.eval(script, keys, args);
        }
    }

    /** Computes lowercase hex-encoded SHA-1 digest required by Redis {@code EVALSHA}. */
    private static String sha1Hex(String script) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-1");
            return LOWER_HEX.formatHex(digest.digest(script.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-1 MessageDigest is unavailable", impossible);
        }
    }
}
