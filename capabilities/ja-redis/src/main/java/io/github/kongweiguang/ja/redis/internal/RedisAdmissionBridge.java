/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis.internal;

/**
 * Atomic ZSET-lease transport abstraction for {@code RedisExecutionAdmission}.
 *
 * <p>Lease expiry timestamps are derived from authoritative Redis server time ({@code TIME}) inside
 * Lua scripts rather than client wall clocks, preventing cross-node clock skew from prematurely
 * reclaiming active permits or extending expired leases.
 *
 * @author kongweiguang
 */
public interface RedisAdmissionBridge extends AutoCloseable {
    /**
     * Atomically prunes expired entries from {@code key} using Redis server time and inserts
     * {@code member} with relative lease duration {@code ttlMs} when cardinality remains below
     * {@code maxPermits}.
     */
    boolean tryAcquire(String key, long ttlMs, long pexpireMs, int maxPermits, String member);

    /**
     * Atomically extends {@code member}'s expiration score by {@code ttlMs} from Redis server time
     * and preserves any longer key TTL, failing if {@code member} is missing or already expired.
     */
    boolean renew(String key, long ttlMs, long pexpireMs, String member);

    /** Removes {@code member} from {@code key}. */
    void release(String key, String member);

    /** Atomically prunes expired entries from {@code key} using Redis server time and counts live ones. */
    int count(String key);

    /** Releases any owned pool resources idempotently. */
    @Override
    default void close() {
        // Default no-op for caller-owned or in-memory test bridges.
    }
}
