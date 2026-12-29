/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.JedisPool;

/**
 * Unit tests for {@link RedisOptions} defaults, validation, normalization, pool bounds, and
 * credential redaction.
 *
 * @author kongweiguang
 */
class RedisOptionsTest {

    @Test
    void defaultsMatchContract() {
        RedisOptions options = RedisOptions.defaults();
        assertNull(options.uri());
        assertEquals("localhost", options.host());
        assertEquals(6379, options.port());
        assertNull(options.password());
        assertEquals(0, options.database());
        assertFalse(options.ssl());
        assertEquals("ja", options.keyPrefix());
        assertEquals(Duration.ofSeconds(2L), options.connectTimeout());
        assertEquals(Duration.ofSeconds(2L), options.socketTimeout());
        assertEquals(Duration.ofSeconds(60L), options.permitTtl());
        assertEquals(Duration.ofSeconds(20L), options.permitRenewInterval());
        assertEquals(16, options.maxTotalConnections());
    }

    @Test
    void normalizesKeyPrefixAndFloorsDefaultRenewInterval() {
        RedisOptions floored = RedisOptions.builder()
                .keyPrefix("  ::prod:ja::  ")
                .permitTtl(Duration.ofMillis(200L))
                .build();
        assertEquals("prod:ja", floored.keyPrefix());
        assertEquals(Duration.ofMillis(100L), floored.permitRenewInterval());

        RedisOptions third = RedisOptions.builder()
                .permitTtl(Duration.ofMillis(600L))
                .build();
        assertEquals(Duration.ofMillis(200L), third.permitRenewInterval());

        RedisOptions tiny = RedisOptions.builder()
                .permitTtl(Duration.ofMillis(90L))
                .build();
        assertEquals(Duration.ofMillis(30L), tiny.permitRenewInterval());
    }

    @Test
    void acceptsRedisAndRedissUrisAndRedactsSecretsInToString() {
        RedisOptions withUriUserInfo = RedisOptions.builder()
                .uri(URI.create("rediss://alice:s3cr3t-pass@redis.internal:6380/2"))
                .build();
        String userInfoRendered = withUriUserInfo.toString();
        assertFalse(userInfoRendered.contains("s3cr3t-pass"));
        assertFalse(userInfoRendered.contains("alice"));
        assertTrue(userInfoRendered.contains("rediss://<redacted>@redis.internal:6380/2"));
        assertTrue(userInfoRendered.contains("password=null"));

        RedisOptions withSeparatePassword = RedisOptions.builder()
                .uri(URI.create("redis://localhost:6379/0"))
                .password("another-secret")
                .build();
        String passwordRendered = withSeparatePassword.toString();
        assertFalse(passwordRendered.contains("another-secret"));
        assertTrue(passwordRendered.contains("redis://localhost:6379/0"));
        assertTrue(passwordRendered.contains("password=<redacted>"));
    }

    @Test
    void rejectsUriUserInfoCombinedWithSeparatePassword() {
        assertInvalid(() -> RedisOptions.builder()
                .uri(URI.create("rediss://alice:s3cr3t-pass@redis.internal:6380/2"))
                .password("another-secret")
                .build());
    }

    @Test
    void createPoolConfiguresIdleAndMaxWaitBoundsAcrossAllPaths() {
        Duration connectTimeout = Duration.ofMillis(1500L);

        RedisOptions redissWithPath = RedisOptions.builder()
                .uri(URI.create("rediss://redis.internal:6380/2"))
                .password("k8s-secret")
                .connectTimeout(connectTimeout)
                .maxTotalConnections(24)
                .build();
        try (JedisPool pool = redissWithPath.createPool()) {
            assertNotNull(pool);
            assertFalse(pool.isClosed());
            assertEquals(24, pool.getMaxTotal());
            assertEquals(24, pool.getMaxIdle());
            assertEquals(connectTimeout, pool.getMaxWaitDuration());
        }

        RedisOptions redisWithUserInfo = RedisOptions.builder()
                .uri(URI.create("redis://alice:secret@redis.internal"))
                .database(3)
                .connectTimeout(connectTimeout)
                .maxTotalConnections(12)
                .build();
        try (JedisPool pool = redisWithUserInfo.createPool()) {
            assertNotNull(pool);
            assertFalse(pool.isClosed());
            assertEquals(12, pool.getMaxTotal());
            assertEquals(12, pool.getMaxIdle());
            assertEquals(connectTimeout, pool.getMaxWaitDuration());
        }

        RedisOptions hostPort = RedisOptions.builder()
                .host("redis.internal")
                .port(6380)
                .database(4)
                .password("direct-secret")
                .connectTimeout(connectTimeout)
                .maxTotalConnections(20)
                .build();
        try (JedisPool pool = hostPort.createPool()) {
            assertNotNull(pool);
            assertFalse(pool.isClosed());
            assertEquals(20, pool.getMaxTotal());
            assertEquals(20, pool.getMaxIdle());
            assertEquals(connectTimeout, pool.getMaxWaitDuration());
        }
    }

    @Test
    void acceptsUriWithPasswordOnlyOrUsernameOnlyUserInfo() {
        RedisOptions passwordOnly = RedisOptions.builder()
                .uri(URI.create("redis://:s3cr3t@redis.internal:6379/1"))
                .build();
        try (JedisPool pool = passwordOnly.createPool()) {
            assertNotNull(pool);
        }

        RedisOptions usernameOnly = RedisOptions.builder()
                .uri(URI.create("redis://alice@redis.internal:6379/"))
                .database(2)
                .build();
        try (JedisPool pool = usernameOnly.createPool()) {
            assertNotNull(pool);
        }
    }

    @Test
    void rejectsInvalidValues() {
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("http://localhost:6379")).build());
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("localhost:6379")).build());
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("redis:///0")).build());
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("redis://localhost:0")).build());
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("redis://localhost:70000")).build());
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("redis://localhost:6379/abc")).build());
        assertInvalid(() -> RedisOptions.builder().uri(URI.create("redis://localhost:6379/-1")).build());
        assertInvalid(() -> RedisOptions.builder().host("  ").build());
        assertInvalid(() -> RedisOptions.builder().port(0).build());
        assertInvalid(() -> RedisOptions.builder().port(65536).build());
        assertInvalid(() -> RedisOptions.builder().database(-1).build());
        assertInvalid(() -> RedisOptions.builder().keyPrefix(":::").build());
        assertInvalid(() -> RedisOptions.builder().connectTimeout(Duration.ZERO).build());
        assertInvalid(() -> RedisOptions.builder().socketTimeout(Duration.ofMillis(-5L)).build());
        assertInvalid(() -> RedisOptions.builder().permitTtl(Duration.ZERO).build());
        assertInvalid(() -> RedisOptions.builder()
                .permitTtl(Duration.ofSeconds(10L))
                .permitRenewInterval(Duration.ofSeconds(10L))
                .build());
        assertInvalid(() -> RedisOptions.builder()
                .permitTtl(Duration.ofSeconds(10L))
                .permitRenewInterval(Duration.ZERO)
                .build());
        assertInvalid(() -> RedisOptions.builder().maxTotalConnections(0).build());
    }

    private static void assertInvalid(Runnable action) {
        JaException ex = assertThrows(JaException.class, action::run);
        assertEquals(JaErrorCode.INVALID_ARGUMENT, ex.errorCode());
    }
}
