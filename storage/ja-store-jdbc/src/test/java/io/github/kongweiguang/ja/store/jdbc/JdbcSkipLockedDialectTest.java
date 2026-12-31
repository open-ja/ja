/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@code SKIP LOCKED} dialect gating, {@link JdbcSessionWalRepository#lockIndexSql} SQL
 * generation, and concurrent H2 claim mutual exclusion.
 *
 * @author kongweiguang
 */
class JdbcSkipLockedDialectTest {

    @Test
    void supportsSkipLockedMatchesPostgreSqlAndMySqlOnly() {
        assertTrue(JdbcDialect.POSTGRESQL.supportsSkipLocked());
        assertTrue(JdbcDialect.MYSQL.supportsSkipLocked());
        assertFalse(JdbcDialect.H2.supportsSkipLocked());

        assertTrue(JdbcDialect.fromProductName("PostgreSQL").supportsSkipLocked());
        assertTrue(JdbcDialect.fromProductName("MySQL").supportsSkipLocked());
        assertThrows(SessionStorageException.class, () -> JdbcDialect.fromProductName("MariaDB"));
        assertFalse(JdbcDialect.fromProductName("H2").supportsSkipLocked());
    }

    @Test
    void lockIndexSqlGeneratesExpectedLockClause() {
        assertFalse(JdbcSessionWalRepository.lockIndexSql(false, false).contains("FOR UPDATE"));
        assertFalse(JdbcSessionWalRepository.lockIndexSql(false, true).contains("FOR UPDATE"));
        String forUpdate = JdbcSessionWalRepository.lockIndexSql(true, false);
        assertTrue(forUpdate.endsWith("FOR UPDATE"));
        assertFalse(forUpdate.contains("SKIP LOCKED"));
        String skipLocked = JdbcSessionWalRepository.lockIndexSql(true, true);
        assertTrue(skipLocked.endsWith("FOR UPDATE SKIP LOCKED"));
    }

    @Test
    void concurrentClaimsOnH2AllowExactlyOneWinner() throws Exception {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        JdbcAgentStore store = JdbcTestSupport.store(dataSource);
        SessionKey sessionKey = new SessionKey("t-claim", "u-claim", "s-claim");
        store.create(sessionKey, "concurrent claim", Map.of());
        Instant createdAt = JdbcV1TestFixtures.BASE_TIME;
        ExecutionFence expiredFence = new ExecutionFence(
                "dead-node", 0L, createdAt.minusSeconds(60L));
        store.start(JdbcV1TestFixtures.startCommand(
                sessionKey, 0L, null, "r-claim", "op-claim", "fp-claim", expiredFence, createdAt));
        RunKey runKey = new RunKey(sessionKey, "r-claim");

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Optional<ExecutionFence>> nodeA = pool.submit(() -> {
                ready.countDown();
                start.await(5L, TimeUnit.SECONDS);
                return store.claim(runKey, "node-a", createdAt, createdAt.plusSeconds(60L));
            });
            Future<Optional<ExecutionFence>> nodeB = pool.submit(() -> {
                ready.countDown();
                start.await(5L, TimeUnit.SECONDS);
                return store.claim(runKey, "node-b", createdAt, createdAt.plusSeconds(60L));
            });
            assertTrue(ready.await(5L, TimeUnit.SECONDS));
            start.countDown();

            Optional<ExecutionFence> fenceA = nodeA.get(5L, TimeUnit.SECONDS);
            Optional<ExecutionFence> fenceB = nodeB.get(5L, TimeUnit.SECONDS);
            int winners = (fenceA.isPresent() ? 1 : 0) + (fenceB.isPresent() ? 1 : 0);
            assertEquals(1, winners);
            ExecutionFence winner = fenceA.or(() -> fenceB).orElseThrow();
            assertEquals(1L, winner.generation());
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(2L, TimeUnit.SECONDS);
        }
    }
}
