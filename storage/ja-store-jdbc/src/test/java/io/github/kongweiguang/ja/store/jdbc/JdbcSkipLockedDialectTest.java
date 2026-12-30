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
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.store.jdbc.execution.JdbcRunDao;
import io.github.kongweiguang.ja.store.jdbc.session.JdbcSessionDao;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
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
 * Verifies {@code SKIP LOCKED} dialect gating, {@link JdbcRunDao#lockRunSkipLocked} SQL generation,
 * and concurrent H2 claim mutual exclusion.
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
    void lockRunSkipLockedGeneratesExpectedLockClause() throws Exception {
        List<String> capturedSql = new ArrayList<>();
        Connection connection = capturingConnection(capturedSql);
        JdbcRunDao dao = new JdbcRunDao(new JdbcCodec(new JacksonJsonCodec()));
        RunKey runKey = new RunKey(new SessionKey("t1", "u1", "s1"), "r1");

        assertTrue(dao.lockRunSkipLocked(connection, runKey, false, false).isEmpty());
        assertTrue(dao.lockRunSkipLocked(connection, runKey, false, true).isEmpty());
        assertTrue(dao.lockRunSkipLocked(connection, runKey, true, false).isEmpty());
        assertTrue(dao.lockRunSkipLocked(connection, runKey, true, true).isEmpty());

        assertEquals(4, capturedSql.size());
        assertFalse(capturedSql.get(0).contains("FOR UPDATE"));
        assertFalse(capturedSql.get(1).contains("FOR UPDATE"));
        assertTrue(capturedSql.get(2).endsWith("FOR UPDATE"));
        assertFalse(capturedSql.get(2).contains("SKIP LOCKED"));
        assertTrue(capturedSql.get(3).endsWith("FOR UPDATE SKIP LOCKED"));
    }

    @Test
    void sessionLockGeneratesExpectedSkipLockedClause() throws Exception {
        List<String> capturedSql = new ArrayList<>();
        Connection connection = capturingConnection(capturedSql);
        JdbcSessionDao dao = new JdbcSessionDao(new JdbcCodec(new JacksonJsonCodec()));
        SessionKey sessionKey = new SessionKey("t1", "u1", "s1");

        assertTrue(dao.lock(connection, sessionKey, false, false).isEmpty());
        assertTrue(dao.lock(connection, sessionKey, false, true).isEmpty());
        assertTrue(dao.lock(connection, sessionKey, true, false).isEmpty());
        assertTrue(dao.lock(connection, sessionKey, true, true).isEmpty());

        assertEquals(4, capturedSql.size());
        assertFalse(capturedSql.get(0).contains("FOR UPDATE"));
        assertFalse(capturedSql.get(1).contains("FOR UPDATE"));
        assertTrue(capturedSql.get(2).endsWith("FOR UPDATE"));
        assertFalse(capturedSql.get(2).contains("SKIP LOCKED"));
        assertTrue(capturedSql.get(3).endsWith("FOR UPDATE SKIP LOCKED"));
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

    /** Creates a minimal JDBC connection proxy capturing every prepared SQL statement. */
    private static Connection capturingConnection(List<String> capturedSql) {
        ResultSet emptyRows = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> false;
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> emptyRows;
                    case "setString", "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName()) && args != null && args.length >= 1) {
                        capturedSql.add((String) args[0]);
                        return statement;
                    }
                    if ("close".equals(method.getName())) {
                        return null;
                    }
                    return defaultReturn(method.getReturnType());
                });
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive() || type == Void.TYPE) {
            return null;
        }
        if (type == Boolean.TYPE) {
            return false;
        }
        if (type == Integer.TYPE) {
            return 0;
        }
        if (type == Long.TYPE) {
            return 0L;
        }
        return null;
    }
}
