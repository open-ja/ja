/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * Regression test ensuring {@link JdbcTransactions#readSnapshot} sets transaction isolation before
 * disabling auto-commit or enabling read-only mode so strict JDBC drivers never fail mid-tx.
 *
 * @author kongweiguang
 */
class JdbcTransactionsReadSnapshotOrderTest {
    @Test
    void setsTransactionIsolationBeforeAutoCommitFalseAndReadOnlyTrue() {
        List<String> calls = new ArrayList<>();
        DatabaseMetaData metaData = (DatabaseMetaData) Proxy.newProxyInstance(
                DatabaseMetaData.class.getClassLoader(),
                new Class<?>[] {DatabaseMetaData.class},
                (proxy, method, args) -> {
                    if ("supportsTransactionIsolationLevel".equals(method.getName())) {
                        return true;
                    }
                    return defaultReturn(method.getReturnType());
                });
        Connection connection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> true;
                    case "isReadOnly" -> false;
                    case "getTransactionIsolation" -> Connection.TRANSACTION_READ_COMMITTED;
                    case "getMetaData" -> metaData;
                    case "setTransactionIsolation" -> {
                        calls.add("setTransactionIsolation(" + args[0] + ")");
                        yield null;
                    }
                    case "setAutoCommit" -> {
                        calls.add("setAutoCommit(" + args[0] + ")");
                        yield null;
                    }
                    case "setReadOnly" -> {
                        calls.add("setReadOnly(" + args[0] + ")");
                        yield null;
                    }
                    case "commit" -> {
                        calls.add("commit");
                        yield null;
                    }
                    case "close" -> {
                        calls.add("close");
                        yield null;
                    }
                    default -> defaultReturn(method.getReturnType());
                });
        DataSource dataSource = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> "getConnection".equals(method.getName())
                        ? connection
                        : defaultReturn(method.getReturnType()));

        String result = JdbcTransactions.readSnapshot(dataSource, "test", conn -> "ok");
        assertEquals("ok", result);
        int isoIdx = calls.indexOf("setTransactionIsolation(" + Connection.TRANSACTION_REPEATABLE_READ + ")");
        int autoIdx = calls.indexOf("setAutoCommit(false)");
        int roIdx = calls.indexOf("setReadOnly(true)");
        assertTrue(isoIdx >= 0 && autoIdx > isoIdx && roIdx > isoIdx,
                "Expected isolation before autoCommit/readOnly, actual order: " + calls);
    }

    private static Object defaultReturn(Class<?> type) {
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        return null;
    }
}
