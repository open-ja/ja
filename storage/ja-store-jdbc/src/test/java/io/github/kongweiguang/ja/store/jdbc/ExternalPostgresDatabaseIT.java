/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * PostgreSQL-only integration test verifying transaction-local
 * {@code idle_in_transaction_session_timeout} and database {@code clock_timestamp()} alignment.
 *
 * <p>Kept separate from {@link ExternalJdbcDatabaseIT} (matching {@code ExternalMysqlSkillCollationIT})
 * so MySQL 8.4 CI runs execute every test in {@link ExternalJdbcDatabaseIT} with zero skips.
 *
 * @author kongweiguang
 */
class ExternalPostgresDatabaseIT {
    @Test
    void postgresWritableTransactionsBoundIdleTimeoutAndUseDatabaseClock() throws SQLException {
        ExternalJdbcDatabaseSettings settings = ExternalJdbcDatabaseSettings.read();
        Assumptions.assumeTrue(
                settings.isConfigured(),
                "Skipping external PostgreSQL IT: set -Dja.jdbc.it.url or JA_JDBC_IT_URL");
        settings.requireResetAllowed();
        DataSource dataSource = new DriverManagerDataSource(
                settings.url(), settings.username(), settings.password());
        try (Connection connection = dataSource.getConnection()) {
            JdbcDialect actualDialect = JdbcDialect.detect(connection);
            Assumptions.assumeTrue(
                    actualDialect == JdbcDialect.POSTGRESQL,
                    "Skipping PostgreSQL-only IT on dialect: " + actualDialect);
        }
        ExternalJdbcDatabaseSupport.dropJaTables(dataSource);
        JdbcAgentSchema.install(dataSource);
        assertTrue(JdbcAgentSchema.verify(dataSource));

        String originalTimeout;
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT current_setting('idle_in_transaction_session_timeout')")) {
            assertTrue(rows.next());
            originalTimeout = rows.getString(1);
        }

        long dbNowBefore;
        long dbNowInside;
        String insideTimeout;
        String afterTimeout;
        try (Connection connection = dataSource.getConnection()) {
            dbNowBefore = JdbcTransactions.queryDatabaseEpochMillis(connection, JdbcDialect.POSTGRESQL);
            connection.setAutoCommit(false);
            try {
                dbNowInside = JdbcTransactions.initWritablePostgresSession(connection, 2_000L);
                try (Statement statement = connection.createStatement();
                        ResultSet rows = statement.executeQuery(
                                "SELECT current_setting('idle_in_transaction_session_timeout')")) {
                    assertTrue(rows.next());
                    insideTimeout = rows.getString(1);
                }
                connection.commit();
            } finally {
                connection.setAutoCommit(true);
            }
            try (Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery(
                            "SELECT current_setting('idle_in_transaction_session_timeout')")) {
                assertTrue(rows.next());
                afterTimeout = rows.getString(1);
            }
        }
        assertEquals("2s", insideTimeout);
        assertEquals(originalTimeout, afterTimeout);
        assertTrue(Math.abs(dbNowInside - dbNowBefore) < 5_000L);

        SessionKey key = new SessionKey("t-dbclock", "u-1", "s-dbclock");
        JdbcAgentStore dbClockStore = new JdbcAgentStore(
                dataSource, new JacksonJsonCodec(), null, new InMemoryAttachmentBlobStore(), 2_000L);
        SessionSnapshot created = dbClockStore.create(key, "db-clock", Map.of());
        long dbNowAfter;
        try (Connection connection = dataSource.getConnection()) {
            dbNowAfter = JdbcTransactions.queryDatabaseEpochMillis(connection, JdbcDialect.POSTGRESQL);
        }
        long createdMs = created.createdAt().toEpochMilli();
        assertTrue(createdMs >= dbNowBefore - 1_000L && createdMs <= dbNowAfter + 1_000L,
                "Expected createdAt " + createdMs + " between " + dbNowBefore + " and " + dbNowAfter);
    }
}
