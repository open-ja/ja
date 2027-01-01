/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies the clean-slate 5-table Ja 1.0 ACID WAL JDBC schema ({@code ja_schema_meta},
 * {@code ja_session_index}, {@code ja_session_wal}, {@code ja_session_attachment},
 * {@code ja_tool_output}) across H2 modes, dialect DDL scripts, MySQL 8.4 index key budgets,
 * CHECK constraints, and strict rejection of version-mismatched or structurally altered layouts.
 *
 * @author kongweiguang
 */
class JdbcAgentSchemaTest {
    /** Empty install creates all 5 WAL tables idempotently, records version 2, and passes verify. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL", ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE"})
    void installIsIdempotentAndVerifiesAllFiveWalTables(String mode) throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);

        JdbcAgentSchema.install(dataSource);
        JdbcAgentSchema.install(dataSource);

        assertEquals(
                List.of(
                        JdbcAgentSchema.SCHEMA_META_TABLE,
                        JdbcAgentSchema.SESSION_INDEX_TABLE,
                        JdbcAgentSchema.SESSION_WAL_TABLE,
                        JdbcAgentSchema.SESSION_ATTACHMENT_TABLE,
                        JdbcAgentSchema.TOOL_OUTPUT_TABLE),
                JdbcAgentSchema.allTables());
        assertTrue(JdbcAgentSchema.verify(dataSource));
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                var rows = statement.executeQuery(
                        "SELECT component, schema_version, updated_at FROM ja_schema_meta")) {
            assertTrue(rows.next());
            assertEquals(JdbcAgentSchema.COMPONENT, rows.getString("component"));
            assertEquals(JdbcAgentSchema.CURRENT_SCHEMA_VERSION, rows.getInt("schema_version"));
            assertTrue(rows.getLong("updated_at") > 0L);
            assertFalse(rows.next());
        }
    }

    /** Schema version mismatch or missing version row fails fast in both install and verify. */
    @Test
    void schemaVersionMismatchAndMissingRowFailFast() throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(dataSource);

        execute(dataSource, "UPDATE ja_schema_meta SET schema_version = 99");
        SessionStorageException verifyMismatch = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(dataSource));
        assertTrue(verifyMismatch.getMessage().contains("99"));
        SessionStorageException installMismatch = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.install(dataSource));
        assertTrue(installMismatch.getMessage().contains("99"));

        execute(dataSource, "DELETE FROM ja_schema_meta");
        SessionStorageException missingRow = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(dataSource));
        assertTrue(missingRow.getMessage().contains("ja_schema_meta"));
    }

    /** ddlScript emits single-source DDL for H2, PostgreSQL, and MySQL and executes idempotently on H2. */
    @Test
    void ddlScriptCoversAllDialectsAndInstallsVerifiableH2Schema() throws SQLException {
        String h2Script = JdbcAgentSchema.ddlScript(JdbcDialect.H2);
        String pgScript = JdbcAgentSchema.ddlScript(JdbcDialect.POSTGRESQL);
        String mysqlScript = JdbcAgentSchema.ddlScript(JdbcDialect.MYSQL);

        for (String table : JdbcAgentSchema.allTables()) {
            assertTrue(h2Script.contains("CREATE TABLE IF NOT EXISTS " + table));
            assertTrue(pgScript.contains("CREATE TABLE IF NOT EXISTS " + table));
            assertTrue(mysqlScript.contains("CREATE TABLE IF NOT EXISTS " + table));
        }
        assertTrue(h2Script.contains("line_json CLOB NOT NULL"));
        assertTrue(h2Script.contains("payload_bytes BINARY LARGE OBJECT"));
        assertTrue(h2Script.contains("MERGE INTO ja_schema_meta"));
        assertTrue(pgScript.contains("line_json TEXT NOT NULL"));
        assertTrue(pgScript.contains("payload_bytes BYTEA"));
        assertTrue(pgScript.contains("ON CONFLICT (component) DO UPDATE"));
        assertTrue(mysqlScript.contains("line_json LONGTEXT NOT NULL"));
        assertTrue(mysqlScript.contains("payload_bytes LONGBLOB"));
        assertTrue(mysqlScript.contains("ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"));
        assertTrue(mysqlScript.contains("AS new_row ON DUPLICATE KEY UPDATE"));
        assertFalse(mysqlScript.contains("CREATE INDEX IF NOT EXISTS"));

        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        execute(dataSource, h2Script);
        execute(dataSource, h2Script);
        assertTrue(JdbcAgentSchema.verify(dataSource));
    }

    /** Verification rejects an empty database before schema installation. */
    @Test
    void verifyRejectsEmptyDatabase() {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");

        assertThrows(SessionStorageException.class, () -> JdbcAgentSchema.verify(dataSource));
    }

    /** Every primary key and secondary index stays under MySQL 8.4's 3072B limit. */
    @Test
    void allMysqlUtf8mb4IndexKeyLengthsStayWithinInnoDbLimit() {
        Map<String, Integer> lengths = JdbcAgentSchema.mysqlIndexKeyByteLengths();
        assertFalse(lengths.isEmpty());
        for (Map.Entry<String, Integer> entry : lengths.entrySet()) {
            assertTrue(
                    entry.getValue() <= JdbcDialect.MYSQL_MAX_INDEX_KEY_BYTES,
                    () -> entry.getKey() + " exceeds MySQL 8.4 3072-byte limit: "
                            + entry.getValue());
        }
        assertTrue(lengths.containsKey("ja_schema_meta.PK"));
        assertTrue(lengths.containsKey("ja_session_index.PK"));
        assertTrue(lengths.containsKey("ja_session_wal.PK"));
        assertTrue(lengths.containsKey("ja_session_attachment.PK"));
        assertTrue(lengths.containsKey("ja_tool_output.PK"));
    }

    /** Rejects pre-existing tables missing required WAL columns. */
    @Test
    void installAndVerifyRejectIncompatibleExistingTable() throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        execute(dataSource, """
                CREATE TABLE ja_session_index (
                    tenant_id VARCHAR(128) NOT NULL,
                    user_id VARCHAR(128) NOT NULL,
                    session_id VARCHAR(128) NOT NULL,
                    PRIMARY KEY (tenant_id, user_id, session_id)
                )
                """);

        SessionStorageException error = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.install(dataSource));
        assertTrue(error.getMessage().contains("ja_session_index"));
    }

    /** Attachment CHECK constraint rejects rows with both blob_ref and payload_bytes NULL. */
    @Test
    void attachmentRejectsRowWithoutBlobRefOrPayloadBytes() throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(dataSource);
        execute(dataSource, """
                INSERT INTO ja_session_index (
                    tenant_id, user_id, session_id, version, tip_entry_id, active_run_id,
                    title, metadata_json, created_at, updated_at, archived_at,
                    active_runs, waiting_runs, unknown_outcome_runs, has_pending_work,
                    has_open_suspension, parent_session_ids_json, cost_json, next_seq
                ) VALUES ('t1', 'u1', 's1', 0, NULL, NULL, 'test', '{}', 0, 0, NULL, 0, 0, 0, 0, 0, '[]', '{}', 0)
                """);

        assertThrows(SQLException.class, () -> execute(dataSource, """
                INSERT INTO ja_session_attachment (
                    tenant_id, user_id, session_id, attachment_id, modality, mime_type,
                    file_name, size_bytes, sha256, blob_ref, payload_bytes, created_at
                ) VALUES ('t1', 'u1', 's1', 'a1', 'IMAGE', 'image/png', 'x.png', 1, '00', NULL, NULL, 0)
                """));
    }

    /** Database-authoritative clock aligns with UTC across H2 compatibility modes; explicit clock wins. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL", ";MODE=MySQL"})
    void defaultConstructorUsesUtcDatabaseClockAndExplicitClockIsHonored(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        JdbcAgentStore dbClockStore = new JdbcAgentStore(dataSource);

        long before = System.currentTimeMillis();
        var created = dbClockStore.create(
                new io.github.kongweiguang.ja.agent.session.SessionKey("t1", "u1", "s-clock"),
                "clock",
                Map.of());
        long after = System.currentTimeMillis();
        long createdMs = created.createdAt().toEpochMilli();
        assertTrue(createdMs >= before - 5_000L && createdMs <= after + 5_000L,
                "Expected UTC DB clock timestamp near [" + before + ", " + after + "], got " + createdMs);

        java.time.Instant fixed = java.time.Instant.parse("2026-01-01T00:00:00Z");
        JdbcAgentStore fixedStore = new JdbcAgentStore(
                dataSource,
                new io.github.kongweiguang.ja.ai.json.JacksonJsonCodec(),
                java.time.Clock.fixed(fixed, java.time.ZoneOffset.UTC));
        var fixedCreated = fixedStore.create(
                new io.github.kongweiguang.ja.agent.session.SessionKey("t1", "u1", "s-fixed"),
                "fixed",
                Map.of());
        assertEquals(fixed, fixedCreated.createdAt());
    }

    private static void execute(JdbcDataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
