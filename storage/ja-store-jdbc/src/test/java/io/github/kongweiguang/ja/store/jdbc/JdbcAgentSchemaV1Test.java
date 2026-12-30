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
import java.util.Locale;
import java.util.Map;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies the clean-slate 12-table Ja 1.0 JDBC schema ({@code ja_schema_version} plus 11 store
 * tables) across H2 modes, dialect DDL scripts, MySQL 8.4 index key budgets, nullable unique
 * semantics, and strict rejection of legacy, version-mismatched, or structurally altered layouts.
 *
 * @author kongweiguang
 */
class JdbcAgentSchemaV1Test {
    /** Empty install creates all 12 tables idempotently, records version 1, and passes verify. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL", ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE"})
    void installIsIdempotentAndVerifiesAllTwelveTables(String mode) throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);

        JdbcAgentSchema.install(dataSource);
        JdbcAgentSchema.install(dataSource);

        assertEquals(
                List.of(
                        JdbcAgentSchema.SCHEMA_VERSION_TABLE,
                        JdbcAgentSchema.SESSION_TABLE,
                        JdbcAgentSchema.ENTRY_TABLE,
                        JdbcAgentSchema.ATTACHMENT_TABLE,
                        JdbcAgentSchema.OPERATION_TABLE,
                        JdbcAgentSchema.RUN_TABLE,
                        JdbcAgentSchema.CHECKPOINT_TABLE,
                        JdbcAgentSchema.TOOL_INTENT_TABLE,
                        JdbcAgentSchema.SUSPENSION_TABLE,
                        JdbcAgentSchema.SUSPENSION_ITEM_TABLE,
                        JdbcAgentSchema.RUN_EVENT_TABLE,
                        JdbcAgentSchema.RUN_COMMAND_TABLE),
                JdbcAgentSchema.allTables());
        assertTrue(JdbcAgentSchema.verify(dataSource));
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                var rows = statement.executeQuery(
                        "SELECT component, schema_version, installed_at_ms FROM ja_schema_version")) {
            assertTrue(rows.next());
            assertEquals(JdbcAgentSchema.COMPONENT, rows.getString("component"));
            assertEquals(JdbcAgentSchema.CURRENT_SCHEMA_VERSION, rows.getInt("schema_version"));
            assertTrue(rows.getLong("installed_at_ms") > 0L);
            assertFalse(rows.next());
        }
    }

    /** Schema version mismatch or missing version row fails fast in both install and verify. */
    @Test
    void schemaVersionMismatchAndMissingRowFailFast() throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(dataSource);

        execute(dataSource,
                "UPDATE ja_schema_version SET schema_version = 99 WHERE component = 'agent-store'");
        SessionStorageException verifyMismatch = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(dataSource));
        assertTrue(verifyMismatch.getMessage().contains("99"));
        SessionStorageException installMismatch = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.install(dataSource));
        assertTrue(installMismatch.getMessage().contains("99"));

        execute(dataSource, "DELETE FROM ja_schema_version WHERE component = 'agent-store'");
        SessionStorageException missingRow = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(dataSource));
        assertTrue(missingRow.getMessage().contains("agent-store"));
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
        assertTrue(h2Script.contains("cancellation_json CLOB"));
        assertTrue(h2Script.contains("projected_result_json CLOB"));
        assertTrue(h2Script.contains("tool_origin_json CLOB NOT NULL"));
        assertTrue(h2Script.contains("generation BIGINT NOT NULL,"));
        assertFalse(h2Script.contains("expected_tip_entry_id"));
        assertFalse(h2Script.contains("assistant_entry_id"));
        assertTrue(h2Script.contains("MERGE INTO ja_schema_version"));
        assertTrue(pgScript.contains("cancellation_json TEXT"));
        assertTrue(pgScript.contains("projected_result_json TEXT"));
        assertTrue(pgScript.contains("tool_origin_json TEXT NOT NULL"));
        assertTrue(pgScript.contains("ON CONFLICT (component) DO UPDATE"));
        assertTrue(mysqlScript.contains("cancellation_json LONGTEXT"));
        assertTrue(mysqlScript.contains("projected_result_json LONGTEXT"));
        assertTrue(mysqlScript.contains("tool_origin_json LONGTEXT NOT NULL"));
        assertTrue(mysqlScript.contains("ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"));
        assertTrue(mysqlScript.contains("AS new_row ON DUPLICATE KEY UPDATE"));
        assertFalse(mysqlScript.contains("VALUES(schema_version)"));
        assertFalse(mysqlScript.contains("CREATE INDEX IF NOT EXISTS"));
        assertFalse(JdbcAgentSchema.hasSufficientLargeCapacity("jsonb", 0L, JdbcDialect.POSTGRESQL));
        assertTrue(JdbcAgentSchema.hasSufficientLargeCapacity("text", 0L, JdbcDialect.POSTGRESQL));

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

    /** Every primary key, unique constraint, and secondary index stays under MySQL 8.4's 3072B limit. */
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
        assertTrue(lengths.containsKey("ja_schema_version.PK"));
        assertTrue(lengths.containsKey("ja_session.idx_ja_session_updated"));
        assertTrue(lengths.containsKey("ja_session.idx_ja_session_archived"));
        assertTrue(lengths.containsKey("ja_suspension_item.uk_ja_suspension_item_opkey"));
        assertTrue(lengths.containsKey("ja_tool_intent.PK"));
        assertTrue(lengths.containsKey("ja_tool_intent.idx_ja_tool_intent_session_state"));
        assertTrue(lengths.containsKey("ja_suspension.idx_ja_suspension_session_state"));
        assertTrue(lengths.containsKey("ja_operation.PK"));
        assertTrue(lengths.containsKey("ja_suspension_item.idx_ja_suspension_item_kind_state"));
        assertTrue(lengths.containsKey("ja_run_command.PK"));
        assertTrue(lengths.containsKey("ja_run_command.uk_ja_run_command_opkey"));
        assertTrue(lengths.containsKey("ja_run_command.idx_ja_run_command_pending"));
        assertTrue(lengths.containsKey("ja_run.idx_ja_run_cost"));
        assertFalse(lengths.containsKey("ja_entry.idx_ja_entry_parent"));
        assertFalse(lengths.containsKey("ja_tool_intent.idx_ja_tool_intent_state"));
        assertFalse(lengths.containsKey("ja_suspension.idx_ja_suspension_runnable"));
        assertFalse(lengths.containsKey("ja_run_event.idx_ja_run_event_created"));
    }

    /** Dialect DDL maps large text/JSON, scalar cost columns, required storage_key, and MySQL NO PAD collation accurately. */
    @Test
    void dialectDdlUsesPortableLargeTypesAndMysqlNoPadCollation() {
        String pgSession = JdbcAgentSchema.createTableSql(
                JdbcDialect.POSTGRESQL, JdbcAgentSchema.SESSION_TABLE);
        String pgAttachment = JdbcAgentSchema.createTableSql(
                JdbcDialect.POSTGRESQL, JdbcAgentSchema.ATTACHMENT_TABLE);
        String pgRun = JdbcAgentSchema.createTableSql(
                JdbcDialect.POSTGRESQL, JdbcAgentSchema.RUN_TABLE);
        assertTrue(pgSession.contains("metadata_json TEXT NOT NULL"));
        assertFalse(pgAttachment.contains("content_data"));
        assertTrue(pgAttachment.contains("storage_key VARCHAR(512) NOT NULL"));
        assertTrue(pgRun.contains("estimated_cost_currency VARCHAR(16)"));
        assertTrue(pgRun.contains("estimated_cost_amount DECIMAL(32, 12)"));
        assertTrue(pgRun.contains("terminal_result_json TEXT"));
        assertTrue(pgRun.contains("error_message TEXT"));

        String mysqlSession = JdbcAgentSchema.createTableSql(
                JdbcDialect.MYSQL, JdbcAgentSchema.SESSION_TABLE);
        String mysqlAttachment = JdbcAgentSchema.createTableSql(
                JdbcDialect.MYSQL, JdbcAgentSchema.ATTACHMENT_TABLE);
        String mysqlEvent = JdbcAgentSchema.createTableSql(
                JdbcDialect.MYSQL, JdbcAgentSchema.RUN_EVENT_TABLE);
        assertTrue(mysqlSession.contains("metadata_json LONGTEXT NOT NULL"));
        assertFalse(mysqlAttachment.contains("content_data"));
        assertTrue(mysqlAttachment.contains("storage_key VARCHAR(512) NOT NULL"));
        assertTrue(mysqlEvent.contains("payload_json LONGTEXT NOT NULL"));
        assertTrue(mysqlSession.contains("ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"));
        assertFalse(mysqlSession.contains("COLLATE=utf8mb4_bin"));

        String h2Attachment = JdbcAgentSchema.createTableSql(
                JdbcDialect.H2, JdbcAgentSchema.ATTACHMENT_TABLE);
        assertFalse(h2Attachment.contains("content_data"));
        assertTrue(h2Attachment.contains("storage_key VARCHAR(512) NOT NULL"));
    }

    /** Incompatible 0.3.x ja_session schemas are rejected by structural verification without legacy table lists. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void installAndVerifyRejectLegacyZeroThreeSchema(String mode) throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE ja_session (
                        id VARCHAR(128) NOT NULL,
                        tenant_id VARCHAR(128) NOT NULL,
                        user_id VARCHAR(128) NOT NULL,
                        version BIGINT NOT NULL,
                        metadata_json TEXT NOT NULL,
                        created_at_ms BIGINT NOT NULL,
                        updated_at_ms BIGINT NOT NULL,
                        PRIMARY KEY (tenant_id, user_id, id)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE ja_session_entry (
                        tenant_id VARCHAR(128) NOT NULL,
                        user_id VARCHAR(128) NOT NULL,
                        id VARCHAR(128) NOT NULL,
                        session_id VARCHAR(128) NOT NULL,
                        revision BIGINT NOT NULL,
                        PRIMARY KEY (tenant_id, user_id, session_id, id)
                    )
                    """);
        }

        SessionStorageException installError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.install(dataSource));
        assertTrue(installError.getMessage().contains("session_id"));

        SessionStorageException verifyError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(dataSource));
        assertTrue(verifyError.getMessage().toLowerCase(Locale.ROOT).contains("ja_schema_version"));
    }

    /** A mismatched ja_session column layout without leftover tables is still rejected. */
    @Test
    void installRejectsMismatchedSessionTableWithoutLegacySiblings() throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource("");
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE ja_session (
                        id VARCHAR(128) NOT NULL,
                        tenant_id VARCHAR(128) NOT NULL,
                        user_id VARCHAR(128) NOT NULL,
                        version BIGINT NOT NULL,
                        metadata_json CLOB NOT NULL,
                        created_at_ms BIGINT NOT NULL,
                        updated_at_ms BIGINT NOT NULL,
                        PRIMARY KEY (tenant_id, user_id, id)
                    )
                    """);
        }

        SessionStorageException error = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.install(dataSource));
        assertTrue(error.getMessage().contains("session_id"));
    }

    /** Legacy ja_run tables with NOT NULL first_entry_id fail verify and install. */
    @Test
    void verifyRejectsNotNullFirstEntryId() throws SQLException {
        JdbcDataSource fresh = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(fresh);
        assertTrue(JdbcAgentSchema.verify(fresh));

        JdbcDataSource legacy = JdbcTestSupport.dataSource("");
        String legacyScript = JdbcAgentSchema.ddlScript(JdbcDialect.H2)
                .replace("first_entry_id VARCHAR(128),", "first_entry_id VARCHAR(128) NOT NULL,");
        assertTrue(legacyScript.contains("first_entry_id VARCHAR(128) NOT NULL,"));
        execute(legacy, legacyScript);

        SessionStorageException verifyError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(legacy));
        assertTrue(verifyError.getMessage().contains("first_entry_id"));
        assertTrue(verifyError.getMessage().contains("must be nullable"));

        SessionStorageException installError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.install(legacy));
        assertTrue(installError.getMessage().contains("first_entry_id"));
        assertTrue(installError.getMessage().contains("must be nullable"));

        // install() must not auto-ALTER an existing operator table.
        assertThrows(SessionStorageException.class, () -> JdbcAgentSchema.verify(legacy));

        execute(legacy, "ALTER TABLE ja_run ALTER COLUMN first_entry_id DROP NOT NULL");
        assertTrue(JdbcAgentSchema.verify(legacy));
    }

    /** Missing foreign keys, missing unique indexes, and nullable required columns fail verify. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void verifyRejectsDroppedConstraintAndMissingIndex(String mode) throws SQLException {
        JdbcDataSource droppedFk = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(droppedFk);
        execute(droppedFk, "ALTER TABLE ja_run_event DROP CONSTRAINT fk_ja_run_event_run");
        SessionStorageException fkError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(droppedFk));
        assertTrue(fkError.getMessage().contains("foreign key"));

        JdbcDataSource droppedIndex = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(droppedIndex);
        execute(droppedIndex, "DROP INDEX idx_ja_run_recovery");
        SessionStorageException idxError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(droppedIndex));
        assertTrue(idxError.getMessage().contains("index"));

        JdbcDataSource droppedUnique = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(droppedUnique);
        execute(droppedUnique,
                "ALTER TABLE ja_tool_intent DROP CONSTRAINT uk_ja_tool_intent_exec_key");
        SessionStorageException ukError = assertThrows(
                SessionStorageException.class, () -> JdbcAgentSchema.verify(droppedUnique));
        assertTrue(ukError.getMessage().contains("unique index"));
    }

    /** Nullable operation_key unique constraint allows multiple undecided suspension items. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void suspensionItemUniqueOperationKeyAllowsMultipleNullsAndRejectsDuplicate(String mode)
            throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        execute(dataSource, """
                INSERT INTO ja_session (
                    tenant_id, user_id, session_id, version, metadata_json,
                    created_at_ms, updated_at_ms
                ) VALUES ('t1', 'u1', 's1', 1, '{}', 100, 100)
                """);
        execute(dataSource, """
                INSERT INTO ja_run (
                    tenant_id, user_id, session_id, run_id, run_state, execution_phase,
                    run_revision, generation, first_entry_id, subrun_depth, profile_json,
                    accounting_json, created_at_ms, updated_at_ms
                ) VALUES (
                    't1', 'u1', 's1', 'r1', 'SUSPENDED', 'PREPARE_TOOLS',
                    1, 1, 'e1', 0, '{}', '{}', 100, 100
                )
                """);
        execute(dataSource, """
                INSERT INTO ja_suspension (
                    tenant_id, user_id, session_id, run_id, batch_id, revision,
                    suspension_state, created_at_ms, updated_at_ms
                ) VALUES ('t1', 'u1', 's1', 'r1', 'b1', 1, 'OPEN', 100, 100)
                """);
        execute(dataSource, """
                INSERT INTO ja_suspension_item (
                    tenant_id, user_id, session_id, run_id, batch_id, item_id, ordinal,
                    item_kind, item_state, request_json, operation_key,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    't1', 'u1', 's1', 'r1', 'b1', 'i1', 0,
                    'APPROVAL', 'PENDING', '{}', NULL, 100, 100
                )
                """);
        execute(dataSource, """
                INSERT INTO ja_suspension_item (
                    tenant_id, user_id, session_id, run_id, batch_id, item_id, ordinal,
                    item_kind, item_state, request_json, operation_key,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    't1', 'u1', 's1', 'r1', 'b1', 'i2', 1,
                    'INPUT', 'PENDING', '{}', NULL, 100, 100
                )
                """);
        execute(dataSource, """
                INSERT INTO ja_suspension_item (
                    tenant_id, user_id, session_id, run_id, batch_id, item_id, ordinal,
                    item_kind, item_state, request_json, operation_key,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    't1', 'u1', 's1', 'r1', 'b1', 'i3', 2,
                    'APPROVAL', 'ANSWERED', '{}', 'op-1', 100, 100
                )
                """);
        assertThrows(SQLException.class, () -> execute(dataSource, """
                INSERT INTO ja_suspension_item (
                    tenant_id, user_id, session_id, run_id, batch_id, item_id, ordinal,
                    item_kind, item_state, request_json, operation_key,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    't1', 'u1', 's1', 'r1', 'b1', 'i4', 3,
                    'APPROVAL', 'ANSWERED', '{}', 'op-1', 100, 100
                )
                """));
    }

    /** Executes one DDL or fixture SQL statement against the isolated test database. */
    private static void execute(JdbcDataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
