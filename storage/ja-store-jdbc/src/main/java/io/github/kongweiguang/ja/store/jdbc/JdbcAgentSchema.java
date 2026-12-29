/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * Clean-slate Ja 1.0 relational schema owner for the 12-table JDBC session and run store
 * ({@code ja_schema_version} plus 11 store tables).
 *
 * <p>Every store table carries the full partition prefix {@code (tenant_id, user_id, session_id)}
 * so equal identifiers never collide across tenant boundaries and every query uses a uniform key
 * shape with zero column-alias drift. Declarative table specifications in
 * {@link JdbcSchemaCatalog} drive both live installation and {@link #ddlScript(JdbcDialect)},
 * MySQL 8.4 {@code utf8mb4} index key-length verification, and strict metadata validation in
 * {@link JdbcSchemaVerifier} so installation accepts only an empty database or an exact matching
 * 1.0 schema and rejects legacy {@code 0.3.x} or structurally mismatched layouts.
 *
 * @author kongweiguang
 */
public final class JdbcAgentSchema {
    /** Shared component schema version tracking table. */
    public static final String SCHEMA_VERSION_TABLE = "ja_schema_version";
    /** Component identifier recorded in {@code ja_schema_version} for the JDBC agent store. */
    public static final String COMPONENT = "agent-store";
    /** Current schema version expected and installed by this store release. */
    public static final int CURRENT_SCHEMA_VERSION = 1;
    /** Session header and write-slot table. */
    public static final String SESSION_TABLE = "ja_session";
    /** Append-only tree entry table. */
    public static final String ENTRY_TABLE = "ja_entry";
    /** Attachment metadata and external blob key table tied to entry content blocks. */
    public static final String ATTACHMENT_TABLE = "ja_attachment";
    /** Request idempotency operation table. */
    public static final String OPERATION_TABLE = "ja_operation";
    /** Durable run lifecycle and lease table. */
    public static final String RUN_TABLE = "ja_run";
    /** Latest single-row durable execution checkpoint per run. */
    public static final String CHECKPOINT_TABLE = "ja_checkpoint";
    /** Unified tool intent and execution outcome ledger. */
    public static final String TOOL_INTENT_TABLE = "ja_tool_intent";
    /** Unified suspension batch table for approval, input, and child waits. */
    public static final String SUSPENSION_TABLE = "ja_suspension";
    /** Per-item suspension request, decision, and idempotency table. */
    public static final String SUSPENSION_ITEM_TABLE = "ja_suspension_item";
    /** Milestone-only durable run event journal (never stores token deltas). */
    public static final String RUN_EVENT_TABLE = "ja_run_event";
    /** Durable per-run control command queue (steer, follow-up, pause, resume). */
    public static final String RUN_COMMAND_TABLE = "ja_run_command";

    private JdbcAgentSchema() {
    }

    /** Returns the immutable list of all 12 Ja 1.0 schema table names in FK-safe order. */
    static List<String> allTables() {
        return JdbcSchemaCatalog.allTables();
    }

    /**
     * Installs the clean-slate 12-table Ja 1.0 schema idempotently and verifies metadata before
     * recording {@code component='agent-store'} in {@code ja_schema_version}.
     *
     * <p>Any detected {@code 0.3.x} legacy table, incompatible pre-existing table definition, or
     * mismatched {@code ja_schema_version} row fails immediately with
     * {@link SessionStorageException} before dependent DDL executes. On MySQL, where DDL commits
     * implicitly, deferring the version upsert until verification succeeds prevents partial installs
     * from masquerading as valid schemas.
     */
    public static void install(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        JdbcTransactions.execute(dataSource, "install schema", connection -> {
            JdbcDialect dialect = JdbcDialect.detect(connection);
            boolean h2PostgresMode = JdbcDialect.h2PostgresMode(connection);
            JdbcSchemaVerifier.rejectLegacyTables(connection, dialect);
            JdbcSchemaVerifier.rejectIncompatibleExistingTables(connection, dialect);
            rejectMismatchedSchemaVersion(connection, dialect);
            for (JdbcSchemaCatalog.TableSpec table : JdbcSchemaCatalog.tables()) {
                execute(connection, JdbcSchemaCatalog.createTableSql(dialect, h2PostgresMode, table.name()));
            }
            for (JdbcSchemaCatalog.TableSpec table : JdbcSchemaCatalog.tables()) {
                for (JdbcSchemaCatalog.IndexSpec index : table.indexes()) {
                    ensureIndex(
                            connection,
                            dialect,
                            table.name(),
                            index.name(),
                            index.createSql(table.name()));
                }
            }
            JdbcSchemaVerifier.verify(connection, false);
            upsertSchemaVersion(connection, System.currentTimeMillis());
            return null;
        });
    }

    /**
     * Verifies all 12 tables, {@code ja_schema_version} compatibility, columns, nullability,
     * primary keys, unique constraints, composite foreign keys with {@code ON DELETE CASCADE},
     * secondary indexes, large-object capacities, absence of legacy {@code 0.3.x} tables, and
     * MySQL {@code utf8mb4_0900_bin} collations.
     *
     * @return {@code true} when the complete Ja 1.0 schema is usable
     * @throws SessionStorageException when the schema is absent, legacy, or mismatched
     */
    public static boolean verify(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        try (Connection connection = dataSource.getConnection()) {
            JdbcSchemaVerifier.verify(connection, true);
            return true;
        } catch (SQLException error) {
            throw JdbcTransactions.storage("verify schema", error);
        }
    }

    /**
     * Renders a complete, deterministic DDL script for {@code dialect} directly from the same
     * declarative catalog used by {@link #install(DataSource)}.
     *
     * <p>Includes {@code CREATE TABLE IF NOT EXISTS} statements, secondary indexes, and an
     * idempotent {@code ja_schema_version} seed statement for {@code component='agent-store'}.
     *
     * @param dialect target relational dialect
     * @return complete SQL script with LF newlines
     */
    public static String ddlScript(JdbcDialect dialect) {
        return JdbcSchemaCatalog.ddlScript(dialect);
    }

    /**
     * Builds one {@code CREATE TABLE IF NOT EXISTS} DDL statement for the selected dialect.
     *
     * @param dialect detected SQL dialect
     * @param h2PostgresMode whether an H2 connection runs in PostgreSQL compatibility mode
     * @param table one of the Ja 1.0 schema table constants
     * @return complete DDL statement with deterministic LF newlines
     */
    static String createTableSql(JdbcDialect dialect, boolean h2PostgresMode, String table) {
        return JdbcSchemaCatalog.createTableSql(dialect, h2PostgresMode, table);
    }

    /**
     * Estimates the conservative worst-case MySQL 8.4 InnoDB {@code utf8mb4} byte length for every
     * primary key, unique constraint, and secondary index across all tables.
     */
    static Map<String, Integer> mysqlIndexKeyByteLengths() {
        return JdbcSchemaCatalog.mysqlIndexKeyByteLengths();
    }

    /** Verifies through an existing connection so installation validates before recording version. */
    static void verify(Connection connection, boolean requireVersionRow) throws SQLException {
        JdbcSchemaVerifier.verify(connection, requireVersionRow);
    }

    /** Checks physical column capacity without trusting unknown sizes for bounded SQL types. */
    static boolean hasSufficientLargeCapacity(String typeName, long size, JdbcDialect dialect) {
        return JdbcSchemaVerifier.hasSufficientLargeCapacity(typeName, size, dialect);
    }

    /** Accepts only the exact MySQL 8 binary identity collation with explicit {@code NO PAD}. */
    static boolean isNoPadIdentityCollation(String collationName, String padAttribute) {
        return JdbcSchemaVerifier.isNoPadIdentityCollation(collationName, padAttribute);
    }

    /** Fails fast when an already-installed {@code ja_schema_version} row diverges from v1. */
    private static void rejectMismatchedSchemaVersion(Connection connection, JdbcDialect dialect)
            throws SQLException {
        if (JdbcSchemaVerifier.findTable(connection, dialect, SCHEMA_VERSION_TABLE) == null) {
            return;
        }
        verifySchemaVersionRow(connection, false);
    }

    /** Checks the {@code agent-store} row in {@code ja_schema_version} against {@link #CURRENT_SCHEMA_VERSION}. */
    static void verifySchemaVersionRow(Connection connection, boolean requireVersionRow)
            throws SQLException {
        String sql = "SELECT schema_version FROM " + SCHEMA_VERSION_TABLE + " WHERE component = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, COMPONENT);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    if (requireVersionRow) {
                        throw new SessionStorageException(
                                "Missing schema version row in " + SCHEMA_VERSION_TABLE
                                        + " for component '" + COMPONENT + "'",
                                null);
                    }
                    return;
                }
                int version = rows.getInt("schema_version");
                if (version != CURRENT_SCHEMA_VERSION) {
                    throw new SessionStorageException(
                            "Schema version mismatch for component '" + COMPONENT
                                    + "': expected " + CURRENT_SCHEMA_VERSION
                                    + " but found " + version,
                            null);
                }
            }
        }
    }

    /**
     * Portably records {@code (component, schema_version, installed_at_ms)} using
     * update-then-insert so H2 (default and compatibility modes), PostgreSQL, and MySQL behave
     * identically even under concurrent installs.
     */
    private static void upsertSchemaVersion(Connection connection, long installedAtMs)
            throws SQLException {
        String updateSql = "UPDATE " + SCHEMA_VERSION_TABLE
                + " SET schema_version = ?, installed_at_ms = ? WHERE component = ?";
        try (PreparedStatement update = connection.prepareStatement(updateSql)) {
            update.setInt(1, CURRENT_SCHEMA_VERSION);
            update.setLong(2, installedAtMs);
            update.setString(3, COMPONENT);
            if (update.executeUpdate() == 1) {
                return;
            }
        }
        String insertSql = "INSERT INTO " + SCHEMA_VERSION_TABLE
                + " (component, schema_version, installed_at_ms) VALUES (?, ?, ?)";
        try (PreparedStatement insert = connection.prepareStatement(insertSql)) {
            insert.setString(1, COMPONENT);
            insert.setInt(2, CURRENT_SCHEMA_VERSION);
            insert.setLong(3, installedAtMs);
            insert.executeUpdate();
        } catch (SQLException error) {
            if (JdbcValues.isDuplicateKey(error)) {
                verifySchemaVersionRow(connection, true);
                return;
            }
            throw error;
        }
    }

    /** Executes fixed DDL with a short-lived statement. */
    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /** Creates an index idempotently using dialect-appropriate syntax or metadata probing. */
    private static void ensureIndex(
            Connection connection,
            JdbcDialect dialect,
            String table,
            String index,
            String createSql) throws SQLException {
        if (!dialect.supportsCreateIndexIfNotExists()) {
            if (!JdbcSchemaVerifier.indexExists(connection, dialect, table, index)) {
                execute(connection, createSql);
            }
            return;
        }
        int extension = createSql.indexOf("CREATE INDEX ");
        if (extension < 0) {
            throw new SQLException("Unsupported index DDL");
        }
        String idempotentSql = createSql.substring(0, extension + "CREATE INDEX ".length())
                + "IF NOT EXISTS "
                + createSql.substring(extension + "CREATE INDEX ".length());
        execute(connection, idempotentSql);
    }
}
