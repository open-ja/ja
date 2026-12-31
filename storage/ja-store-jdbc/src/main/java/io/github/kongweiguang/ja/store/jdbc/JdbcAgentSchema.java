/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.sql.DataSource;

/**
 * Clean-slate Ja 1.0 5-table ACID WAL schema owner ({@code ja_schema_meta},
 * {@code ja_session_index}, {@code ja_session_wal}, {@code ja_session_attachment},
 * {@code ja_tool_output}).
 *
 * <p>Uses {@code schema_version = 2} to distinguish the 5-table WAL layout cleanly from the
 * retired 12-table v1 schema. All identity columns use {@code VARCHAR(128)} and MySQL tables
 * enforce {@code utf8mb4_0900_bin} {@code NO PAD} binary collation so distinct Java identifiers
 * never collide in SQL.
 *
 * @author kongweiguang
 */
public final class JdbcAgentSchema {
    /** Schema version metadata table. */
    public static final String SCHEMA_META_TABLE = "ja_schema_meta";
    /** Lightweight per-session index and row-lock serialization table. */
    public static final String SESSION_INDEX_TABLE = "ja_session_index";
    /** Append-only ordered WAL line storage table. */
    public static final String SESSION_WAL_TABLE = "ja_session_wal";
    /** Session-scoped attachment metadata and optional inline BLOB payload table. */
    public static final String SESSION_ATTACHMENT_TABLE = "ja_session_attachment";
    /** Standalone session-partitioned offloaded tool output table. */
    public static final String TOOL_OUTPUT_TABLE = "ja_tool_output";
    /** Current schema version representing the Ja 1.0 5-table WAL layout. */
    public static final int CURRENT_SCHEMA_VERSION = 2;

    private static final String IDX_SESSION_INDEX_UPDATED = "idx_ja_session_index_updated";
    private static final String IDX_SESSION_INDEX_ARCHIVED = "idx_ja_session_index_archived";

    private static final List<String> ALL_TABLES = List.of(
            SCHEMA_META_TABLE,
            SESSION_INDEX_TABLE,
            SESSION_WAL_TABLE,
            SESSION_ATTACHMENT_TABLE,
            TOOL_OUTPUT_TABLE);

    private static final Map<String, List<String>> REQUIRED_COLUMNS = Map.of(
            SCHEMA_META_TABLE, List.of("schema_version", "updated_at"),
            SESSION_INDEX_TABLE, List.of(
                    "tenant_id", "user_id", "session_id", "title",
                    "created_at", "updated_at", "archived_at",
                    "active_runs", "waiting_runs", "unknown_outcome_runs",
                    "has_pending_work", "has_open_suspension",
                    "parent_session_ids_json", "cost_json", "next_seq"),
            SESSION_WAL_TABLE, List.of("tenant_id", "user_id", "session_id", "seq", "line_json"),
            SESSION_ATTACHMENT_TABLE, List.of(
                    "tenant_id", "user_id", "session_id", "attachment_id",
                    "modality", "mime_type", "file_name", "size_bytes",
                    "sha256", "blob_ref", "payload_bytes", "created_at"),
            TOOL_OUTPUT_TABLE, List.of(
                    "tenant_id", "user_id", "session_id", "output_id",
                    "run_id", "tool_call_id", "tool_name",
                    "content", "size_bytes", "total_lines", "created_at"));

    private JdbcAgentSchema() {
    }

    /** Returns the immutable list of all 5 Ja 1.0 WAL schema table names in FK-safe order. */
    static List<String> allTables() {
        return ALL_TABLES;
    }

    /**
     * Installs the 5-table Ja 1.0 WAL schema idempotently and verifies table layout and
     * {@code ja_schema_meta.schema_version = 2}.
     *
     * <p>Any pre-existing table missing required columns or any mismatched schema version fails
     * immediately with {@link SessionStorageException}.
     */
    public static void install(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        JdbcTransactions.execute(dataSource, "install schema", connection -> {
            JdbcDialect dialect = JdbcDialect.detect(connection);
            rejectIncompatibleExistingTables(connection, dialect);
            if (tableExists(connection, dialect, SCHEMA_META_TABLE)) {
                verifySchemaVersion(connection, false);
            }
            for (String table : ALL_TABLES) {
                execute(connection, createTableSql(dialect, table));
            }
            createIndexIfMissing(
                    connection, dialect, SESSION_INDEX_TABLE, IDX_SESSION_INDEX_UPDATED,
                    "tenant_id, user_id, updated_at");
            createIndexIfMissing(
                    connection, dialect, SESSION_INDEX_TABLE, IDX_SESSION_INDEX_ARCHIVED,
                    "archived_at");
            verify(connection, false);
            upsertSchemaVersion(connection, System.currentTimeMillis());
            return null;
        });
    }

    /**
     * Verifies all 5 WAL tables, required columns, and {@code ja_schema_meta.schema_version = 2}.
     *
     * @return {@code true} when the complete Ja 1.0 5-table WAL schema is usable
     * @throws SessionStorageException when the schema is absent or structurally mismatched
     */
    public static boolean verify(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        try (Connection connection = dataSource.getConnection()) {
            verify(connection, true);
            return true;
        } catch (SQLException error) {
            throw JdbcTransactions.storage("verify schema", error);
        }
    }

    /**
     * Renders a complete, deterministic DDL script for {@code dialect} including tables,
     * secondary indexes, and an idempotent {@code ja_schema_meta} seed for version {@code 2}.
     */
    public static String ddlScript(JdbcDialect dialect) {
        Objects.requireNonNull(dialect, "dialect");
        StringBuilder script = new StringBuilder();
        for (String table : ALL_TABLES) {
            script.append(createTableSql(dialect, table)).append(";\n\n");
        }
        String indexPrefix = dialect.supportsCreateIndexIfNotExists()
                ? "CREATE INDEX IF NOT EXISTS "
                : "CREATE INDEX ";
        script.append(indexPrefix).append(IDX_SESSION_INDEX_UPDATED)
                .append(" ON ").append(SESSION_INDEX_TABLE)
                .append(" (tenant_id, user_id, updated_at);\n");
        script.append(indexPrefix).append(IDX_SESSION_INDEX_ARCHIVED)
                .append(" ON ").append(SESSION_INDEX_TABLE)
                .append(" (archived_at);\n\n");
        script.append(seedVersionSql(dialect)).append(";\n");
        return script.toString();
    }

    /** Builds one {@code CREATE TABLE IF NOT EXISTS} statement for the selected dialect. */
    static String createTableSql(JdbcDialect dialect, String table) {
        Objects.requireNonNull(dialect, "dialect");
        Objects.requireNonNull(table, "table");
        String text = dialect.largeJsonType();
        String binary = dialect.largeBinaryType();
        String options = dialect.tableOptions();
        return switch (table) {
            case SCHEMA_META_TABLE -> "CREATE TABLE IF NOT EXISTS " + SCHEMA_META_TABLE + " (\n"
                    + "    schema_version INT NOT NULL,\n"
                    + "    updated_at BIGINT NOT NULL,\n"
                    + "    PRIMARY KEY (schema_version)\n"
                    + ")" + options;
            case SESSION_INDEX_TABLE -> "CREATE TABLE IF NOT EXISTS " + SESSION_INDEX_TABLE + " (\n"
                    + "    tenant_id VARCHAR(128) NOT NULL,\n"
                    + "    user_id VARCHAR(128) NOT NULL,\n"
                    + "    session_id VARCHAR(128) NOT NULL,\n"
                    + "    title VARCHAR(512),\n"
                    + "    created_at BIGINT NOT NULL,\n"
                    + "    updated_at BIGINT NOT NULL,\n"
                    + "    archived_at BIGINT,\n"
                    + "    active_runs INT NOT NULL,\n"
                    + "    waiting_runs INT NOT NULL,\n"
                    + "    unknown_outcome_runs INT NOT NULL,\n"
                    + "    has_pending_work INT NOT NULL,\n"
                    + "    has_open_suspension INT NOT NULL,\n"
                    + "    parent_session_ids_json " + text + " NOT NULL,\n"
                    + "    cost_json " + text + " NOT NULL,\n"
                    + "    next_seq BIGINT NOT NULL,\n"
                    + "    PRIMARY KEY (tenant_id, user_id, session_id)\n"
                    + ")" + options;
            case SESSION_WAL_TABLE -> "CREATE TABLE IF NOT EXISTS " + SESSION_WAL_TABLE + " (\n"
                    + "    tenant_id VARCHAR(128) NOT NULL,\n"
                    + "    user_id VARCHAR(128) NOT NULL,\n"
                    + "    session_id VARCHAR(128) NOT NULL,\n"
                    + "    seq BIGINT NOT NULL,\n"
                    + "    line_json " + text + " NOT NULL,\n"
                    + "    PRIMARY KEY (tenant_id, user_id, session_id, seq),\n"
                    + "    CONSTRAINT fk_ja_session_wal_index FOREIGN KEY (tenant_id, user_id, session_id)\n"
                    + "        REFERENCES " + SESSION_INDEX_TABLE
                    + " (tenant_id, user_id, session_id) ON DELETE CASCADE\n"
                    + ")" + options;
            case SESSION_ATTACHMENT_TABLE -> "CREATE TABLE IF NOT EXISTS " + SESSION_ATTACHMENT_TABLE + " (\n"
                    + "    tenant_id VARCHAR(128) NOT NULL,\n"
                    + "    user_id VARCHAR(128) NOT NULL,\n"
                    + "    session_id VARCHAR(128) NOT NULL,\n"
                    + "    attachment_id VARCHAR(128) NOT NULL,\n"
                    + "    modality VARCHAR(32) NOT NULL,\n"
                    + "    mime_type VARCHAR(128) NOT NULL,\n"
                    + "    file_name VARCHAR(512),\n"
                    + "    size_bytes BIGINT NOT NULL,\n"
                    + "    sha256 VARCHAR(128) NOT NULL,\n"
                    + "    blob_ref VARCHAR(512),\n"
                    + "    payload_bytes " + binary + ",\n"
                    + "    created_at BIGINT NOT NULL,\n"
                    + "    PRIMARY KEY (tenant_id, user_id, session_id, attachment_id),\n"
                    + "    CONSTRAINT fk_ja_session_attachment_index FOREIGN KEY (tenant_id, user_id, session_id)\n"
                    + "        REFERENCES " + SESSION_INDEX_TABLE
                    + " (tenant_id, user_id, session_id) ON DELETE CASCADE,\n"
                    + "    CONSTRAINT chk_ja_session_attachment_payload CHECK "
                    + "(blob_ref IS NOT NULL OR payload_bytes IS NOT NULL)\n"
                    + ")" + options;
            // Intentionally omits a foreign key to ja_session_index so JdbcToolOutputStore can
            // operate standalone as well as alongside JdbcAgentStore (which purges rows in delete()).
            case TOOL_OUTPUT_TABLE -> "CREATE TABLE IF NOT EXISTS " + TOOL_OUTPUT_TABLE + " (\n"
                    + "    tenant_id VARCHAR(128) NOT NULL,\n"
                    + "    user_id VARCHAR(128) NOT NULL,\n"
                    + "    session_id VARCHAR(128) NOT NULL,\n"
                    + "    output_id VARCHAR(128) NOT NULL,\n"
                    + "    run_id VARCHAR(128) NOT NULL,\n"
                    + "    tool_call_id VARCHAR(128) NOT NULL,\n"
                    + "    tool_name VARCHAR(256) NOT NULL,\n"
                    + "    content " + text + " NOT NULL,\n"
                    + "    size_bytes BIGINT NOT NULL,\n"
                    + "    total_lines INT NOT NULL,\n"
                    + "    created_at BIGINT NOT NULL,\n"
                    + "    PRIMARY KEY (tenant_id, user_id, session_id, output_id)\n"
                    + ")" + options;
            default -> throw new IllegalArgumentException("Unknown schema table: " + table);
        };
    }

    /**
     * Estimates conservative worst-case MySQL 8.4 InnoDB {@code utf8mb4} index key lengths in bytes
     * across all primary keys and secondary indexes of the 5-table WAL schema.
     */
    static Map<String, Integer> mysqlIndexKeyByteLengths() {
        int idBytes = 128 * JdbcDialect.MYSQL_UTF8MB4_BYTES_PER_CHAR;
        Map<String, Integer> lengths = new LinkedHashMap<>();
        lengths.put(SCHEMA_META_TABLE + ".PK", 4);
        lengths.put(SESSION_INDEX_TABLE + ".PK", idBytes * 3);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_UPDATED, idBytes * 2 + 8);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_ARCHIVED, 8);
        lengths.put(SESSION_WAL_TABLE + ".PK", idBytes * 3 + 8);
        lengths.put(SESSION_ATTACHMENT_TABLE + ".PK", idBytes * 4);
        lengths.put(TOOL_OUTPUT_TABLE + ".PK", idBytes * 4);
        return Map.copyOf(lengths);
    }

    private static void verify(Connection connection, boolean requireVersionRow) throws SQLException {
        JdbcDialect dialect = JdbcDialect.detect(connection);
        for (String table : ALL_TABLES) {
            if (!tableExists(connection, dialect, table)) {
                throw new SessionStorageException("Missing required table: " + table, null);
            }
            verifyRequiredColumns(connection, dialect, table);
        }
        verifySchemaVersion(connection, requireVersionRow);
    }

    private static void rejectIncompatibleExistingTables(Connection connection, JdbcDialect dialect)
            throws SQLException {
        for (String table : ALL_TABLES) {
            if (tableExists(connection, dialect, table)) {
                verifyRequiredColumns(connection, dialect, table);
            }
        }
    }

    private static void verifyRequiredColumns(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        Set<String> present = readColumnNames(connection, dialect, table);
        for (String column : REQUIRED_COLUMNS.get(table)) {
            if (!present.contains(column)) {
                throw new SessionStorageException(
                        "Table " + table + " is missing required column: " + column, null);
            }
        }
    }

    private static void verifySchemaVersion(Connection connection, boolean requireVersionRow)
            throws SQLException {
        String sql = "SELECT schema_version FROM " + SCHEMA_META_TABLE + " ORDER BY schema_version";
        try (PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet rows = statement.executeQuery()) {
            boolean foundExpected = false;
            while (rows.next()) {
                int version = rows.getInt("schema_version");
                if (version != CURRENT_SCHEMA_VERSION) {
                    throw new SessionStorageException(
                            "Schema version mismatch in " + SCHEMA_META_TABLE
                                    + ": expected " + CURRENT_SCHEMA_VERSION
                                    + " but found " + version,
                            null);
                }
                foundExpected = true;
            }
            if (!foundExpected && requireVersionRow) {
                throw new SessionStorageException(
                        "Missing schema version row (" + CURRENT_SCHEMA_VERSION
                                + ") in " + SCHEMA_META_TABLE,
                        null);
            }
        }
    }

    private static void upsertSchemaVersion(Connection connection, long updatedAtMs)
            throws SQLException {
        String updateSql = "UPDATE " + SCHEMA_META_TABLE
                + " SET updated_at = ? WHERE schema_version = ?";
        try (PreparedStatement update = connection.prepareStatement(updateSql)) {
            update.setLong(1, updatedAtMs);
            update.setInt(2, CURRENT_SCHEMA_VERSION);
            if (update.executeUpdate() == 1) {
                return;
            }
        }
        String insertSql = "INSERT INTO " + SCHEMA_META_TABLE
                + " (schema_version, updated_at) VALUES (?, ?)";
        try (PreparedStatement insert = connection.prepareStatement(insertSql)) {
            insert.setInt(1, CURRENT_SCHEMA_VERSION);
            insert.setLong(2, updatedAtMs);
            insert.executeUpdate();
        } catch (SQLException error) {
            if (JdbcValues.isDuplicateKey(error)) {
                verifySchemaVersion(connection, true);
                return;
            }
            throw error;
        }
    }

    private static void createIndexIfMissing(
            Connection connection,
            JdbcDialect dialect,
            String table,
            String indexName,
            String columns) throws SQLException {
        if (dialect.supportsCreateIndexIfNotExists()) {
            execute(connection, "CREATE INDEX IF NOT EXISTS " + indexName
                    + " ON " + table + " (" + columns + ")");
            return;
        }
        if (!readIndexNames(connection, dialect, table).contains(indexName.toLowerCase(Locale.ROOT))) {
            execute(connection, "CREATE INDEX " + indexName
                    + " ON " + table + " (" + columns + ")");
        }
    }

    private static String seedVersionSql(JdbcDialect dialect) {
        return switch (dialect) {
            case H2 -> "MERGE INTO " + SCHEMA_META_TABLE
                    + " (schema_version, updated_at) KEY (schema_version) VALUES ("
                    + CURRENT_SCHEMA_VERSION + ", 0)";
            case POSTGRESQL -> "INSERT INTO " + SCHEMA_META_TABLE
                    + " (schema_version, updated_at) VALUES (" + CURRENT_SCHEMA_VERSION + ", 0) "
                    + "ON CONFLICT (schema_version) DO UPDATE SET updated_at = EXCLUDED.updated_at";
            case MYSQL -> "INSERT INTO " + SCHEMA_META_TABLE
                    + " (schema_version, updated_at) VALUES (" + CURRENT_SCHEMA_VERSION + ", 0) "
                    + "AS new_row ON DUPLICATE KEY UPDATE updated_at = new_row.updated_at";
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
    }

    private static boolean tableExists(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        return resolveTableName(connection, dialect, table) != null;
    }

    private static String resolveTableName(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        DatabaseMetaData meta = connection.getMetaData();
        String catalog = connection.getCatalog();
        String schema = connection.getSchema();
        List<String> candidates = dialect == JdbcDialect.H2
                ? List.of(table.toUpperCase(Locale.ROOT), table)
                : List.of(table, table.toUpperCase(Locale.ROOT));
        for (String candidate : candidates) {
            try (ResultSet tables = meta.getTables(catalog, schema, candidate, new String[] {"TABLE"})) {
                while (tables.next()) {
                    String found = tables.getString("TABLE_NAME");
                    if (found != null && found.equalsIgnoreCase(table)) {
                        return found;
                    }
                }
            }
        }
        return null;
    }

    private static Set<String> readColumnNames(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        String resolved = resolveTableName(connection, dialect, table);
        if (resolved == null) {
            return Set.of();
        }
        Set<String> columns = new HashSet<>();
        DatabaseMetaData meta = connection.getMetaData();
        try (ResultSet rows = meta.getColumns(connection.getCatalog(), connection.getSchema(), resolved, "%")) {
            while (rows.next()) {
                String name = rows.getString("COLUMN_NAME");
                if (name != null) {
                    columns.add(name.toLowerCase(Locale.ROOT));
                }
            }
        }
        return columns;
    }

    private static Set<String> readIndexNames(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        String resolved = resolveTableName(connection, dialect, table);
        if (resolved == null) {
            return Set.of();
        }
        Set<String> indexes = new HashSet<>();
        DatabaseMetaData meta = connection.getMetaData();
        try (ResultSet rows = meta.getIndexInfo(
                connection.getCatalog(), connection.getSchema(), resolved, false, false)) {
            while (rows.next()) {
                String name = rows.getString("INDEX_NAME");
                if (name != null) {
                    indexes.add(name.toLowerCase(Locale.ROOT));
                }
            }
        }
        return indexes;
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
