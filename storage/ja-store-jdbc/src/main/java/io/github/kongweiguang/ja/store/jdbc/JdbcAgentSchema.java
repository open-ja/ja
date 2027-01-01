/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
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
 * <p>Uses the shared component-keyed {@code ja_schema_meta (component, schema_version, updated_at)}
 * table ({@code component = 'agent-store'}, {@code schema_version = 2}) so {@code ja-store-jdbc}
 * and {@code ja-skills} coexist cleanly without duplicate metadata tables. All identity columns
 * use {@code VARCHAR(128)} and MySQL tables enforce {@code utf8mb4_0900_bin} {@code NO PAD}
 * binary collation so distinct Java identifiers never collide in SQL.
 *
 * @author kongweiguang
 */
public final class JdbcAgentSchema {
    /** Unified component-keyed schema version metadata table. */
    public static final String SCHEMA_META_TABLE = "ja_schema_meta";
    /** Component identifier stored in {@code ja_schema_meta} for the core session WAL store. */
    public static final String COMPONENT = "agent-store";
    /** Lightweight per-session index, header projection, and row-lock serialization table. */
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
    private static final String IDX_SESSION_INDEX_ALL_UPDATED = "idx_ja_session_index_all_updated";
    private static final String IDX_SESSION_INDEX_ARCHIVED = "idx_ja_session_index_archived";
    private static final String IDX_SESSION_INDEX_PENDING = "idx_ja_session_index_pending";
    private static final String IDX_SESSION_INDEX_SUSPENSION = "idx_ja_session_index_suspension";

    private static final long MIN_LARGE_COLUMN_BYTES = 10L * 1024L * 1024L;
    private static final String MYSQL_COLLATION_QUERY =
            "SELECT c.COLUMN_NAME, c.COLLATION_NAME, p.PAD_ATTRIBUTE "
                    + "FROM INFORMATION_SCHEMA.COLUMNS c "
                    + "LEFT JOIN INFORMATION_SCHEMA.COLLATIONS p ON p.COLLATION_NAME = c.COLLATION_NAME "
                    + "WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?";

    private static final List<String> ALL_TABLES = List.of(
            SCHEMA_META_TABLE,
            SESSION_INDEX_TABLE,
            SESSION_WAL_TABLE,
            SESSION_ATTACHMENT_TABLE,
            TOOL_OUTPUT_TABLE);

    private static final Map<String, TableSpec> TABLE_SPECS = Map.of(
            SCHEMA_META_TABLE, new TableSpec(
                    List.of("component"),
                    Set.of("component", "schema_version", "updated_at"),
                    Set.of(),
                    Set.of(),
                    Set.of("component")),
            SESSION_INDEX_TABLE, new TableSpec(
                    List.of("tenant_id", "user_id", "session_id"),
                    Set.of(
                            "tenant_id", "user_id", "session_id", "version",
                            "created_at", "updated_at",
                            "active_runs", "waiting_runs", "unknown_outcome_runs",
                            "has_pending_work", "has_open_suspension",
                            "metadata_json", "parent_session_ids_json", "cost_json", "next_seq"),
                    Set.of("metadata_json", "parent_session_ids_json", "cost_json"),
                    Set.of(),
                    Set.of("tenant_id", "user_id", "session_id")),
            SESSION_WAL_TABLE, new TableSpec(
                    List.of("tenant_id", "user_id", "session_id", "seq"),
                    Set.of("tenant_id", "user_id", "session_id", "seq", "line_json"),
                    Set.of("line_json"),
                    Set.of(),
                    Set.of("tenant_id", "user_id", "session_id")),
            SESSION_ATTACHMENT_TABLE, new TableSpec(
                    List.of("tenant_id", "user_id", "session_id", "attachment_id"),
                    Set.of(
                            "tenant_id", "user_id", "session_id", "attachment_id",
                            "modality", "mime_type", "size_bytes", "sha256", "created_at"),
                    Set.of(),
                    Set.of("payload_bytes"),
                    Set.of("tenant_id", "user_id", "session_id", "attachment_id")),
            TOOL_OUTPUT_TABLE, new TableSpec(
                    List.of("tenant_id", "user_id", "session_id", "output_id"),
                    Set.of(
                            "tenant_id", "user_id", "session_id", "output_id",
                            "run_id", "tool_call_id", "tool_name",
                            "content", "size_bytes", "total_lines", "created_at"),
                    Set.of("content"),
                    Set.of(),
                    Set.of("tenant_id", "user_id", "session_id", "output_id")));

    private static final List<String> SESSION_INDEX_ALL_COLUMNS = List.of(
            "tenant_id", "user_id", "session_id", "version", "tip_entry_id", "active_run_id",
            "title", "metadata_json", "created_at", "updated_at", "archived_at",
            "active_runs", "waiting_runs", "unknown_outcome_runs",
            "has_pending_work", "has_open_suspension",
            "parent_session_ids_json", "cost_json", "next_seq");

    private static final Map<String, List<String>> REQUIRED_COLUMNS = Map.of(
            SCHEMA_META_TABLE, List.of("component", "schema_version", "updated_at"),
            SESSION_INDEX_TABLE, SESSION_INDEX_ALL_COLUMNS,
            SESSION_WAL_TABLE, List.of("tenant_id", "user_id", "session_id", "seq", "line_json"),
            SESSION_ATTACHMENT_TABLE, List.of(
                    "tenant_id", "user_id", "session_id", "attachment_id",
                    "modality", "mime_type", "file_name", "size_bytes",
                    "sha256", "blob_ref", "payload_bytes", "created_at"),
            TOOL_OUTPUT_TABLE, List.of(
                    "tenant_id", "user_id", "session_id", "output_id",
                    "run_id", "tool_call_id", "tool_name",
                    "content", "size_bytes", "total_lines", "created_at"));

    private static final List<IndexSpec> INDEX_SPECS = List.of(
            new IndexSpec(IDX_SESSION_INDEX_UPDATED, "tenant_id, user_id, updated_at, session_id"),
            new IndexSpec(IDX_SESSION_INDEX_ALL_UPDATED, "updated_at, tenant_id, user_id, session_id"),
            new IndexSpec(IDX_SESSION_INDEX_ARCHIVED, "archived_at"),
            new IndexSpec(IDX_SESSION_INDEX_PENDING, "has_pending_work"),
            new IndexSpec(IDX_SESSION_INDEX_SUSPENSION, "has_open_suspension"));

    private JdbcAgentSchema() {
    }

    /** Returns the immutable list of all 5 Ja 1.0 WAL schema table names in FK-safe order. */
    static List<String> allTables() {
        return ALL_TABLES;
    }

    /**
     * Installs the 5-table Ja 1.0 WAL schema idempotently and verifies table layout, primary keys,
     * large-object column capacities, MySQL {@code utf8mb4_0900_bin} {@code NO PAD} collation, and
     * {@code ja_schema_meta (component='agent-store', schema_version=2)}.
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
            for (IndexSpec index : INDEX_SPECS) {
                createIndexIfMissing(connection, dialect, SESSION_INDEX_TABLE, index.name(), index.columns());
            }
            verify(connection, false);
            upsertSchemaVersion(connection, System.currentTimeMillis());
            return null;
        });
    }

    /**
     * Verifies all 5 WAL tables, required columns, primary keys, LOB capacities, MySQL binary
     * collation, and {@code ja_schema_meta} version row for {@code component = 'agent-store'}.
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
     * secondary indexes, and an idempotent {@code ja_schema_meta} seed for {@code agent-store}.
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
        for (IndexSpec index : INDEX_SPECS) {
            script.append(indexPrefix).append(index.name())
                    .append(" ON ").append(SESSION_INDEX_TABLE)
                    .append(" (").append(index.columns()).append(");\n");
        }
        script.append('\n').append(seedVersionSql(dialect)).append(";\n");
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
                    + "    component VARCHAR(64) NOT NULL,\n"
                    + "    schema_version INT NOT NULL,\n"
                    + "    updated_at BIGINT NOT NULL,\n"
                    + "    PRIMARY KEY (component)\n"
                    + ")" + options;
            case SESSION_INDEX_TABLE -> "CREATE TABLE IF NOT EXISTS " + SESSION_INDEX_TABLE + " (\n"
                    + "    tenant_id VARCHAR(128) NOT NULL,\n"
                    + "    user_id VARCHAR(128) NOT NULL,\n"
                    + "    session_id VARCHAR(128) NOT NULL,\n"
                    + "    version BIGINT NOT NULL,\n"
                    + "    tip_entry_id VARCHAR(128),\n"
                    + "    active_run_id VARCHAR(128),\n"
                    + "    title VARCHAR(512),\n"
                    + "    metadata_json " + text + " NOT NULL,\n"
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
        lengths.put(SCHEMA_META_TABLE + ".PK", 64 * JdbcDialect.MYSQL_UTF8MB4_BYTES_PER_CHAR);
        lengths.put(SESSION_INDEX_TABLE + ".PK", idBytes * 3);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_UPDATED, idBytes * 3 + 8);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_ALL_UPDATED, idBytes * 3 + 8);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_ARCHIVED, 8);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_PENDING, 4);
        lengths.put(SESSION_INDEX_TABLE + "." + IDX_SESSION_INDEX_SUSPENSION, 4);
        lengths.put(SESSION_WAL_TABLE + ".PK", idBytes * 3 + 8);
        lengths.put(SESSION_ATTACHMENT_TABLE + ".PK", idBytes * 4);
        lengths.put(TOOL_OUTPUT_TABLE + ".PK", idBytes * 4);
        return Map.copyOf(lengths);
    }

    private static void verify(Connection connection, boolean requireVersionRow) throws SQLException {
        JdbcDialect dialect = JdbcDialect.detect(connection);
        for (String table : ALL_TABLES) {
            TableRef ref = resolveTable(connection, dialect, table);
            if (ref == null) {
                throw new SessionStorageException("Missing required table: " + table, null);
            }
            verifyTableStructure(connection, dialect, table, ref);
        }
        verifySchemaVersion(connection, requireVersionRow);
    }

    private static void rejectIncompatibleExistingTables(Connection connection, JdbcDialect dialect)
            throws SQLException {
        for (String table : ALL_TABLES) {
            TableRef ref = resolveTable(connection, dialect, table);
            if (ref != null) {
                verifyTableStructure(connection, dialect, table, ref);
            }
        }
    }

    private static void verifyTableStructure(
            Connection connection, JdbcDialect dialect, String table, TableRef ref) throws SQLException {
        TableSpec spec = TABLE_SPECS.get(table);
        Map<String, ColumnInfo> present = readColumns(connection, ref);
        for (String column : REQUIRED_COLUMNS.get(table)) {
            ColumnInfo info = present.get(column);
            if (info == null) {
                throw new SessionStorageException(
                        "Table " + table + " is missing required column: " + column, null);
            }
            if (spec.notNullColumns().contains(column) && info.nullable()) {
                throw new SessionStorageException(
                        "Column " + table + "." + column + " must be NOT NULL", null);
            }
            if (spec.largeTextColumns().contains(column)) {
                verifyLargeColumn(table, column, info, dialect, false);
            } else if (spec.largeBinaryColumns().contains(column)) {
                verifyLargeColumn(table, column, info, dialect, true);
            }
        }
        verifyPrimaryKey(connection, table, ref, spec.primaryKey());
        if (dialect == JdbcDialect.MYSQL) {
            verifyMysqlIdentityCollation(connection, table, ref, spec.identityColumns());
        }
    }

    private static void verifyLargeColumn(
            String table, String column, ColumnInfo info, JdbcDialect dialect, boolean binary) {
        String normalizedType = info.typeName() == null ? "" : info.typeName().toLowerCase(Locale.ROOT);
        boolean expectedType = switch (dialect) {
            case H2 -> binary
                    ? normalizedType.contains("blob") || normalizedType.contains("binary large object")
                    : normalizedType.contains("clob") || normalizedType.contains("character large object")
                            || normalizedType.equals("text");
            case POSTGRESQL -> binary
                    ? normalizedType.equals("bytea")
                    : normalizedType.equals("text");
            case MYSQL -> binary
                    ? normalizedType.equals("longblob")
                    : normalizedType.equals("longtext");
            default -> false;
        };
        boolean sufficientSize = info.size() >= MIN_LARGE_COLUMN_BYTES || info.size() <= 0L;
        if (!expectedType || !sufficientSize) {
            throw new SessionStorageException(
                    "Invalid large column type on " + table + "." + column
                            + ": found " + info.typeName() + "(" + info.size() + ")",
                    null);
        }
    }

    private static void verifyPrimaryKey(
            Connection connection, String table, TableRef ref, List<String> expectedPk)
            throws SQLException {
        List<PrimaryKeyColumn> found = new ArrayList<>();
        try (ResultSet rows = connection.getMetaData().getPrimaryKeys(
                ref.catalog(), ref.schema(), ref.table())) {
            while (rows.next()) {
                String col = rows.getString("COLUMN_NAME");
                if (col != null && isExactTableIdentity(rows, ref)) {
                    found.add(new PrimaryKeyColumn(rows.getShort("KEY_SEQ"), col.toLowerCase(Locale.ROOT)));
                }
            }
        }
        List<String> actual = found.stream()
                .sorted(Comparator.comparingInt(PrimaryKeyColumn::position))
                .map(PrimaryKeyColumn::column)
                .toList();
        if (!actual.equals(expectedPk)) {
            throw new SessionStorageException(
                    "Invalid primary key on " + table + ": expected " + expectedPk + " but found " + actual,
                    null);
        }
    }

    private static void verifyMysqlIdentityCollation(
            Connection connection, String table, TableRef ref, Set<String> identityColumns)
            throws SQLException {
        String schema = ref.schema() != null && !ref.schema().isBlank()
                ? ref.schema()
                : ref.catalog() != null && !ref.catalog().isBlank()
                        ? ref.catalog()
                        : connection.getCatalog();
        Map<String, CollationRecord> collations = new LinkedHashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(MYSQL_COLLATION_QUERY)) {
            statement.setString(1, schema);
            statement.setString(2, ref.table());
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    String column = rows.getString("COLUMN_NAME");
                    if (column != null) {
                        collations.put(
                                column.toLowerCase(Locale.ROOT),
                                new CollationRecord(
                                        rows.getString("COLLATION_NAME"), rows.getString("PAD_ATTRIBUTE")));
                    }
                }
            }
        }
        for (String column : identityColumns) {
            CollationRecord record = collations.get(column);
            boolean valid = record != null
                    && record.collationName() != null
                    && "utf8mb4_0900_bin".equalsIgnoreCase(record.collationName())
                    && record.padAttribute() != null
                    && "NO PAD".equalsIgnoreCase(record.padAttribute().trim());
            if (!valid) {
                throw new SessionStorageException(
                        "Invalid MySQL identity collation on " + table + "." + column
                                + ": expected utf8mb4_0900_bin (NO PAD) but found "
                                + (record == null ? null : record.collationName()),
                        null);
            }
        }
    }

    private static void verifySchemaVersion(Connection connection, boolean requireVersionRow)
            throws SQLException {
        String sql = "SELECT schema_version FROM " + SCHEMA_META_TABLE + " WHERE component = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, COMPONENT);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    if (requireVersionRow) {
                        throw new SessionStorageException(
                                "Missing schema version row (" + COMPONENT + "=" + CURRENT_SCHEMA_VERSION
                                        + ") in " + SCHEMA_META_TABLE,
                                null);
                    }
                    return;
                }
                int version = rows.getInt("schema_version");
                if (version != CURRENT_SCHEMA_VERSION) {
                    throw new SessionStorageException(
                            "Schema version mismatch in " + SCHEMA_META_TABLE
                                    + " for component '" + COMPONENT
                                    + "': expected " + CURRENT_SCHEMA_VERSION
                                    + " but found " + version,
                            null);
                }
            }
        }
    }

    private static void upsertSchemaVersion(Connection connection, long updatedAtMs)
            throws SQLException {
        String updateSql = "UPDATE " + SCHEMA_META_TABLE
                + " SET schema_version = ?, updated_at = ? WHERE component = ?";
        try (PreparedStatement update = connection.prepareStatement(updateSql)) {
            update.setInt(1, CURRENT_SCHEMA_VERSION);
            update.setLong(2, updatedAtMs);
            update.setString(3, COMPONENT);
            if (update.executeUpdate() == 1) {
                return;
            }
        }
        String insertSql = "INSERT INTO " + SCHEMA_META_TABLE
                + " (component, schema_version, updated_at) VALUES (?, ?, ?)";
        try (PreparedStatement insert = connection.prepareStatement(insertSql)) {
            insert.setString(1, COMPONENT);
            insert.setInt(2, CURRENT_SCHEMA_VERSION);
            insert.setLong(3, updatedAtMs);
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
        TableRef ref = resolveTable(connection, dialect, table);
        if (ref != null && !readIndexNames(connection, ref).contains(indexName.toLowerCase(Locale.ROOT))) {
            execute(connection, "CREATE INDEX " + indexName
                    + " ON " + table + " (" + columns + ")");
        }
    }

    private static String seedVersionSql(JdbcDialect dialect) {
        return switch (dialect) {
            case H2 -> "MERGE INTO " + SCHEMA_META_TABLE
                    + " (component, schema_version, updated_at) KEY (component) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0)";
            case POSTGRESQL -> "INSERT INTO " + SCHEMA_META_TABLE
                    + " (component, schema_version, updated_at) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0) "
                    + "ON CONFLICT (component) DO UPDATE SET "
                    + "schema_version = EXCLUDED.schema_version, updated_at = EXCLUDED.updated_at";
            case MYSQL -> "INSERT INTO " + SCHEMA_META_TABLE
                    + " (component, schema_version, updated_at) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0) "
                    + "AS new_row ON DUPLICATE KEY UPDATE "
                    + "schema_version = new_row.schema_version, updated_at = new_row.updated_at";
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
    }

    private static boolean tableExists(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        return resolveTable(connection, dialect, table) != null;
    }

    private static TableRef resolveTable(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        DatabaseMetaData meta = connection.getMetaData();
        String catalog = connection.getCatalog();
        String schema = connection.getSchema();
        List<String> candidates = dialect == JdbcDialect.H2
                ? List.of(table.toUpperCase(Locale.ROOT), table)
                : List.of(table, table.toUpperCase(Locale.ROOT));
        String schemaPattern = schema == null ? null : escapePattern(schema, meta);
        for (String candidate : candidates) {
            try (ResultSet tables = meta.getTables(
                    catalog, schemaPattern, escapePattern(candidate, meta), new String[] {"TABLE"})) {
                while (tables.next()) {
                    String found = tables.getString("TABLE_NAME");
                    if (found != null && found.equalsIgnoreCase(table)) {
                        return new TableRef(
                                tables.getString("TABLE_CAT"), tables.getString("TABLE_SCHEM"), found);
                    }
                }
            }
        }
        return null;
    }

    private static Map<String, ColumnInfo> readColumns(Connection connection, TableRef ref)
            throws SQLException {
        Map<String, ColumnInfo> columns = new LinkedHashMap<>();
        DatabaseMetaData meta = connection.getMetaData();
        String schemaPattern = ref.schema() == null ? null : escapePattern(ref.schema(), meta);
        try (ResultSet rows = meta.getColumns(
                ref.catalog(), schemaPattern, escapePattern(ref.table(), meta), "%")) {
            while (rows.next()) {
                String name = rows.getString("COLUMN_NAME");
                if (name != null && isExactTableIdentity(rows, ref)) {
                    columns.putIfAbsent(
                            name.toLowerCase(Locale.ROOT),
                            new ColumnInfo(
                                    rows.getString("TYPE_NAME"),
                                    rows.getLong("COLUMN_SIZE"),
                                    rows.getInt("NULLABLE") == DatabaseMetaData.columnNullable));
                }
            }
        }
        return columns;
    }

    private static Set<String> readIndexNames(Connection connection, TableRef ref) throws SQLException {
        java.util.HashSet<String> indexes = new java.util.HashSet<>();
        DatabaseMetaData meta = connection.getMetaData();
        try (ResultSet rows = meta.getIndexInfo(
                ref.catalog(), ref.schema(), ref.table(), false, false)) {
            while (rows.next()) {
                String name = rows.getString("INDEX_NAME");
                if (name != null && isExactTableIdentity(rows, ref)) {
                    indexes.add(name.toLowerCase(Locale.ROOT));
                }
            }
        }
        return indexes;
    }

    private static String escapePattern(String identifier, DatabaseMetaData metadata) throws SQLException {
        String escape = metadata.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) {
            escape = "\\";
        }
        StringBuilder escaped = new StringBuilder(identifier.length() + 4);
        for (int index = 0; index < identifier.length(); index++) {
            char ch = identifier.charAt(index);
            if (ch == '_' || ch == '%' || escape.indexOf(ch) >= 0) {
                escaped.append(escape);
            }
            escaped.append(ch);
        }
        return escaped.toString();
    }

    private static boolean isExactTableIdentity(ResultSet rows, TableRef expected) throws SQLException {
        return exactId(rows.getString("TABLE_CAT"), expected.catalog())
                && exactId(rows.getString("TABLE_SCHEM"), expected.schema())
                && exactId(rows.getString("TABLE_NAME"), expected.table());
    }

    private static boolean exactId(String actual, String expected) {
        return Objects.equals(actual == null ? "" : actual, expected == null ? "" : expected);
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private record IndexSpec(String name, String columns) {
    }

    private record TableSpec(
            List<String> primaryKey,
            Set<String> notNullColumns,
            Set<String> largeTextColumns,
            Set<String> largeBinaryColumns,
            Set<String> identityColumns) {
    }

    private record ColumnInfo(String typeName, long size, boolean nullable) {
    }

    private record PrimaryKeyColumn(short position, String column) {
    }

    private record CollationRecord(String collationName, String padAttribute) {
    }

    private record TableRef(String catalog, String schema, String table) {
    }
}
