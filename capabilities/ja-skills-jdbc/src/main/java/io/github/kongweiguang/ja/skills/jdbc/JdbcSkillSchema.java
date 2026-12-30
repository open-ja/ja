/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.skills.jdbc;

import io.github.kongweiguang.ja.skills.SkillSourceException;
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
import javax.sql.DataSource;

/**
 * Idempotent installer, verifier, DDL generator, and shared JDBC helpers for the independent
 * {@code ja_skill} schema and its {@code ja_schema_version} row.
 *
 * <p>Declarative {@link TableSpec} metadata drives both live installation and
 * {@link #ddlScript(Dialect)} from a single source of truth so no hand-duplicated DDL can drift.
 * Standard ANSI SQL is used for H2 and PostgreSQL while MySQL 8+ explicitly declares
 * {@code LONGTEXT} and {@code utf8mb4_0900_bin} {@code NO PAD} collation so distinct tenant,
 * namespace, skill, and component identifiers never collapse under case-insensitive or
 * {@code PAD SPACE} comparisons, keeping this module completely independent of
 * {@code ja-store-jdbc}.
 *
 * @author kongweiguang
 */
public final class JdbcSkillSchema {
    /** Shared component schema version tracking table. */
    public static final String SCHEMA_VERSION_TABLE = "ja_schema_version";
    /** Component identifier recorded in {@code ja_schema_version} for JDBC skills. */
    public static final String COMPONENT = "agent-skills";
    /** Current schema version expected and installed by this release. */
    public static final int CURRENT_SCHEMA_VERSION = 1;
    /** Table name storing tenant- and namespace-partitioned skills. */
    public static final String TABLE_NAME = "ja_skill";

    /**
     * Supported relational dialects for generated {@code ja_skill} and {@code ja_schema_version}
     * DDL scripts.
     *
     * @author kongweiguang
     */
    public enum Dialect {
        /** H2 embedded database. */
        H2,
        /** PostgreSQL server. */
        POSTGRESQL,
        /** MySQL 8+ server. */
        MYSQL
    }

    /** Minimum physical character capacity (10 MiB) accepted for {@code ja_skill.body}. */
    private static final long MIN_LARGE_COLUMN_SIZE = 10L * 1024L * 1024L;
    private static final String[] TABLE_TYPES = {"TABLE"};
    private static final String MYSQL_TABLE_OPTIONS =
            "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin";

    private static final int COMPONENT_WIDTH = 64;
    private static final int TENANT_ID_WIDTH = 128;
    private static final int NAMESPACE_WIDTH = 128;
    private static final int NAME_WIDTH = 64;
    private static final int DESCRIPTION_WIDTH = 1024;

    private static final TableSpec SCHEMA_VERSION_SPEC = new TableSpec(
            SCHEMA_VERSION_TABLE,
            List.of(
                    new ColumnSpec("component", ColumnKind.VARCHAR, COMPONENT_WIDTH, false),
                    new ColumnSpec("schema_version", ColumnKind.INT, 0, false),
                    new ColumnSpec("installed_at_ms", ColumnKind.BIGINT, 0, false)),
            List.of("component"),
            List.of("component"),
            MYSQL_TABLE_OPTIONS);

    private static final TableSpec SKILL_SPEC = new TableSpec(
            TABLE_NAME,
            List.of(
                    new ColumnSpec("tenant_id", ColumnKind.VARCHAR, TENANT_ID_WIDTH, false),
                    new ColumnSpec("namespace", ColumnKind.VARCHAR, NAMESPACE_WIDTH, false),
                    new ColumnSpec("name", ColumnKind.VARCHAR, NAME_WIDTH, false),
                    new ColumnSpec("description", ColumnKind.VARCHAR, DESCRIPTION_WIDTH, false),
                    new ColumnSpec("body", ColumnKind.LONG_TEXT, 0, false),
                    new ColumnSpec("disable_model_invocation", ColumnKind.BOOLEAN_DEFAULT_FALSE, 0, false),
                    new ColumnSpec("updated_at_ms", ColumnKind.BIGINT, 0, false)),
            List.of("tenant_id", "namespace", "name"),
            List.of("tenant_id", "namespace", "name"),
            MYSQL_TABLE_OPTIONS);

    private static final List<TableSpec> TABLES = List.of(SCHEMA_VERSION_SPEC, SKILL_SPEC);
    private static final Map<String, TableSpec> TABLES_BY_NAME = indexTables(TABLES);

    private static final String MYSQL_COLLATION_QUERY =
            "SELECT c.COLUMN_NAME, c.COLLATION_NAME, p.PAD_ATTRIBUTE "
                    + "FROM INFORMATION_SCHEMA.COLUMNS c "
                    + "LEFT JOIN INFORMATION_SCHEMA.COLLATIONS p "
                    + "ON p.COLLATION_NAME = c.COLLATION_NAME "
                    + "WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?";

    /** Utility class; not intended for instantiation. */
    private JdbcSkillSchema() {
    }

    /**
     * Installs {@code ja_schema_version} and {@code ja_skill} idempotently, verifies columns,
     * primary keys, and MySQL {@code utf8mb4_0900_bin} {@code NO PAD} identity collations, and
     * records {@code component='agent-skills'} at version {@value #CURRENT_SCHEMA_VERSION}.
     *
     * <p>Validation executes before recording the version row so on databases like MySQL where DDL
     * commits implicitly, an incompatible table can never be stamped as installed.
     *
     * @param dataSource target JDBC data source
     * @throws SkillSourceException if schema installation, version check, or verification fails
     */
    public static void install(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                Dialect dialect = dialectFromProductName(
                        connection.getMetaData().getDatabaseProductName());
                rejectMismatchedSchemaVersion(connection, dialect);
                try (Statement statement = connection.createStatement()) {
                    for (TableSpec table : TABLES) {
                        statement.execute(createTableSql(dialect, table.name()));
                    }
                }
                verifySchema(connection, dialect, false);
                upsertSchemaVersion(connection, System.currentTimeMillis());
                connection.commit();
            } catch (SQLException | RuntimeException error) {
                rollbackQuietly(connection, error);
                throw error;
            } finally {
                restoreAutoCommitQuietly(connection, originalAutoCommit);
            }
        } catch (SQLException error) {
            throw storageException("install ja_skill schema", error);
        }
    }

    /**
     * Verifies that {@code ja_schema_version} and {@code ja_skill} match the expected layout,
     * MySQL {@code utf8mb4_0900_bin} {@code NO PAD} identity collations, and exact
     * {@code component='agent-skills'} schema version {@value #CURRENT_SCHEMA_VERSION}.
     *
     * @param dataSource target JDBC data source
     * @return {@code true} when both tables and the version row match this release
     * @throws SkillSourceException when any table, constraint, collation, or version row fails
     */
    public static boolean verify(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        try (Connection connection = dataSource.getConnection()) {
            Dialect dialect = dialectFromProductName(
                    connection.getMetaData().getDatabaseProductName());
            verifySchema(connection, dialect, true);
            return true;
        } catch (SQLException error) {
            throw storageException("verify ja_skill schema", error);
        }
    }

    /**
     * Renders a complete, deterministic DDL script for {@code dialect} directly from the same
     * declarative {@link TableSpec} metadata used by {@link #install(DataSource)}.
     *
     * <p>Emits {@code CREATE TABLE IF NOT EXISTS} statements for {@code ja_schema_version} and
     * {@code ja_skill} followed by an idempotent version seed statement for
     * {@code component='agent-skills'}.
     *
     * @param dialect target relational dialect
     * @return complete SQL script with LF newlines
     */
    public static String ddlScript(Dialect dialect) {
        Objects.requireNonNull(dialect, "dialect");
        StringBuilder script = new StringBuilder(1024);
        script.append("-- Ja 1.0 Agent Skills DDL (").append(dialect.name()).append(")\n");
        script.append("-- Component: ").append(COMPONENT)
                .append(", schema_version: ").append(CURRENT_SCHEMA_VERSION).append("\n\n");
        for (TableSpec table : TABLES) {
            String createSql = createTableSql(dialect, table.name());
            script.append(stripTrailingNewline(createSql)).append(";\n\n");
        }
        script.append("-- Replace installed_at_ms (0) with deployment epoch millis if desired.\n");
        script.append(schemaVersionSeedSql(dialect)).append('\n');
        return script.toString();
    }

    /**
     * Selects the {@code CREATE TABLE IF NOT EXISTS ja_skill} DDL for the given database product.
     *
     * <p>MySQL 8+ uses {@code LONGTEXT} and explicit {@code ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
     * COLLATE=utf8mb4_0900_bin} so every identity column inherits {@code NO PAD} binary collation.
     */
    static String createTableSql(String productName) {
        return createTableSql(dialectFromProductName(productName), TABLE_NAME);
    }

    /** Generates one {@code CREATE TABLE IF NOT EXISTS} statement from declarative specs. */
    static String createTableSql(Dialect dialect, String tableName) {
        Objects.requireNonNull(dialect, "dialect");
        TableSpec spec = TABLES_BY_NAME.get(tableName);
        if (spec == null) {
            throw new IllegalArgumentException("Unknown skill schema table: " + tableName);
        }
        StringBuilder sql = new StringBuilder(384);
        sql.append("CREATE TABLE IF NOT EXISTS ").append(spec.name()).append(" (\n");
        List<String> items = new ArrayList<>(spec.columns().size() + 1);
        for (ColumnSpec column : spec.columns()) {
            items.add("    " + column.ddl(dialect));
        }
        items.add("    PRIMARY KEY (" + String.join(", ", spec.primaryKey()) + ")");
        sql.append(String.join(",\n", items)).append("\n)");
        if (dialect == Dialect.MYSQL) {
            sql.append(' ').append(spec.mysqlTableOptions());
        }
        sql.append('\n');
        return sql.toString();
    }

    /** Maps a JDBC database product name to a supported {@link Dialect}, failing fast if unsupported. */
    static Dialect dialectFromProductName(String productName) {
        String normalized = productName == null ? "" : productName.toLowerCase(Locale.ROOT);
        if (normalized.contains("h2")) {
            return Dialect.H2;
        }
        if (normalized.contains("postgres")) {
            return Dialect.POSTGRESQL;
        }
        if (normalized.contains("mysql")) {
            return Dialect.MYSQL;
        }
        throw new SkillSourceException("Unsupported JDBC database product: " + productName);
    }

    /** Returns whether the JDBC database product name identifies MySQL 8+. */
    static boolean isMysql(String productName) {
        String normalized = productName == null ? "" : productName.toLowerCase(Locale.ROOT);
        return normalized.contains("mysql");
    }

    /**
     * Accepts only the exact MySQL 8 binary identity collation with explicit {@code NO PAD}
     * semantics so trailing-space or linguistic equivalence never collapses distinct keys.
     */
    static boolean isNoPadIdentityCollation(String collationName, String padAttribute) {
        return collationName != null
                && "utf8mb4_0900_bin".equals(collationName.toLowerCase(Locale.ROOT))
                && padAttribute != null
                && "NO PAD".equalsIgnoreCase(padAttribute.trim());
    }

    /** Produces the dialect-specific idempotent seed upsert for {@code ja_schema_version}. */
    private static String schemaVersionSeedSql(Dialect dialect) {
        return switch (dialect) {
            case H2 -> "MERGE INTO " + SCHEMA_VERSION_TABLE
                    + " (component, schema_version, installed_at_ms) KEY (component) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0);";
            case POSTGRESQL -> "INSERT INTO " + SCHEMA_VERSION_TABLE
                    + " (component, schema_version, installed_at_ms) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0)"
                    + " ON CONFLICT (component) DO UPDATE SET"
                    + " schema_version = EXCLUDED.schema_version,"
                    + " installed_at_ms = EXCLUDED.installed_at_ms;";
            case MYSQL -> "INSERT INTO " + SCHEMA_VERSION_TABLE
                    + " (component, schema_version, installed_at_ms) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0) AS new_row"
                    + " ON DUPLICATE KEY UPDATE"
                    + " schema_version = new_row.schema_version,"
                    + " installed_at_ms = new_row.installed_at_ms;";
            default -> throw new IllegalStateException("Unexpected skill schema dialect: " + dialect);
        };
    }

    /** Verifies every declared table, required columns, large-text types, PK order, collation, and version. */
    private static void verifySchema(
            Connection connection, Dialect dialect, boolean requireVersionRow)
            throws SQLException {
        boolean mysql = dialect == Dialect.MYSQL;
        for (TableSpec spec : TABLES) {
            TableRef tableRef = resolveTable(connection, spec.name(), dialect);
            verifyColumns(connection, tableRef, spec, dialect);
            verifyPrimaryKey(connection, tableRef, spec);
            if (mysql) {
                verifyMysqlExactIdentityCollation(connection, tableRef, spec);
            }
        }
        verifySchemaVersionRow(connection, requireVersionRow);
    }

    /** Fails fast before DDL if an already-installed {@code ja_schema_version} row diverges. */
    private static void rejectMismatchedSchemaVersion(Connection connection, Dialect dialect)
            throws SQLException {
        TableRef existing = findTable(connection, SCHEMA_VERSION_TABLE, dialect);
        if (existing == null) {
            return;
        }
        verifyColumns(connection, existing, SCHEMA_VERSION_SPEC, dialect);
        verifyPrimaryKey(connection, existing, SCHEMA_VERSION_SPEC);
        if (dialect == Dialect.MYSQL) {
            verifyMysqlExactIdentityCollation(connection, existing, SCHEMA_VERSION_SPEC);
        }
        verifySchemaVersionRow(connection, false);
    }

    /** Checks {@code component='agent-skills'} against {@link #CURRENT_SCHEMA_VERSION}. */
    private static void verifySchemaVersionRow(Connection connection, boolean requireVersionRow)
            throws SQLException {
        String sql = "SELECT schema_version FROM " + SCHEMA_VERSION_TABLE
                + " WHERE component = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, COMPONENT);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    if (requireVersionRow) {
                        throw new SkillSourceException(
                                "Missing schema version row in " + SCHEMA_VERSION_TABLE
                                        + " for component '" + COMPONENT + "'");
                    }
                    return;
                }
                int version = rows.getInt("schema_version");
                if (version != CURRENT_SCHEMA_VERSION) {
                    throw new SkillSourceException(
                            "Schema version mismatch for component '" + COMPONENT
                                    + "': expected " + CURRENT_SCHEMA_VERSION
                                    + " but found " + version);
                }
            }
        }
    }

    /**
     * Portably upserts {@code ('agent-skills', CURRENT_SCHEMA_VERSION, installedAtMs)} using
     * update-then-insert so H2, PostgreSQL, MySQL, and other JDBC databases behave identically.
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
            if (JdbcSkillWriter.isUniqueViolation(error)) {
                verifySchemaVersionRow(connection, true);
                return;
            }
            throw error;
        }
    }

    /** Resolves a required physical table within the connection's active namespace. */
    private static TableRef resolveTable(Connection connection, String tableName, Dialect dialect)
            throws SQLException {
        TableRef ref = findTable(connection, tableName, dialect);
        if (ref == null) {
            String expectedName = storedIdentifier(connection.getMetaData(), tableName);
            throw new SkillSourceException(
                    "Missing required table " + expectedName + " in active schema");
        }
        return ref;
    }

    /**
     * Probes for a physical table strictly within the connection's active catalog/schema using
     * scoped {@link DatabaseMetaData#getTables}, returning {@code null} when absent.
     */
    private static TableRef findTable(Connection connection, String tableName, Dialect dialect)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String currentCatalog = connection.getCatalog();
        String currentSchema = connection.getSchema();
        boolean catalogPresent = hasText(currentCatalog);
        boolean schemaPresent = hasText(currentSchema);
        boolean mysql = dialect == Dialect.MYSQL;
        if (!mysql && !schemaPresent) {
            throw new SkillSourceException(
                    "Cannot resolve table " + tableName
                            + ": JDBC connection reports no active schema");
        }
        if (mysql && !schemaPresent && !catalogPresent) {
            throw new SkillSourceException(
                    "Cannot resolve table " + tableName
                            + ": JDBC connection reports no active database namespace");
        }
        String expectedName = storedIdentifier(metadata, tableName);
        String tablePattern = escapePattern(expectedName, metadata);
        String catalogArg;
        String schemaPatternArg;
        if (mysql) {
            if (catalogPresent) {
                catalogArg = currentCatalog;
                schemaPatternArg = null;
            } else {
                catalogArg = null;
                schemaPatternArg = hasText(currentSchema)
                        ? escapePattern(currentSchema, metadata)
                        : null;
            }
        } else {
            catalogArg = catalogPresent ? currentCatalog : null;
            schemaPatternArg = escapePattern(currentSchema, metadata);
        }
        Map<TableRef, TableRef> matches = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getTables(
                catalogArg, schemaPatternArg, tablePattern, TABLE_TYPES)) {
            while (rows.next()) {
                String candidate = rows.getString("TABLE_NAME");
                if (candidate == null || !candidate.equals(expectedName)) {
                    continue;
                }
                TableRef ref = new TableRef(
                        rows.getString("TABLE_CAT"), rows.getString("TABLE_SCHEM"), candidate);
                if (inCurrentNamespace(ref, currentCatalog, currentSchema, mysql)) {
                    matches.putIfAbsent(ref, ref);
                }
            }
        }
        if (matches.isEmpty()) {
            return null;
        }
        if (matches.size() > 1) {
            throw new SkillSourceException(
                    "Ambiguous table in current schema: " + tableName + " matches " + matches.keySet());
        }
        return matches.values().iterator().next();
    }

    /** Ensures every required column exists, enforces {@code NOT NULL}, and validates large-text capacity. */
    private static void verifyColumns(
            Connection connection, TableRef tableRef, TableSpec spec, Dialect dialect)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String schemaPattern = tableRef.schema() == null
                ? null
                : escapePattern(tableRef.schema(), metadata);
        String pattern = escapePattern(tableRef.table(), metadata);
        Map<String, ColumnInfo> actualByColumn = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getColumns(
                tableRef.catalog(), schemaPattern, pattern, null)) {
            while (rows.next()) {
                if (!isExactTableIdentity(rows, "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", tableRef)) {
                    continue;
                }
                String columnName = rows.getString("COLUMN_NAME");
                if (columnName != null) {
                    actualByColumn.putIfAbsent(
                            normalize(columnName),
                            new ColumnInfo(
                                    rows.getString("TYPE_NAME"),
                                    rows.getLong("COLUMN_SIZE"),
                                    rows.getInt("NULLABLE") == DatabaseMetaData.columnNullable));
                }
            }
        }
        for (ColumnSpec required : spec.columns()) {
            ColumnInfo info = actualByColumn.get(required.name());
            if (info == null) {
                throw new SkillSourceException(
                        "Missing required column on " + spec.name() + ": " + required.name());
            }
            if (!required.nullable() && info.nullable()) {
                throw new SkillSourceException(
                        "Invalid nullable column on " + spec.name() + ": "
                                + required.name() + " must be NOT NULL");
            }
            if (required.kind() == ColumnKind.LONG_TEXT) {
                verifyLargeTextColumn(spec.name(), required.name(), info, dialect);
            }
        }
    }

    /** Requires large-text columns such as {@code ja_skill.body} to use a dialect-proven unbounded type. */
    private static void verifyLargeTextColumn(
            String table, String column, ColumnInfo info, Dialect dialect) {
        String type = info.typeName() == null ? "" : info.typeName().toLowerCase(Locale.ROOT);
        boolean provenUnbounded = isDialectProvenUnboundedType(type, dialect);
        boolean sufficientSize = info.size() >= MIN_LARGE_COLUMN_SIZE
                || (info.size() <= 0L && provenUnbounded);
        if (!provenUnbounded || !sufficientSize) {
            String expectedType = switch (dialect) {
                case H2 -> "CLOB";
                case POSTGRESQL -> "TEXT";
                case MYSQL -> "LONGTEXT";
            };
            throw new SkillSourceException(
                    "Invalid large text column type on " + table + "." + column
                            + ": expected " + expectedType + " with at least "
                            + MIN_LARGE_COLUMN_SIZE + " bytes or an unbounded declaration but found "
                            + info.typeName() + "(" + info.size() + ")");
        }
    }

    /** Returns whether the physical SQL type is proven unbounded for {@code dialect}. */
    private static boolean isDialectProvenUnboundedType(String type, Dialect dialect) {
        return switch (dialect) {
            case H2 -> type.equals("clob")
                    || type.equals("nclob")
                    || type.equals("character large object")
                    || type.equals("text");
            case POSTGRESQL -> type.equals("text");
            case MYSQL -> type.equals("longtext");
            default -> throw new IllegalStateException("Unexpected skill schema dialect: " + dialect);
        };
    }

    /** Requires the table's primary key columns to match {@code spec.primaryKey()} in order. */
    private static void verifyPrimaryKey(
            Connection connection, TableRef tableRef, TableSpec spec) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        List<PrimaryKeyColumn> columns = new ArrayList<>();
        try (ResultSet rows = metadata.getPrimaryKeys(
                tableRef.catalog(), tableRef.schema(), tableRef.table())) {
            while (rows.next()) {
                if (!isExactTableIdentity(rows, "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", tableRef)) {
                    continue;
                }
                String column = rows.getString("COLUMN_NAME");
                if (column != null) {
                    columns.add(new PrimaryKeyColumn(rows.getShort("KEY_SEQ"), normalize(column)));
                }
            }
        }
        if (columns.isEmpty()) {
            throw new SkillSourceException(
                    "Missing primary key on " + spec.name() + ": expected ("
                            + String.join(",", spec.primaryKey()) + ")");
        }
        List<String> actual = columns.stream()
                .sorted(Comparator.comparingInt(PrimaryKeyColumn::position))
                .map(PrimaryKeyColumn::column)
                .toList();
        if (!actual.equals(spec.primaryKey())) {
            throw new SkillSourceException(
                    "Invalid primary key on " + spec.name() + ": expected ("
                            + String.join(",", spec.primaryKey()) + ") but found ("
                            + String.join(",", actual) + ")");
        }
    }

    /** Verifies every identity column on {@code spec.name()} uses {@code utf8mb4_0900_bin} NO PAD. */
    private static void verifyMysqlExactIdentityCollation(
            Connection connection, TableRef tableRef, TableSpec spec) throws SQLException {
        String schema = hasText(tableRef.schema())
                ? tableRef.schema()
                : hasText(tableRef.catalog())
                        ? tableRef.catalog()
                        : connection.getCatalog();
        Map<String, CollationRecord> collations = new LinkedHashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(MYSQL_COLLATION_QUERY)) {
            statement.setString(1, schema);
            statement.setString(2, tableRef.table());
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    String column = rows.getString("COLUMN_NAME");
                    if (column != null) {
                        collations.put(
                                normalize(column),
                                new CollationRecord(
                                        rows.getString("COLLATION_NAME"),
                                        rows.getString("PAD_ATTRIBUTE")));
                    }
                }
            }
        }
        if (collations.isEmpty()) {
            throw new SkillSourceException(
                    "Cannot verify MySQL identity collation for table: " + spec.name());
        }
        for (String column : spec.identityColumns()) {
            CollationRecord info = collations.get(column);
            if (info == null || !isNoPadIdentityCollation(info.collationName(), info.padAttribute())) {
                throw new SkillSourceException(
                        "Invalid MySQL identity column collation on " + spec.name() + "." + column
                                + ": expected no-pad binary collation utf8mb4_0900_bin but found "
                                + (info == null ? null : info.collationName())
                                + " (PAD_ATTRIBUTE="
                                + (info == null ? null : info.padAttribute()) + ")");
            }
        }
    }

    /** Indexes table specifications by logical lowercase table name preserving declaration order. */
    private static Map<String, TableSpec> indexTables(List<TableSpec> tables) {
        Map<String, TableSpec> map = new LinkedHashMap<>(tables.size());
        for (TableSpec table : tables) {
            map.put(table.name(), table);
        }
        return Map.copyOf(map);
    }

    /** Removes a single trailing LF newline so generated scripts append semicolons cleanly. */
    private static String stripTrailingNewline(String sql) {
        return sql.endsWith("\n") ? sql.substring(0, sql.length() - 1) : sql;
    }

    /** Converts a logical lowercase identifier into the driver's stored identifier casing. */
    private static String storedIdentifier(DatabaseMetaData metadata, String logicalIdentifier)
            throws SQLException {
        boolean upper = metadata.storesUpperCaseIdentifiers();
        boolean lower = metadata.storesLowerCaseIdentifiers();
        boolean mixed = metadata.storesMixedCaseIdentifiers();
        int conventions = (upper ? 1 : 0) + (lower ? 1 : 0) + (mixed ? 1 : 0);
        if (conventions != 1) {
            throw new SkillSourceException(
                    "Cannot determine JDBC identifier storage convention for physical table lookup");
        }
        if (upper) {
            return logicalIdentifier.toUpperCase(Locale.ROOT);
        }
        if (lower) {
            return logicalIdentifier.toLowerCase(Locale.ROOT);
        }
        return logicalIdentifier;
    }

    /** Filters metadata candidates strictly to the connection's active catalog or schema. */
    private static boolean inCurrentNamespace(
            TableRef candidate, String currentCatalog, String currentSchema, boolean mysql) {
        boolean catalogPresent = hasText(currentCatalog);
        boolean schemaPresent = hasText(currentSchema);
        if (catalogPresent && !exactIdentifier(candidate.catalog(), currentCatalog)) {
            return false;
        }
        if (schemaPresent) {
            if (hasText(candidate.schema())) {
                return exactIdentifier(candidate.schema(), currentSchema);
            }
            if (mysql && !catalogPresent) {
                return exactIdentifier(candidate.catalog(), currentSchema);
            }
            // MySQL reports databases as catalogs with a null schema while some drivers mirror the
            // database in getSchema(); accept that pair only when both names match exactly.
            return mysql && catalogPresent && exactIdentifier(currentCatalog, currentSchema);
        }
        if (mysql) {
            return catalogPresent
                    && !hasText(candidate.schema())
                    && exactIdentifier(candidate.catalog(), currentCatalog);
        }
        return false;
    }

    /** Escapes JDBC metadata pattern wildcards so {@code ja_skill} matches literally. */
    private static String escapePattern(String identifier, DatabaseMetaData metadata)
            throws SQLException {
        String escape = metadata.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) {
            escape = "\\";
        }
        StringBuilder escaped = new StringBuilder(identifier.length() + 4);
        for (int index = 0; index < identifier.length(); index++) {
            char character = identifier.charAt(index);
            if (character == '_' || character == '%' || escape.indexOf(character) >= 0) {
                escaped.append(escape);
            }
            escaped.append(character);
        }
        return escaped.toString();
    }

    /** Checks returned metadata row identity against the resolved physical table identity. */
    private static boolean isExactTableIdentity(
            ResultSet rows,
            String catalogColumn,
            String schemaColumn,
            String tableColumn,
            TableRef expected) throws SQLException {
        return exactIdentifier(rows.getString(catalogColumn), expected.catalog())
                && exactIdentifier(rows.getString(schemaColumn), expected.schema())
                && exactIdentifier(rows.getString(tableColumn), expected.table());
    }

    private static boolean exactIdentifier(String actual, String expected) {
        return Objects.equals(actual == null ? "" : actual, expected == null ? "" : expected);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    private static String normalize(String identifier) {
        return identifier == null ? "" : identifier.toLowerCase(Locale.ROOT);
    }

    /**
     * Wraps a {@link SQLException} into a {@link SkillSourceException} with a sanitized cause
     * retaining only SQLState and vendor error code so raw SQL statements, bound values, and
     * driver messages never leak.
     */
    static SkillSourceException storageException(String action, SQLException error) {
        String sqlState = error == null ? null : error.getSQLState();
        String state = sqlState == null || sqlState.isBlank() ? "unknown" : sqlState;
        int vendorCode = error == null ? 0 : error.getErrorCode();
        String detail = "sqlState=" + state + ", errorCode=" + vendorCode;
        SQLException sanitized = new SQLException(
                "Database error (" + detail + ")", sqlState, vendorCode);
        return new SkillSourceException("Failed to " + action + " (" + detail + ")", sanitized);
    }

    /** Rolls back without hiding the triggering persistence or schema verification failure. */
    static void rollbackQuietly(Connection connection, Throwable primary) {
        try {
            connection.rollback();
        } catch (SQLException rollbackError) {
            primary.addSuppressed(rollbackError);
        }
    }

    /** Restores pooled connection auto-commit state cleanly. */
    static void restoreAutoCommitQuietly(Connection connection, boolean originalAutoCommit) {
        try {
            if (connection.getAutoCommit() != originalAutoCommit) {
                connection.setAutoCommit(originalAutoCommit);
            }
        } catch (SQLException ignored) {
            // Connection may already be broken; avoid masking the primary outcome.
        }
    }

    /** Physical column kind used to derive dialect-specific DDL from a single declaration. */
    private enum ColumnKind {
        VARCHAR,
        INT,
        BIGINT,
        LONG_TEXT,
        BOOLEAN_DEFAULT_FALSE
    }

    /** Declarative column specification shared between DDL rendering and metadata verification. */
    private record ColumnSpec(
            String name,
            ColumnKind kind,
            int width,
            boolean nullable) {
        private String ddl(Dialect dialect) {
            StringBuilder builder = new StringBuilder(name).append(' ');
            switch (kind) {
                case VARCHAR -> builder.append("VARCHAR(").append(width).append(')');
                case INT -> builder.append("INT");
                case BIGINT -> builder.append("BIGINT");
                case LONG_TEXT -> builder.append(switch (dialect) {
                    case H2 -> "CLOB";
                    case POSTGRESQL -> "TEXT";
                    case MYSQL -> "LONGTEXT";
                });
                case BOOLEAN_DEFAULT_FALSE -> {
                    builder.append("BOOLEAN NOT NULL DEFAULT FALSE");
                    return builder.toString();
                }
                default -> throw new IllegalStateException("Unexpected column kind: " + kind);
            }
            if (!nullable) {
                builder.append(" NOT NULL");
            }
            return builder.toString();
        }
    }

    /** Column metadata read from JDBC metadata for nullability and large-text verification. */
    private record ColumnInfo(String typeName, long size, boolean nullable) {
    }

    /** Declarative table specification driving DDL generation, installation, and verification. */
    private record TableSpec(
            String name,
            List<ColumnSpec> columns,
            List<String> primaryKey,
            List<String> identityColumns,
            String mysqlTableOptions) {
    }

    /** One primary key column and its one-based ordinal position. */
    private record PrimaryKeyColumn(short position, String column) {
    }

    /** MySQL column collation metadata paired with its comparator padding attribute. */
    private record CollationRecord(String collationName, String padAttribute) {
    }

    /** Actual JDBC metadata table identity. */
    private record TableRef(String catalog, String schema, String table) {
    }
}
