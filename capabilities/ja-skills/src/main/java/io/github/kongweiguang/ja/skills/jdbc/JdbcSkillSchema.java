/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.skills.jdbc;

import io.github.kongweiguang.ja.skills.SkillSourceException;
import io.github.kongweiguang.ja.skills.markdown.SkillMarkdownParser;
import java.nio.charset.StandardCharsets;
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
import java.util.function.Predicate;
import javax.sql.DataSource;

/**
 * Idempotent installer, verifier, DDL generator, and shared JDBC helpers for the independent
 * {@code ja_skill} schema and its row in the unified {@code ja_schema_meta} table.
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
    /** Unified component-keyed schema version tracking table shared with {@code ja-store-jdbc}. */
    public static final String SCHEMA_VERSION_TABLE = "ja_schema_meta";
    /** Component identifier recorded in {@code ja_schema_meta} for JDBC skills. */
    public static final String COMPONENT = "agent-skills";
    /** Current schema version expected and installed by this release. */
    public static final int CURRENT_SCHEMA_VERSION = 1;
    /** Table name storing tenant- and namespace-partitioned skills. */
    public static final String TABLE_NAME = "ja_skill";

    /** Supported relational dialects for generated {@code ja_skill} and version DDL scripts. */
    public enum Dialect {
        /** H2 embedded database. */
        H2("CLOB"),
        /** PostgreSQL server. */
        POSTGRESQL("TEXT"),
        /** MySQL 8+ server. */
        MYSQL("LONGTEXT");

        private final String largeTextType;

        Dialect(String largeTextType) {
            this.largeTextType = largeTextType;
        }

        private boolean isUnboundedType(String normalizedType) {
            return switch (this) {
                case H2 -> normalizedType.equals("clob")
                        || normalizedType.equals("nclob")
                        || normalizedType.equals("character large object")
                        || normalizedType.equals("text");
                case POSTGRESQL -> normalizedType.equals("text");
                case MYSQL -> normalizedType.equals("longtext");
                default -> throw new IllegalStateException("Unexpected skill schema dialect: " + this);
            };
        }

        private String schemaVersionSeedSql() {
            String values = " (component, schema_version, updated_at)";
            String tuple = " ('" + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0)";
            return switch (this) {
                case H2 -> "MERGE INTO " + SCHEMA_VERSION_TABLE + values + " KEY (component) VALUES" + tuple + ";";
                case POSTGRESQL -> "INSERT INTO " + SCHEMA_VERSION_TABLE + values + " VALUES" + tuple
                        + " ON CONFLICT (component) DO UPDATE SET"
                        + " schema_version = EXCLUDED.schema_version, updated_at = EXCLUDED.updated_at;";
                case MYSQL -> "INSERT INTO " + SCHEMA_VERSION_TABLE + values + " VALUES" + tuple + " AS new_row"
                        + " ON DUPLICATE KEY UPDATE"
                        + " schema_version = new_row.schema_version, updated_at = new_row.updated_at;";
                default -> throw new IllegalStateException("Unexpected skill schema dialect: " + this);
            };
        }
    }

    /** Minimum physical character capacity (10 MiB) accepted for {@code ja_skill.body}. */
    private static final long MIN_LARGE_COLUMN_SIZE = 10L * 1024L * 1024L;
    private static final String[] TABLE_TYPES = {"TABLE"};
    private static final String MYSQL_TABLE_OPTIONS =
            "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin";

    private static final TableSpec SCHEMA_VERSION_SPEC = new TableSpec(
            SCHEMA_VERSION_TABLE,
            List.of(
                    new ColumnSpec("component", ColumnKind.VARCHAR, 64, false),
                    new ColumnSpec("schema_version", ColumnKind.INT, 0, false),
                    new ColumnSpec("updated_at", ColumnKind.BIGINT, 0, false)),
            List.of("component"));

    private static final TableSpec SKILL_SPEC = new TableSpec(
            TABLE_NAME,
            List.of(
                    new ColumnSpec("tenant_id", ColumnKind.VARCHAR, 128, false),
                    new ColumnSpec("namespace", ColumnKind.VARCHAR, 128, false),
                    new ColumnSpec("name", ColumnKind.VARCHAR, 64, false),
                    new ColumnSpec("description", ColumnKind.VARCHAR, 1024, false),
                    new ColumnSpec("body", ColumnKind.LONG_TEXT, 0, false),
                    new ColumnSpec("disable_model_invocation", ColumnKind.BOOLEAN_DEFAULT_FALSE, 0, false),
                    new ColumnSpec("updated_at_ms", ColumnKind.BIGINT, 0, false)),
            List.of("tenant_id", "namespace", "name"));

    private static final List<TableSpec> TABLES = List.of(SCHEMA_VERSION_SPEC, SKILL_SPEC);
    private static final Map<String, TableSpec> TABLES_BY_NAME = Map.of(
            SCHEMA_VERSION_TABLE, SCHEMA_VERSION_SPEC,
            TABLE_NAME, SKILL_SPEC);

    private static final String MYSQL_COLLATION_QUERY =
            "SELECT c.COLUMN_NAME, c.COLLATION_NAME, p.PAD_ATTRIBUTE "
                    + "FROM INFORMATION_SCHEMA.COLUMNS c "
                    + "LEFT JOIN INFORMATION_SCHEMA.COLLATIONS p ON p.COLLATION_NAME = c.COLLATION_NAME "
                    + "WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?";

    /** Utility class; not intended for instantiation. */
    private JdbcSkillSchema() {
    }

    /**
     * Installs {@code ja_schema_meta} and {@code ja_skill} idempotently, verifies layout and
     * MySQL {@code utf8mb4_0900_bin} {@code NO PAD} identity collations before stamping the version
     * row so incompatible tables are never marked installed.
     */
    public static void install(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        inTransaction(dataSource, "install ja_skill schema", 1, error -> false, connection -> {
            Dialect dialect = dialectFromProductName(connection.getMetaData().getDatabaseProductName());
            rejectMismatchedSchemaVersion(connection, dialect);
            try (Statement statement = connection.createStatement()) {
                for (TableSpec table : TABLES) {
                    statement.execute(createTableSql(dialect, table.name()));
                }
            }
            verifySchema(connection, dialect, false);
            upsertSchemaVersion(connection, System.currentTimeMillis());
            return null;
        });
    }

    /** Verifies both tables, constraints, MySQL identity collations, and exact schema version. */
    public static boolean verify(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        try (Connection connection = dataSource.getConnection()) {
            verifySchema(connection, dialectFromProductName(connection.getMetaData().getDatabaseProductName()), true);
            return true;
        } catch (SQLException error) {
            throw storageException("verify ja_skill schema", error);
        }
    }

    /** Renders a complete deterministic DDL script for {@code dialect} from {@link TableSpec}. */
    public static String ddlScript(Dialect dialect) {
        Objects.requireNonNull(dialect, "dialect");
        StringBuilder script = new StringBuilder(1024)
                .append("-- Ja 1.0 Agent Skills DDL (").append(dialect.name()).append(")\n")
                .append("-- Component: ").append(COMPONENT)
                .append(", schema_version: ").append(CURRENT_SCHEMA_VERSION).append("\n\n");
        for (TableSpec table : TABLES) {
            String createSql = createTableSql(dialect, table.name());
            script.append(createSql.endsWith("\n") ? createSql.substring(0, createSql.length() - 1) : createSql)
                    .append(";\n\n");
        }
        return script.append("-- Replace updated_at (0) with deployment epoch millis if desired.\n")
                .append(dialect.schemaVersionSeedSql()).append('\n').toString();
    }

    /** Selects the {@code CREATE TABLE IF NOT EXISTS ja_skill} DDL for the given database product. */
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
        List<String> items = new ArrayList<>(spec.columns().size() + 1);
        for (ColumnSpec column : spec.columns()) {
            items.add("    " + column.ddl(dialect));
        }
        items.add("    PRIMARY KEY (" + String.join(", ", spec.primaryKey()) + ")");
        String options = dialect == Dialect.MYSQL ? " " + MYSQL_TABLE_OPTIONS : "";
        return "CREATE TABLE IF NOT EXISTS " + spec.name() + " (\n"
                + String.join(",\n", items) + "\n)" + options + "\n";
    }

    /** Maps a JDBC database product name to a supported {@link Dialect}, failing fast if unsupported. */
    static Dialect dialectFromProductName(String productName) {
        String normalized = normalize(productName);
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
        return normalize(productName).contains("mysql");
    }

    /** Accepts only MySQL 8 binary identity collation with explicit {@code NO PAD} semantics. */
    static boolean isNoPadIdentityCollation(String collationName, String padAttribute) {
        return collationName != null
                && "utf8mb4_0900_bin".equals(collationName.toLowerCase(Locale.ROOT))
                && padAttribute != null
                && "NO PAD".equalsIgnoreCase(padAttribute.trim());
    }

    /** Enforces {@link SkillMarkdownParser#MAX_FILE_BYTES} on a skill body using UTF-8 byte length. */
    static void requireBodyWithinLimit(String body, String prefix, String target) {
        if (body != null && body.getBytes(StandardCharsets.UTF_8).length > SkillMarkdownParser.MAX_FILE_BYTES) {
            throw new SkillSourceException(
                    prefix + " exceeds maximum allowed size of "
                            + SkillMarkdownParser.MAX_FILE_BYTES + " UTF-8 bytes for " + target);
        }
    }

    /**
     * Executes {@code work} inside an explicit non-autoCommit transaction with bounded retries on
     * transient conflicts, ensuring rollback and autoCommit restoration on every exit path.
     */
    static <T> T inTransaction(
            DataSource dataSource,
            String action,
            int maxAttempts,
            Predicate<SQLException> retryable,
            SqlWork<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                    try {
                        T result = work.apply(connection);
                        connection.commit();
                        return result;
                    } catch (SQLException error) {
                        rollbackQuietly(connection, error);
                        if (attempt < maxAttempts && retryable.test(error)) {
                            continue;
                        }
                        throw error;
                    } catch (RuntimeException | Error error) {
                        rollbackQuietly(connection, error);
                        throw error;
                    }
                }
            } finally {
                restoreAutoCommitQuietly(connection, originalAutoCommit);
            }
        } catch (SQLException error) {
            throw storageException(action, error);
        }
        throw new IllegalStateException("Unreachable transaction retry exit for " + action);
    }

    private static void verifySchema(Connection connection, Dialect dialect, boolean requireVersionRow)
            throws SQLException {
        for (TableSpec spec : TABLES) {
            verifyTable(connection, resolveTable(connection, spec.name(), dialect), spec, dialect);
        }
        verifySchemaVersionRow(connection, requireVersionRow);
    }

    private static void rejectMismatchedSchemaVersion(Connection connection, Dialect dialect)
            throws SQLException {
        TableRef existing = findTable(connection, SCHEMA_VERSION_TABLE, dialect);
        if (existing != null) {
            verifyTable(connection, existing, SCHEMA_VERSION_SPEC, dialect);
            verifySchemaVersionRow(connection, false);
        }
    }

    private static void verifyTable(Connection connection, TableRef tableRef, TableSpec spec, Dialect dialect)
            throws SQLException {
        verifyColumns(connection, tableRef, spec, dialect);
        verifyPrimaryKey(connection, tableRef, spec);
        if (dialect == Dialect.MYSQL) {
            verifyMysqlExactIdentityCollation(connection, tableRef, spec);
        }
    }

    private static void verifySchemaVersionRow(Connection connection, boolean requireVersionRow)
            throws SQLException {
        String sql = "SELECT schema_version FROM " + SCHEMA_VERSION_TABLE + " WHERE component = ?";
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
                                    + "': expected " + CURRENT_SCHEMA_VERSION + " but found " + version);
                }
            }
        }
    }

    /** Portably upserts the schema version row via update-then-insert. */
    private static void upsertSchemaVersion(Connection connection, long updatedAtMs)
            throws SQLException {
        String updateSql = "UPDATE " + SCHEMA_VERSION_TABLE
                + " SET schema_version = ?, updated_at = ? WHERE component = ?";
        try (PreparedStatement update = connection.prepareStatement(updateSql)) {
            update.setInt(1, CURRENT_SCHEMA_VERSION);
            update.setLong(2, updatedAtMs);
            update.setString(3, COMPONENT);
            if (update.executeUpdate() == 1) {
                return;
            }
        }
        String insertSql = "INSERT INTO " + SCHEMA_VERSION_TABLE
                + " (component, schema_version, updated_at) VALUES (?, ?, ?)";
        try (PreparedStatement insert = connection.prepareStatement(insertSql)) {
            insert.setString(1, COMPONENT);
            insert.setInt(2, CURRENT_SCHEMA_VERSION);
            insert.setLong(3, updatedAtMs);
            insert.executeUpdate();
        } catch (SQLException error) {
            if (JdbcSkillWriter.isUniqueViolation(error)) {
                verifySchemaVersionRow(connection, true);
                return;
            }
            throw error;
        }
    }

    private static TableRef resolveTable(Connection connection, String tableName, Dialect dialect)
            throws SQLException {
        TableRef ref = findTable(connection, tableName, dialect);
        if (ref == null) {
            throw new SkillSourceException(
                    "Missing required table " + storedIdentifier(connection.getMetaData(), tableName)
                            + " in active schema");
        }
        return ref;
    }

    /** Probes for a physical table strictly within the active catalog/schema namespace. */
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
                    "Cannot resolve table " + tableName + ": JDBC connection reports no active schema");
        }
        if (mysql && !schemaPresent && !catalogPresent) {
            throw new SkillSourceException(
                    "Cannot resolve table " + tableName
                            + ": JDBC connection reports no active database namespace");
        }
        String expectedName = storedIdentifier(metadata, tableName);
        String catalogArg = catalogPresent ? currentCatalog : null;
        String schemaPatternArg = mysql
                ? (!catalogPresent && schemaPresent ? escapePattern(currentSchema, metadata) : null)
                : escapePattern(currentSchema, metadata);
        Map<TableRef, TableRef> matches = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getTables(
                catalogArg, schemaPatternArg, escapePattern(expectedName, metadata), TABLE_TYPES)) {
            while (rows.next()) {
                String candidate = rows.getString("TABLE_NAME");
                if (expectedName.equals(candidate)) {
                    TableRef ref = new TableRef(
                            rows.getString("TABLE_CAT"), rows.getString("TABLE_SCHEM"), candidate);
                    if (inCurrentNamespace(ref, currentCatalog, currentSchema, mysql)) {
                        matches.putIfAbsent(ref, ref);
                    }
                }
            }
        }
        if (matches.size() > 1) {
            throw new SkillSourceException(
                    "Ambiguous table in current schema: " + tableName + " matches " + matches.keySet());
        }
        return matches.isEmpty() ? null : matches.values().iterator().next();
    }

    private static void verifyColumns(
            Connection connection, TableRef tableRef, TableSpec spec, Dialect dialect)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String schemaPattern = tableRef.schema() == null ? null : escapePattern(tableRef.schema(), metadata);
        Map<String, ColumnInfo> actualByColumn = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getColumns(
                tableRef.catalog(), schemaPattern, escapePattern(tableRef.table(), metadata), null)) {
            while (rows.next()) {
                String columnName = rows.getString("COLUMN_NAME");
                if (columnName != null && isExactTableIdentity(rows, tableRef)) {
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

    private static void verifyLargeTextColumn(
            String table, String column, ColumnInfo info, Dialect dialect) {
        boolean provenUnbounded = dialect.isUnboundedType(normalize(info.typeName()));
        boolean sufficientSize = info.size() >= MIN_LARGE_COLUMN_SIZE || (info.size() <= 0L && provenUnbounded);
        if (!provenUnbounded || !sufficientSize) {
            throw new SkillSourceException(
                    "Invalid large text column type on " + table + "." + column
                            + ": expected " + dialect.largeTextType + " with at least "
                            + MIN_LARGE_COLUMN_SIZE + " bytes or an unbounded declaration but found "
                            + info.typeName() + "(" + info.size() + ")");
        }
    }

    private static void verifyPrimaryKey(Connection connection, TableRef tableRef, TableSpec spec)
            throws SQLException {
        List<PrimaryKeyColumn> columns = new ArrayList<>();
        try (ResultSet rows = connection.getMetaData().getPrimaryKeys(
                tableRef.catalog(), tableRef.schema(), tableRef.table())) {
            while (rows.next()) {
                String column = rows.getString("COLUMN_NAME");
                if (column != null && isExactTableIdentity(rows, tableRef)) {
                    columns.add(new PrimaryKeyColumn(rows.getShort("KEY_SEQ"), normalize(column)));
                }
            }
        }
        String expected = String.join(",", spec.primaryKey());
        if (columns.isEmpty()) {
            throw new SkillSourceException(
                    "Missing primary key on " + spec.name() + ": expected (" + expected + ")");
        }
        List<String> actual = columns.stream()
                .sorted(Comparator.comparingInt(PrimaryKeyColumn::position))
                .map(PrimaryKeyColumn::column)
                .toList();
        if (!actual.equals(spec.primaryKey())) {
            throw new SkillSourceException(
                    "Invalid primary key on " + spec.name() + ": expected (" + expected
                            + ") but found (" + String.join(",", actual) + ")");
        }
    }

    private static void verifyMysqlExactIdentityCollation(
            Connection connection, TableRef tableRef, TableSpec spec) throws SQLException {
        String schema = hasText(tableRef.schema())
                ? tableRef.schema()
                : hasText(tableRef.catalog()) ? tableRef.catalog() : connection.getCatalog();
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
                                        rows.getString("COLLATION_NAME"), rows.getString("PAD_ATTRIBUTE")));
                    }
                }
            }
        }
        if (collations.isEmpty()) {
            throw new SkillSourceException(
                    "Cannot verify MySQL identity collation for table: " + spec.name());
        }
        for (String column : spec.primaryKey()) {
            CollationRecord info = collations.get(column);
            if (info == null || !isNoPadIdentityCollation(info.collationName(), info.padAttribute())) {
                throw new SkillSourceException(
                        "Invalid MySQL identity column collation on " + spec.name() + "." + column
                                + ": expected no-pad binary collation utf8mb4_0900_bin but found "
                                + (info == null ? null : info.collationName())
                                + " (PAD_ATTRIBUTE=" + (info == null ? null : info.padAttribute()) + ")");
            }
        }
    }

    private static String storedIdentifier(DatabaseMetaData metadata, String logicalIdentifier)
            throws SQLException {
        boolean upper = metadata.storesUpperCaseIdentifiers();
        boolean lower = metadata.storesLowerCaseIdentifiers();
        boolean mixed = metadata.storesMixedCaseIdentifiers();
        if ((upper ? 1 : 0) + (lower ? 1 : 0) + (mixed ? 1 : 0) != 1) {
            throw new SkillSourceException(
                    "Cannot determine JDBC identifier storage convention for physical table lookup");
        }
        return upper ? logicalIdentifier.toUpperCase(Locale.ROOT)
                : lower ? logicalIdentifier.toLowerCase(Locale.ROOT) : logicalIdentifier;
    }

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
        return mysql && catalogPresent && !hasText(candidate.schema())
                && exactIdentifier(candidate.catalog(), currentCatalog);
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
        return exactIdentifier(rows.getString("TABLE_CAT"), expected.catalog())
                && exactIdentifier(rows.getString("TABLE_SCHEM"), expected.schema())
                && exactIdentifier(rows.getString("TABLE_NAME"), expected.table());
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
     * retaining only SQLState and vendor error code so raw SQL statements and values never leak.
     */
    static SkillSourceException storageException(String action, SQLException error) {
        String sqlState = error == null ? null : error.getSQLState();
        String state = sqlState == null || sqlState.isBlank() ? "unknown" : sqlState;
        int vendorCode = error == null ? 0 : error.getErrorCode();
        String detail = "sqlState=" + state + ", errorCode=" + vendorCode;
        return new SkillSourceException(
                "Failed to " + action + " (" + detail + ")",
                new SQLException("Database error (" + detail + ")", sqlState, vendorCode));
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

    /** JDBC work callback executed inside {@link #inTransaction}. */
    @FunctionalInterface
    interface SqlWork<T> {
        T apply(Connection connection) throws SQLException;
    }

    private enum ColumnKind {
        VARCHAR,
        INT,
        BIGINT,
        LONG_TEXT,
        BOOLEAN_DEFAULT_FALSE
    }

    private record ColumnSpec(String name, ColumnKind kind, int width, boolean nullable) {
        private String ddl(Dialect dialect) {
            String type = switch (kind) {
                case VARCHAR -> "VARCHAR(" + width + ")";
                case INT -> "INT";
                case BIGINT -> "BIGINT";
                case LONG_TEXT -> dialect.largeTextType;
                case BOOLEAN_DEFAULT_FALSE -> "BOOLEAN NOT NULL DEFAULT FALSE";
                default -> throw new IllegalStateException("Unexpected column kind: " + kind);
            };
            if (kind == ColumnKind.BOOLEAN_DEFAULT_FALSE || nullable) {
                return name + " " + type;
            }
            return name + " " + type + " NOT NULL";
        }
    }

    private record ColumnInfo(String typeName, long size, boolean nullable) {
    }

    private record TableSpec(String name, List<ColumnSpec> columns, List<String> primaryKey) {
    }

    private record PrimaryKeyColumn(short position, String column) {
    }

    private record CollationRecord(String collationName, String padAttribute) {
    }

    private record TableRef(String catalog, String schema, String table) {
    }
}
