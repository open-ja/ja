/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.ColumnKind;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.ColumnSpec;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.ForeignKeyColumn;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.ForeignKeySpec;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.IndexSpec;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.TableSpec;
import io.github.kongweiguang.ja.store.jdbc.JdbcSchemaCatalog.UniqueSpec;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Strict read-only JDBC metadata verifier for the Ja 1.0 schema.
 *
 * <p>Validates table identity strictly inside the active catalog/schema namespace, rejects
 * structurally incompatible pre-existing tables fail-fast, and never issues runtime DDL or schema
 * migration patches.
 *
 * @author kongweiguang
 */
final class JdbcSchemaVerifier {
    /**
     * Minimum physical character capacity (10 MiB) accepted for large-text/JSON columns so bounded
     * declarations fail verification rather than silently truncating valid payloads at runtime.
     */
    private static final long MIN_LARGE_COLUMN_SIZE = 10L * 1024L * 1024L;
    private static final String[] TABLE_TYPES = {"TABLE"};

    private JdbcSchemaVerifier() {
    }

    /** Verifies all tables, constraints, indexes, collations, and schema version compatibility. */
    static void verify(Connection connection, boolean requireVersionRow) throws SQLException {
        JdbcDialect dialect = JdbcDialect.detect(connection);
        List<TableSpec> tables = JdbcSchemaCatalog.tables();
        Map<String, TableRef> existingTables = loadJaTables(connection, dialect);
        DatabaseMetaData metadata = connection.getMetaData();
        Map<String, TableRef> resolved = new LinkedHashMap<>();
        for (TableSpec spec : tables) {
            TableRef tableRef = requirePreloadedTable(existingTables, metadata, spec.name());
            resolved.put(spec.name(), tableRef);
            Map<String, ColumnInfo> actualColumns = columns(connection, tableRef, spec.name());
            verifyColumnsAndNullability(actualColumns, spec);
            requirePrimaryKey(connection, tableRef, spec.name(), spec.primaryKey());
            List<IndexInfo> actualIndexes = (spec.uniqueConstraints().isEmpty() && spec.indexes().isEmpty())
                    ? List.of()
                    : indexes(connection, tableRef);
            for (UniqueSpec unique : spec.uniqueConstraints()) {
                requireIndex(actualIndexes, spec.name(), null, true, unique.columns());
            }
            for (IndexSpec index : spec.indexes()) {
                requireIndex(actualIndexes, spec.name(), index.name(), false, index.columns());
            }
            for (ColumnSpec column : spec.columns()) {
                if (column.kind() == ColumnKind.LARGE_TEXT) {
                    verifyLargeTextColumn(actualColumns, spec.name(), column.name(), dialect);
                }
            }
        }
        for (TableSpec spec : tables) {
            TableRef tableRef = resolved.get(spec.name());
            for (ForeignKeySpec foreignKey : spec.foreignKeys()) {
                TableRef referencedRef = resolved.get(foreignKey.referencedTable());
                requireForeignKey(
                        connection,
                        tableRef,
                        spec.name(),
                        referencedRef,
                        foreignKey.referencedTable(),
                        foreignKey.columns());
            }
        }
        if (dialect == JdbcDialect.MYSQL) {
            verifyMysqlExactIdentityCollation(connection, resolved);
        }
        JdbcAgentSchema.verifySchemaVersionRow(connection, requireVersionRow);
    }

    /** Rejects any pre-existing 1.0 table whose columns or primary key already diverge. */
    static void rejectIncompatibleExistingTables(Connection connection, JdbcDialect dialect)
            throws SQLException {
        Map<String, TableRef> existingTables = loadJaTables(connection, dialect);
        DatabaseMetaData metadata = connection.getMetaData();
        for (TableSpec spec : JdbcSchemaCatalog.tables()) {
            TableRef existing = existingTables.get(storedIdentifier(metadata, spec.name()));
            if (existing == null) {
                continue;
            }
            Map<String, ColumnInfo> actualColumns = columns(connection, existing, spec.name());
            verifyColumnsAndNullability(actualColumns, spec);
            requirePrimaryKey(connection, existing, spec.name(), spec.primaryKey());
        }
    }

    /**
     * Verifies every declared column is present and enforces bidirectional nullability where
     * declared. Columns reporting {@link DatabaseMetaData#columnNullableUnknown} are accepted.
     */
    private static void verifyColumnsAndNullability(Map<String, ColumnInfo> actual, TableSpec spec) {
        for (ColumnSpec column : spec.columns()) {
            ColumnInfo info = actual.get(normalize(column.name()));
            if (info == null) {
                throw new SessionStorageException(
                        "Missing required column on " + spec.name() + ": " + column.name(),
                        null);
            }
            if (!column.nullable() && info.nullable()) {
                throw new SessionStorageException(
                        "Invalid nullable column on " + spec.name() + ": " + column.name()
                                + " must be NOT NULL",
                        null);
            }
            if (column.requireNullable() && !info.nullable() && !info.nullabilityUnknown()) {
                throw new SessionStorageException(
                        "Invalid NOT NULL column on " + spec.name() + ": " + column.name()
                                + " must be nullable",
                        null);
            }
        }
    }

    /** Requires a large-text/JSON column to use a dialect-appropriate unbounded large-object type. */
    private static void verifyLargeTextColumn(
            Map<String, ColumnInfo> actual,
            String table,
            String column,
            JdbcDialect dialect) {
        ColumnInfo info = actual.get(normalize(column));
        if (info == null) {
            throw new SessionStorageException(
                    "Missing required column on " + table + ": " + column, null);
        }
        String type = normalizeType(info.typeName());
        boolean unboundedType = isDialectProvenUnboundedType(type, dialect);
        boolean valid = unboundedType && hasSufficientLargeCapacity(
                info.typeName(), info.size(), dialect);
        if (!valid) {
            throw new SessionStorageException(
                    "Invalid large text column type on " + table + "." + column
                            + ": expected " + dialect.largeJsonType() + " with at least "
                            + MIN_LARGE_COLUMN_SIZE + " bytes or an unbounded declaration but found "
                            + info.typeName() + "(" + info.size() + ")",
                    null);
        }
    }

    /**
     * Checks physical column capacity without trusting unknown sizes for bounded SQL types.
     *
     * <p>Unknown or non-positive driver capacities are accepted only for physical types which the
     * selected dialect proves unbounded.
     */
    static boolean hasSufficientLargeCapacity(String typeName, long size, JdbcDialect dialect) {
        if (size >= MIN_LARGE_COLUMN_SIZE) {
            return true;
        }
        return size <= 0L && isDialectProvenUnboundedType(normalizeType(typeName), dialect);
    }

    /** Returns whether the dialect proves that a large text/JSON physical type is unbounded. */
    private static boolean isDialectProvenUnboundedType(String type, JdbcDialect dialect) {
        return switch (dialect) {
            case H2 -> type.equals("clob")
                    || type.equals("nclob")
                    || type.equals("character large object")
                    || type.equals("text");
            case POSTGRESQL -> type.equals("text");
            case MYSQL -> type.equals("longtext");
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
    }

    /** Finds an index by name, or by uniqueness and ordered columns when name is null. */
    private static void requireIndex(
            List<IndexInfo> actualIndexes,
            String table,
            String indexName,
            boolean unique,
            List<String> columns) {
        for (IndexInfo index : actualIndexes) {
            boolean nameMatches = indexName == null || index.name().equalsIgnoreCase(indexName);
            if (nameMatches && index.unique() == unique && index.columns().equals(columns)) {
                return;
            }
        }
        throw new SessionStorageException(
                "Missing or invalid " + (unique ? "unique " : "") + "index on " + table
                        + ": (" + String.join(",", columns) + ")",
                null);
    }

    /** Requires the primary key columns to match the tenant-scoped definition in exact order. */
    private static void requirePrimaryKey(
            Connection connection,
            TableRef tableRef,
            String table,
            List<String> expectedColumns) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        List<String> actualFound = null;
        List<PrimaryKeyColumn> columns = new ArrayList<>();
        try (ResultSet rows = metadata.getPrimaryKeys(
                tableRef.catalog(), tableRef.schema(), tableRef.table())) {
            while (rows.next()) {
                if (!isExactTableIdentity(
                        rows, "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", tableRef)) {
                    continue;
                }
                String column = rows.getString("COLUMN_NAME");
                if (column != null) {
                    columns.add(new PrimaryKeyColumn(rows.getShort("KEY_SEQ"), normalize(column)));
                }
            }
        }
        if (!columns.isEmpty()) {
            List<String> actual = columns.stream()
                    .sorted(Comparator.comparingInt(PrimaryKeyColumn::position))
                    .map(PrimaryKeyColumn::column)
                    .toList();
            if (actual.equals(expectedColumns)) {
                return;
            }
            actualFound = actual;
        }
        if (actualFound == null) {
            throw new SessionStorageException(
                    "Missing primary key on " + table + ": expected ("
                            + String.join(",", expectedColumns) + ")",
                    null);
        }
        throw new SessionStorageException(
                "Invalid primary key on " + table + ": expected ("
                        + String.join(",", expectedColumns) + ") but found ("
                        + String.join(",", actualFound) + ")",
                null);
    }

    /** Requires an imported foreign key with exact source/target table identity, mapping, and CASCADE. */
    private static void requireForeignKey(
            Connection connection,
            TableRef tableRef,
            String table,
            TableRef referencedRef,
            String referencedTable,
            List<ForeignKeyColumn> expected) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        ActualForeignKey actualFound = null;
        Map<String, MutableForeignKey> grouped = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getImportedKeys(
                tableRef.catalog(), tableRef.schema(), tableRef.table())) {
            while (rows.next()) {
                if (!isExactTableIdentity(
                                rows,
                                "FKTABLE_CAT",
                                "FKTABLE_SCHEM",
                                "FKTABLE_NAME",
                                tableRef)
                        || !isExactTableIdentity(
                                rows,
                                "PKTABLE_CAT",
                                "PKTABLE_SCHEM",
                                "PKTABLE_NAME",
                                referencedRef)) {
                    continue;
                }
                String pkTable = rows.getString("PKTABLE_NAME");
                String fkColumn = rows.getString("FKCOLUMN_NAME");
                String pkColumn = rows.getString("PKCOLUMN_NAME");
                if (pkTable == null || fkColumn == null || pkColumn == null) {
                    continue;
                }
                String fkName = rows.getString("FK_NAME");
                String key = (fkName == null ? "" : fkName.toLowerCase(Locale.ROOT))
                        + "|" + normalize(rows.getString("PKTABLE_CAT"))
                        + "|" + normalize(rows.getString("PKTABLE_SCHEM"))
                        + "|" + normalize(pkTable);
                MutableForeignKey foreignKey = grouped.get(key);
                if (foreignKey == null) {
                    foreignKey = new MutableForeignKey();
                    grouped.put(key, foreignKey);
                }
                foreignKey.deleteRule = rows.getShort("DELETE_RULE");
                foreignKey.columns.add(new PositionedForeignKeyColumn(
                        rows.getShort("KEY_SEQ"), normalize(fkColumn), normalize(pkColumn)));
            }
        }
        for (MutableForeignKey foreignKey : grouped.values()) {
            ActualForeignKey actual = foreignKey.freeze();
            if (sameForeignKey(actual.columns(), expected)
                    && actual.deleteRule() == DatabaseMetaData.importedKeyCascade) {
                return;
            }
            actualFound = actual;
        }
        String expectedDescription = describeForeignKey(expected) + " ON DELETE CASCADE";
        if (actualFound == null) {
            throw new SessionStorageException(
                    "Missing foreign key on " + table + " referencing " + referencedTable
                            + " in the current schema: expected (" + expectedDescription + ")",
                    null);
        }
        throw new SessionStorageException(
                "Invalid foreign key on " + table + " referencing " + referencedTable
                        + ": expected (" + expectedDescription + ") but found ("
                        + describeForeignKey(actualFound.columns()) + ") "
                        + describeDeleteRule(actualFound.deleteRule()),
                null);
    }

    /** Compares composite foreign key mappings while rejecting extras. */
    private static boolean sameForeignKey(
            List<ForeignKeyColumn> actual, List<ForeignKeyColumn> expected) {
        return actual.size() == expected.size()
                && new HashSet<>(actual).equals(Set.copyOf(expected));
    }

    /** Formats normalized source-to-target column mappings for schema diagnostics. */
    private static String describeForeignKey(List<ForeignKeyColumn> columns) {
        return String.join(",", columns.stream()
                .map(column -> column.fromColumn() + "->" + column.toColumn())
                .toList());
    }

    /** Formats an imported-key delete rule for diagnostics. */
    private static String describeDeleteRule(int rule) {
        return switch (rule) {
            case DatabaseMetaData.importedKeyCascade -> "ON DELETE CASCADE";
            case DatabaseMetaData.importedKeyRestrict -> "ON DELETE RESTRICT";
            case DatabaseMetaData.importedKeySetNull -> "ON DELETE SET NULL";
            case DatabaseMetaData.importedKeyNoAction -> "ON DELETE NO ACTION";
            case DatabaseMetaData.importedKeySetDefault -> "ON DELETE SET DEFAULT";
            default -> "deleteRule=" + rule;
        };
    }

    /** Normalizes catalog identifiers for case-insensitive comparison across supported databases. */
    private static String normalize(String identifier) {
        return identifier == null ? "" : identifier.toLowerCase(Locale.ROOT);
    }

    /** Normalizes SQL type names across driver reporting differences. */
    private static String normalizeType(String typeName) {
        return typeName == null ? "" : typeName.toLowerCase(Locale.ROOT);
    }

    /** Compares metadata identifiers exactly while treating null and empty as absent. */
    private static boolean exactIdentifier(String actual, String expected) {
        return Objects.equals(actual == null ? "" : actual, expected == null ? "" : expected);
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

    /** Escapes JDBC metadata pattern wildcards so underscore table names match literally. */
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

    /** Resolves one required table from a single scoped {@code ja_%} metadata snapshot. */
    private static TableRef requirePreloadedTable(
            Map<String, TableRef> preloaded, DatabaseMetaData metadata, String logicalTable)
            throws SQLException {
        String expectedPhysicalName = storedIdentifier(metadata, logicalTable);
        TableRef found = preloaded.get(expectedPhysicalName);
        if (found == null) {
            throw new SessionStorageException(
                    "Missing required table " + expectedPhysicalName + " in active schema",
                    null);
        }
        return found;
    }

    /**
     * Loads all {@code ja_%} tables in the connection's active catalog/schema in one scoped
     * {@link DatabaseMetaData#getTables} call instead of scanning the entire database server.
     */
    private static Map<String, TableRef> loadJaTables(
            Connection connection, JdbcDialect dialect) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String currentCatalog = connection.getCatalog();
        String currentSchema = connection.getSchema();
        requireActiveNamespace(dialect, currentCatalog, currentSchema, "ja_%");
        String prefixPattern = escapePattern(storedIdentifier(metadata, "ja_"), metadata) + "%";
        Map<String, Set<TableRef>> byPhysicalName = queryScopedTables(
                metadata, dialect, currentCatalog, currentSchema, prefixPattern);
        Map<String, TableRef> resolved = new LinkedHashMap<>(byPhysicalName.size());
        for (Map.Entry<String, Set<TableRef>> entry : byPhysicalName.entrySet()) {
            if (entry.getValue().size() > 1) {
                throw new SessionStorageException(
                        "Ambiguous table in current schema: " + entry.getKey()
                                + " matches " + entry.getValue(),
                        null);
            }
            resolved.put(entry.getKey(), entry.getValue().iterator().next());
        }
        return resolved;
    }

    /** Resolves one required table or fails closed when missing or ambiguous. */
    private static TableRef resolveTable(
            Connection connection, JdbcDialect dialect, String logicalTable) throws SQLException {
        TableRef found = findTable(connection, dialect, logicalTable);
        if (found == null) {
            String expectedPhysicalName = storedIdentifier(connection.getMetaData(), logicalTable);
            throw new SessionStorageException(
                    "Missing required table " + expectedPhysicalName + " in active schema",
                    null);
        }
        return found;
    }

    /**
     * Looks up one physical table strictly within the connection's active catalog/schema using
     * driver identifier storage rules, returning {@code null} when absent and failing on ambiguity.
     */
    static TableRef findTable(
            Connection connection, JdbcDialect dialect, String logicalTable) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String currentCatalog = connection.getCatalog();
        String currentSchema = connection.getSchema();
        requireActiveNamespace(dialect, currentCatalog, currentSchema, logicalTable);
        String expectedPhysicalName = storedIdentifier(metadata, logicalTable);
        String tablePattern = escapePattern(expectedPhysicalName, metadata);
        Map<String, Set<TableRef>> byPhysicalName = queryScopedTables(
                metadata, dialect, currentCatalog, currentSchema, tablePattern);
        Set<TableRef> matches = byPhysicalName.get(expectedPhysicalName);
        if (matches == null || matches.isEmpty()) {
            return null;
        }
        if (matches.size() > 1) {
            throw new SessionStorageException(
                    "Ambiguous table in current schema: " + logicalTable
                            + " matches " + matches,
                    null);
        }
        return matches.iterator().next();
    }

    /** Enforces that the JDBC connection exposes an active schema/catalog namespace before lookup. */
    private static void requireActiveNamespace(
            JdbcDialect dialect, String currentCatalog, String currentSchema, String target) {
        boolean catalogPresent = hasText(currentCatalog);
        boolean schemaPresent = hasText(currentSchema);
        if (dialect == JdbcDialect.H2 || dialect == JdbcDialect.POSTGRESQL) {
            if (!schemaPresent) {
                throw new SessionStorageException(
                        "Cannot resolve table " + target
                                + ": JDBC connection reports no active schema",
                        null);
            }
        } else if (!schemaPresent && !catalogPresent) {
            throw new SessionStorageException(
                    "Cannot resolve table " + target
                            + ": JDBC connection reports no active database namespace",
                    null);
        }
    }

    /** Executes one catalog/schema-scoped {@link DatabaseMetaData#getTables} probe for {@code TABLE} objects. */
    private static Map<String, Set<TableRef>> queryScopedTables(
            DatabaseMetaData metadata,
            JdbcDialect dialect,
            String currentCatalog,
            String currentSchema,
            String tablePattern) throws SQLException {
        String catalogArg;
        String schemaPatternArg;
        if (dialect == JdbcDialect.MYSQL) {
            if (hasText(currentCatalog)) {
                catalogArg = currentCatalog;
                schemaPatternArg = null;
            } else {
                catalogArg = null;
                schemaPatternArg = hasText(currentSchema)
                        ? escapePattern(currentSchema, metadata)
                        : null;
            }
        } else {
            catalogArg = hasText(currentCatalog) ? currentCatalog : null;
            schemaPatternArg = escapePattern(currentSchema, metadata);
        }
        Map<String, Set<TableRef>> matches = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getTables(
                catalogArg, schemaPatternArg, tablePattern, TABLE_TYPES)) {
            while (rows.next()) {
                String candidate = rows.getString("TABLE_NAME");
                if (candidate == null) {
                    continue;
                }
                TableRef ref = new TableRef(
                        rows.getString("TABLE_CAT"), rows.getString("TABLE_SCHEM"), candidate);
                if (inCurrentNamespace(ref, currentCatalog, currentSchema, dialect)) {
                    matches.computeIfAbsent(candidate, ignored -> new LinkedHashSet<>()).add(ref);
                }
            }
        }
        return matches;
    }

    /**
     * Converts one unquoted logical identifier into the driver's stored physical spelling.
     *
     * <p>JDBC metadata must report exactly one identifier storage convention; ambiguity fails
     * closed instead of falling back to case-insensitive matching.
     */
    private static String storedIdentifier(DatabaseMetaData metadata, String logicalIdentifier)
            throws SQLException {
        boolean upper = metadata.storesUpperCaseIdentifiers();
        boolean lower = metadata.storesLowerCaseIdentifiers();
        boolean mixed = metadata.storesMixedCaseIdentifiers();
        int conventions = (upper ? 1 : 0) + (lower ? 1 : 0) + (mixed ? 1 : 0);
        if (conventions != 1) {
            throw new SessionStorageException(
                    "Cannot determine JDBC identifier storage convention for physical table lookup",
                    null);
        }
        if (upper) {
            return logicalIdentifier.toUpperCase(Locale.ROOT);
        }
        if (lower) {
            return logicalIdentifier.toLowerCase(Locale.ROOT);
        }
        return logicalIdentifier;
    }

    /** Determines whether a metadata table belongs strictly to the connection's active namespace. */
    private static boolean inCurrentNamespace(
            TableRef candidate,
            String currentCatalog,
            String currentSchema,
            JdbcDialect dialect) {
        boolean catalogPresent = hasText(currentCatalog);
        boolean schemaPresent = hasText(currentSchema);
        if (catalogPresent && !exactIdentifier(candidate.catalog(), currentCatalog)) {
            return false;
        }
        if (schemaPresent) {
            if (hasText(candidate.schema())) {
                return exactIdentifier(candidate.schema(), currentSchema);
            }
            if (dialect == JdbcDialect.MYSQL && !catalogPresent) {
                return exactIdentifier(candidate.catalog(), currentSchema);
            }
            // MySQL reports databases as catalogs with a null schema while some drivers expose the
            // database through getSchema(); accept that exact pair only when both names agree.
            return dialect == JdbcDialect.MYSQL
                    && catalogPresent
                    && exactIdentifier(currentCatalog, currentSchema);
        }
        if (dialect == JdbcDialect.MYSQL) {
            return catalogPresent
                    && !hasText(candidate.schema())
                    && exactIdentifier(candidate.catalog(), currentCatalog);
        }
        return false;
    }

    /** Returns whether a nullable JDBC identifier contains non-blank text. */
    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    /** Returns lowercase names of all existing indexes visible on {@code table}. */
    static Set<String> existingIndexNames(
            Connection connection, JdbcDialect dialect, String table) throws SQLException {
        TableRef tableRef = resolveTable(connection, dialect, table);
        Set<String> names = new HashSet<>();
        for (IndexInfo index : indexes(connection, tableRef)) {
            names.add(index.name().toLowerCase(Locale.ROOT));
        }
        return names;
    }

    /** Reads and groups index columns in ordinal order for one exact physical table identity. */
    private static List<IndexInfo> indexes(Connection connection, TableRef tableRef)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        List<IndexInfo> result = new ArrayList<>();
        Map<String, MutableIndex> grouped = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getIndexInfo(
                tableRef.catalog(), tableRef.schema(), tableRef.table(), false, false)) {
            while (rows.next()) {
                String rowTable = rows.getString("TABLE_NAME");
                String rowCatalog = rows.getString("TABLE_CAT");
                String rowSchema = rows.getString("TABLE_SCHEM");
                if ((rowTable != null && !exactIdentifier(rowTable, tableRef.table()))
                        || (rowCatalog != null && !exactIdentifier(rowCatalog, tableRef.catalog()))
                        || (rowSchema != null && !exactIdentifier(rowSchema, tableRef.schema()))) {
                    continue;
                }
                String name = rows.getString("INDEX_NAME");
                String column = rows.getString("COLUMN_NAME");
                if (name == null || column == null) {
                    continue;
                }
                String key = name.toLowerCase(Locale.ROOT);
                MutableIndex index = grouped.get(key);
                if (index == null) {
                    index = new MutableIndex(name, rows.getBoolean("NON_UNIQUE"));
                    grouped.put(key, index);
                }
                index.columns.add(new IndexedColumn(rows.getShort("ORDINAL_POSITION"), column));
            }
        }
        grouped.values().forEach(index -> result.add(index.freeze()));
        return result;
    }

    /** Reads explicit column metadata for one exact table identity with escaped metadata patterns. */
    private static Map<String, ColumnInfo> columns(
            Connection connection, TableRef tableRef, String table) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String schemaPattern = tableRef.schema() == null
                ? null
                : escapePattern(tableRef.schema(), metadata);
        String pattern = escapePattern(tableRef.table(), metadata);
        Map<String, ColumnInfo> columns = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getColumns(
                tableRef.catalog(), schemaPattern, pattern, null)) {
            while (rows.next()) {
                if (!isExactTableIdentity(
                        rows, "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", tableRef)) {
                    continue;
                }
                String name = rows.getString("COLUMN_NAME");
                if (name == null) {
                    continue;
                }
                int nullability = rows.getInt("NULLABLE");
                boolean nullabilityUnknown =
                        rows.wasNull() || nullability == DatabaseMetaData.columnNullableUnknown;
                columns.putIfAbsent(
                        normalize(name),
                        new ColumnInfo(
                                name,
                                rows.getString("TYPE_NAME"),
                                rows.getInt("DATA_TYPE"),
                                rows.getLong("COLUMN_SIZE"),
                                !nullabilityUnknown
                                        && nullability == DatabaseMetaData.columnNullable,
                                nullabilityUnknown));
            }
        }
        if (columns.isEmpty()) {
            throw new SessionStorageException("Missing required table: " + table, null);
        }
        return columns;
    }

    /** Verifies every MySQL identity and key column resolves to {@code utf8mb4_0900_bin} NO PAD. */
    private static void verifyMysqlExactIdentityCollation(
            Connection connection, Map<String, TableRef> resolved) throws SQLException {
        String sql = "SELECT c.COLUMN_NAME, c.COLLATION_NAME, p.PAD_ATTRIBUTE "
                + "FROM INFORMATION_SCHEMA.COLUMNS c "
                + "LEFT JOIN INFORMATION_SCHEMA.COLLATIONS p "
                + "ON p.COLLATION_NAME = c.COLLATION_NAME "
                + "WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?";
        for (TableSpec spec : JdbcSchemaCatalog.tables()) {
            TableRef tableRef = resolved.get(spec.name());
            String schema = hasText(tableRef.schema())
                    ? tableRef.schema()
                    : hasText(tableRef.catalog())
                            ? tableRef.catalog()
                            : connection.getCatalog();
            Map<String, CollationRecord> collations = new LinkedHashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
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
                throw new SessionStorageException(
                        "Cannot verify MySQL identity collation for table: " + spec.name(), null);
            }
            for (ColumnSpec column : spec.columns()) {
                if (!isIdentityColumn(column.name())) {
                    continue;
                }
                CollationRecord info = collations.get(normalize(column.name()));
                if (info == null
                        || !isNoPadIdentityCollation(info.collationName(), info.padAttribute())) {
                    throw new SessionStorageException(
                            "Invalid MySQL identity column collation on "
                                    + spec.name() + "." + column.name()
                                    + ": expected no-pad binary collation utf8mb4_0900_bin but found "
                                    + (info == null ? null : info.collationName())
                                    + " (PAD_ATTRIBUTE="
                                    + (info == null ? null : info.padAttribute()) + ")",
                            null);
                }
            }
        }
    }

    /**
     * Accepts only the exact MySQL 8 binary identity collation with explicit {@code NO PAD}
     * semantics so trailing-space or linguistic equivalence never collapses distinct IDs.
     */
    static boolean isNoPadIdentityCollation(String collationName, String padAttribute) {
        return collationName != null
                && "utf8mb4_0900_bin".equals(collationName.toLowerCase(Locale.ROOT))
                && padAttribute != null
                && "NO PAD".equalsIgnoreCase(padAttribute.trim());
    }

    /** Returns whether a column participates in exact tenant, session, entity, component, or key identity. */
    private static boolean isIdentityColumn(String column) {
        String normalized = normalize(column);
        return normalized.equals("id")
                || normalized.equals("component")
                || normalized.endsWith("_id")
                || normalized.endsWith("_key");
    }

    /** Mutable metadata accumulator used only while reading a driver result set. */
    private static final class MutableIndex {
        private final String name;
        private final boolean nonUnique;
        private final List<IndexedColumn> columns = new ArrayList<>();

        private MutableIndex(String name, boolean nonUnique) {
            this.name = name;
            this.nonUnique = nonUnique;
        }

        private IndexInfo freeze() {
            List<String> names = columns.stream()
                    .sorted(Comparator.comparingInt(IndexedColumn::position))
                    .map(IndexedColumn::name)
                    .map(name -> name.toLowerCase(Locale.ROOT))
                    .toList();
            return new IndexInfo(name, nonUnique, names);
        }
    }

    /** One indexed column and its one-based ordinal position. */
    private record IndexedColumn(short position, String name) {
    }

    /** Immutable index metadata used by verification. */
    private record IndexInfo(String name, boolean nonUnique, List<String> columns) {
        private boolean unique() {
            return !nonUnique;
        }
    }

    /** One primary key column and its one-based ordinal position. */
    private record PrimaryKeyColumn(short position, String column) {
    }

    /** Explicit column metadata used for presence, nullability, and type-capacity verification. */
    private record ColumnInfo(
            String name,
            String typeName,
            int dataType,
            long size,
            boolean nullable,
            boolean nullabilityUnknown) {
    }

    /** Mutable accumulator for one imported foreign key while reading metadata rows. */
    private static final class MutableForeignKey {
        private final List<PositionedForeignKeyColumn> columns = new ArrayList<>();
        private int deleteRule = -1;

        private ActualForeignKey freeze() {
            List<ForeignKeyColumn> frozen = columns.stream()
                    .sorted(Comparator.comparingInt(PositionedForeignKeyColumn::position))
                    .map(column -> new ForeignKeyColumn(column.fromColumn(), column.toColumn()))
                    .toList();
            return new ActualForeignKey(frozen, deleteRule);
        }
    }

    /** Positioned foreign key column mapping used only while sorting metadata rows. */
    private record PositionedForeignKeyColumn(short position, String fromColumn, String toColumn) {
    }

    /** Actual imported foreign key mapping paired with its delete rule. */
    private record ActualForeignKey(List<ForeignKeyColumn> columns, int deleteRule) {
    }

    /** MySQL column collation metadata paired with its comparator padding attribute. */
    private record CollationRecord(String collationName, String padAttribute) {
    }

    /** Actual JDBC metadata table identity. */
    private record TableRef(String catalog, String schema, String table) {
    }
}
