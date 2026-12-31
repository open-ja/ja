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
 * Strict read-only JDBC metadata verifier deriving all expectations from {@link JdbcSchemaCatalog}.
 *
 * <p>Validates table identity strictly inside the active catalog/schema namespace, rejects
 * structurally incompatible pre-existing tables fail-fast, and never issues runtime DDL or schema
 * migration patches.
 *
 * @author kongweiguang
 */
final class JdbcSchemaVerifier {
    /** Minimum physical character capacity (10 MiB) accepted for large-text/JSON columns. */
    private static final long MIN_LARGE_COLUMN_SIZE = 10L * 1024L * 1024L;
    private static final String[] TABLE_TYPES = {"TABLE"};
    private static final String MYSQL_COLLATION_SQL =
            "SELECT c.COLUMN_NAME, c.COLLATION_NAME, p.PAD_ATTRIBUTE "
                    + "FROM INFORMATION_SCHEMA.COLUMNS c "
                    + "LEFT JOIN INFORMATION_SCHEMA.COLLATIONS p ON p.COLLATION_NAME = c.COLLATION_NAME "
                    + "WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?";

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
            Map<String, ColumnInfo> actualColumns = columns(metadata, tableRef, spec.name());
            verifyColumns(actualColumns, spec, dialect);
            requirePrimaryKey(metadata, tableRef, spec.name(), spec.primaryKey());
            List<IndexInfo> actualIndexes = (spec.uniqueConstraints().isEmpty() && spec.indexes().isEmpty())
                    ? List.of()
                    : indexes(metadata, tableRef);
            for (UniqueSpec unique : spec.uniqueConstraints()) {
                requireIndex(actualIndexes, spec.name(), null, true, unique.columns());
            }
            for (IndexSpec index : spec.indexes()) {
                requireIndex(actualIndexes, spec.name(), index.name(), false, index.columns());
            }
        }
        for (TableSpec spec : tables) {
            TableRef tableRef = resolved.get(spec.name());
            for (ForeignKeySpec fk : spec.foreignKeys()) {
                requireForeignKey(
                        metadata, tableRef, spec.name(),
                        resolved.get(fk.referencedTable()), fk.referencedTable(), fk.columns());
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
            verifyColumns(columns(metadata, existing, spec.name()), spec, null);
            requirePrimaryKey(metadata, existing, spec.name(), spec.primaryKey());
        }
    }

    /**
     * Checks physical column capacity without trusting unknown sizes for bounded SQL types.
     * Unknown or non-positive driver capacities pass only for dialect-proven unbounded types.
     */
    static boolean hasSufficientLargeCapacity(String typeName, long size, JdbcDialect dialect) {
        return size >= MIN_LARGE_COLUMN_SIZE
                || (size <= 0L && isDialectProvenUnboundedType(normalize(typeName), dialect));
    }

    /** Accepts only MySQL 8 binary identity collation {@code utf8mb4_0900_bin} with explicit {@code NO PAD}. */
    static boolean isNoPadIdentityCollation(String collationName, String padAttribute) {
        return collationName != null
                && "utf8mb4_0900_bin".equals(collationName.toLowerCase(Locale.ROOT))
                && padAttribute != null
                && "NO PAD".equalsIgnoreCase(padAttribute.trim());
    }

    /** Looks up one physical table strictly inside the active catalog/schema namespace. */
    static TableRef findTable(Connection connection, JdbcDialect dialect, String logicalTable)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String expected = storedIdentifier(metadata, logicalTable);
        Map<String, Set<TableRef>> found = queryScopedTables(
                connection, metadata, dialect, logicalTable, escapePattern(expected, metadata));
        Set<TableRef> matches = found.get(expected);
        if (matches == null || matches.isEmpty()) {
            return null;
        }
        if (matches.size() > 1) {
            throw mismatch("Ambiguous table in current schema: " + logicalTable + " matches " + matches);
        }
        return matches.iterator().next();
    }

    /** Returns lowercase names of all existing indexes visible on {@code table}. */
    static Set<String> existingIndexNames(Connection connection, JdbcDialect dialect, String table)
            throws SQLException {
        TableRef tableRef = findTable(connection, dialect, table);
        if (tableRef == null) {
            throw mismatch("Missing required table "
                    + storedIdentifier(connection.getMetaData(), table) + " in active schema");
        }
        Set<String> names = new HashSet<>();
        for (IndexInfo index : indexes(connection.getMetaData(), tableRef)) {
            names.add(index.name().toLowerCase(Locale.ROOT));
        }
        return names;
    }

    private static void verifyColumns(
            Map<String, ColumnInfo> actual, TableSpec spec, JdbcDialect largeTextDialect) {
        for (ColumnSpec column : spec.columns()) {
            ColumnInfo info = actual.get(normalize(column.name()));
            if (info == null) {
                throw mismatch("Missing required column on " + spec.name() + ": " + column.name());
            }
            if (!column.nullable() && info.nullable()) {
                throw mismatch("Invalid nullable column on " + spec.name() + ": "
                        + column.name() + " must be NOT NULL");
            }
            if (column.requireNullable() && !info.nullable() && !info.nullabilityUnknown()) {
                throw mismatch("Invalid NOT NULL column on " + spec.name() + ": "
                        + column.name() + " must be nullable");
            }
            if (largeTextDialect != null && column.kind() == ColumnKind.LARGE_TEXT) {
                String type = normalize(info.typeName());
                if (!isDialectProvenUnboundedType(type, largeTextDialect)
                        || !hasSufficientLargeCapacity(info.typeName(), info.size(), largeTextDialect)) {
                    throw mismatch("Invalid large text column type on " + spec.name() + "." + column.name()
                            + ": expected " + largeTextDialect.largeJsonType() + " with at least "
                            + MIN_LARGE_COLUMN_SIZE + " bytes or an unbounded declaration but found "
                            + info.typeName() + "(" + info.size() + ")");
                }
            }
        }
    }

    private static boolean isDialectProvenUnboundedType(String type, JdbcDialect dialect) {
        return switch (dialect) {
            case H2 -> type.equals("clob") || type.equals("nclob")
                    || type.equals("character large object") || type.equals("text");
            case POSTGRESQL -> type.equals("text");
            case MYSQL -> type.equals("longtext");
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
    }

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
        throw mismatch("Missing or invalid " + (unique ? "unique " : "") + "index on "
                + table + ": (" + String.join(",", columns) + ")");
    }

    private static void requirePrimaryKey(
            DatabaseMetaData metadata, TableRef tableRef, String table, List<String> expected)
            throws SQLException {
        List<PositionedName> columns = new ArrayList<>();
        try (ResultSet rows = metadata.getPrimaryKeys(tableRef.catalog(), tableRef.schema(), tableRef.table())) {
            while (rows.next()) {
                if (!isExactTableIdentity(rows, "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", tableRef)) {
                    continue;
                }
                String column = rows.getString("COLUMN_NAME");
                if (column != null) {
                    columns.add(new PositionedName(rows.getShort("KEY_SEQ"), normalize(column)));
                }
            }
        }
        if (columns.isEmpty()) {
            throw mismatch("Missing primary key on " + table + ": expected (" + String.join(",", expected) + ")");
        }
        List<String> actual = columns.stream()
                .sorted(Comparator.comparingInt(PositionedName::position))
                .map(PositionedName::name)
                .toList();
        if (!actual.equals(expected)) {
            throw mismatch("Invalid primary key on " + table + ": expected ("
                    + String.join(",", expected) + ") but found (" + String.join(",", actual) + ")");
        }
    }

    private static void requireForeignKey(
            DatabaseMetaData metadata,
            TableRef tableRef,
            String table,
            TableRef referencedRef,
            String referencedTable,
            List<ForeignKeyColumn> expected) throws SQLException {
        Map<String, MutableForeignKey> grouped = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getImportedKeys(tableRef.catalog(), tableRef.schema(), tableRef.table())) {
            while (rows.next()) {
                if (!isExactTableIdentity(rows, "FKTABLE_CAT", "FKTABLE_SCHEM", "FKTABLE_NAME", tableRef)
                        || !isExactTableIdentity(rows, "PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", referencedRef)) {
                    continue;
                }
                String pkTable = rows.getString("PKTABLE_NAME");
                String fkColumn = rows.getString("FKCOLUMN_NAME");
                String pkColumn = rows.getString("PKCOLUMN_NAME");
                if (pkTable == null || fkColumn == null || pkColumn == null) {
                    continue;
                }
                String key = normalize(rows.getString("FK_NAME"))
                        + "|" + normalize(rows.getString("PKTABLE_CAT"))
                        + "|" + normalize(rows.getString("PKTABLE_SCHEM"))
                        + "|" + normalize(pkTable);
                MutableForeignKey fk = grouped.computeIfAbsent(key, ignored -> new MutableForeignKey());
                fk.deleteRule = rows.getShort("DELETE_RULE");
                fk.columns.add(new PositionedFkColumn(
                        rows.getShort("KEY_SEQ"), normalize(fkColumn), normalize(pkColumn)));
            }
        }
        ActualForeignKey actualFound = null;
        for (MutableForeignKey fk : grouped.values()) {
            ActualForeignKey actual = fk.freeze();
            if (actual.columns().size() == expected.size()
                    && new HashSet<>(actual.columns()).equals(Set.copyOf(expected))
                    && actual.deleteRule() == DatabaseMetaData.importedKeyCascade) {
                return;
            }
            actualFound = actual;
        }
        String expectedDesc = describeForeignKey(expected) + " ON DELETE CASCADE";
        if (actualFound == null) {
            throw mismatch("Missing foreign key on " + table + " referencing " + referencedTable
                    + " in the current schema: expected (" + expectedDesc + ")");
        }
        throw mismatch("Invalid foreign key on " + table + " referencing " + referencedTable
                + ": expected (" + expectedDesc + ") but found ("
                + describeForeignKey(actualFound.columns()) + ") "
                + describeDeleteRule(actualFound.deleteRule()));
    }

    private static Map<String, TableRef> loadJaTables(Connection connection, JdbcDialect dialect)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String prefix = JdbcSchemaCatalog.TABLE_PREFIX;
        String pattern = escapePattern(storedIdentifier(metadata, prefix), metadata) + "%";
        Map<String, Set<TableRef>> byName = queryScopedTables(connection, metadata, dialect, prefix + "%", pattern);
        Map<String, TableRef> resolved = new LinkedHashMap<>(byName.size());
        for (Map.Entry<String, Set<TableRef>> entry : byName.entrySet()) {
            if (entry.getValue().size() > 1) {
                throw mismatch("Ambiguous table in current schema: " + entry.getKey()
                        + " matches " + entry.getValue());
            }
            resolved.put(entry.getKey(), entry.getValue().iterator().next());
        }
        return resolved;
    }

    private static TableRef requirePreloadedTable(
            Map<String, TableRef> preloaded, DatabaseMetaData metadata, String logicalTable)
            throws SQLException {
        String expected = storedIdentifier(metadata, logicalTable);
        TableRef found = preloaded.get(expected);
        if (found == null) {
            throw mismatch("Missing required table " + expected + " in active schema");
        }
        return found;
    }

    private static Map<String, Set<TableRef>> queryScopedTables(
            Connection connection,
            DatabaseMetaData metadata,
            JdbcDialect dialect,
            String target,
            String tablePattern) throws SQLException {
        String currentCatalog = connection.getCatalog();
        String currentSchema = connection.getSchema();
        boolean catalogPresent = hasText(currentCatalog);
        boolean schemaPresent = hasText(currentSchema);
        if (dialect != JdbcDialect.MYSQL && !schemaPresent) {
            throw mismatch("Cannot resolve table " + target + ": JDBC connection reports no active schema");
        }
        if (dialect == JdbcDialect.MYSQL && !schemaPresent && !catalogPresent) {
            throw mismatch("Cannot resolve table " + target + ": JDBC connection reports no active database namespace");
        }
        String catalogArg = catalogPresent ? currentCatalog : null;
        String schemaPatternArg = dialect == JdbcDialect.MYSQL
                ? (catalogPresent ? null : (schemaPresent ? escapePattern(currentSchema, metadata) : null))
                : escapePattern(currentSchema, metadata);
        Map<String, Set<TableRef>> matches = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getTables(catalogArg, schemaPatternArg, tablePattern, TABLE_TYPES)) {
            while (rows.next()) {
                String candidate = rows.getString("TABLE_NAME");
                if (candidate == null) {
                    continue;
                }
                TableRef ref = new TableRef(rows.getString("TABLE_CAT"), rows.getString("TABLE_SCHEM"), candidate);
                if (inCurrentNamespace(ref, currentCatalog, currentSchema, dialect)) {
                    matches.computeIfAbsent(candidate, ignored -> new LinkedHashSet<>()).add(ref);
                }
            }
        }
        return matches;
    }

    private static boolean inCurrentNamespace(
            TableRef candidate, String currentCatalog, String currentSchema, JdbcDialect dialect) {
        boolean catalogPresent = hasText(currentCatalog);
        boolean schemaPresent = hasText(currentSchema);
        if (catalogPresent && !exactId(candidate.catalog(), currentCatalog)) {
            return false;
        }
        if (schemaPresent) {
            if (hasText(candidate.schema())) {
                return exactId(candidate.schema(), currentSchema);
            }
            if (dialect == JdbcDialect.MYSQL && !catalogPresent) {
                return exactId(candidate.catalog(), currentSchema);
            }
            // MySQL reports databases as catalogs with a null schema; accept both agreeing.
            return dialect == JdbcDialect.MYSQL && catalogPresent && exactId(currentCatalog, currentSchema);
        }
        return dialect == JdbcDialect.MYSQL
                && catalogPresent
                && !hasText(candidate.schema())
                && exactId(candidate.catalog(), currentCatalog);
    }

    private static List<IndexInfo> indexes(DatabaseMetaData metadata, TableRef tableRef) throws SQLException {
        Map<String, MutableIndex> grouped = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getIndexInfo(
                tableRef.catalog(), tableRef.schema(), tableRef.table(), false, false)) {
            while (rows.next()) {
                String rowTable = rows.getString("TABLE_NAME");
                String rowCatalog = rows.getString("TABLE_CAT");
                String rowSchema = rows.getString("TABLE_SCHEM");
                if ((rowTable != null && !exactId(rowTable, tableRef.table()))
                        || (rowCatalog != null && !exactId(rowCatalog, tableRef.catalog()))
                        || (rowSchema != null && !exactId(rowSchema, tableRef.schema()))) {
                    continue;
                }
                String name = rows.getString("INDEX_NAME");
                String column = rows.getString("COLUMN_NAME");
                if (name == null || column == null) {
                    continue;
                }
                String key = normalize(name);
                MutableIndex index = grouped.get(key);
                if (index == null) {
                    index = new MutableIndex(name, rows.getBoolean("NON_UNIQUE"));
                    grouped.put(key, index);
                }
                index.columns.add(new PositionedName(rows.getShort("ORDINAL_POSITION"), normalize(column)));
            }
        }
        List<IndexInfo> result = new ArrayList<>(grouped.size());
        grouped.values().forEach(index -> result.add(index.freeze()));
        return result;
    }

    private static Map<String, ColumnInfo> columns(
            DatabaseMetaData metadata, TableRef tableRef, String table) throws SQLException {
        String schemaPattern = tableRef.schema() == null ? null : escapePattern(tableRef.schema(), metadata);
        String pattern = escapePattern(tableRef.table(), metadata);
        Map<String, ColumnInfo> result = new LinkedHashMap<>();
        try (ResultSet rows = metadata.getColumns(tableRef.catalog(), schemaPattern, pattern, null)) {
            while (rows.next()) {
                if (!isExactTableIdentity(rows, "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", tableRef)) {
                    continue;
                }
                String name = rows.getString("COLUMN_NAME");
                if (name == null) {
                    continue;
                }
                int nullability = rows.getInt("NULLABLE");
                boolean unknown = rows.wasNull() || nullability == DatabaseMetaData.columnNullableUnknown;
                result.putIfAbsent(
                        normalize(name),
                        new ColumnInfo(
                                rows.getString("TYPE_NAME"),
                                rows.getLong("COLUMN_SIZE"),
                                !unknown && nullability == DatabaseMetaData.columnNullable,
                                unknown));
            }
        }
        if (result.isEmpty()) {
            throw mismatch("Missing required table: " + table);
        }
        return result;
    }

    private static void verifyMysqlExactIdentityCollation(
            Connection connection, Map<String, TableRef> resolved) throws SQLException {
        for (TableSpec spec : JdbcSchemaCatalog.tables()) {
            TableRef tableRef = resolved.get(spec.name());
            String schema = hasText(tableRef.schema())
                    ? tableRef.schema()
                    : (hasText(tableRef.catalog()) ? tableRef.catalog() : connection.getCatalog());
            Map<String, CollationRecord> collations = new LinkedHashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(MYSQL_COLLATION_SQL)) {
                statement.setString(1, schema);
                statement.setString(2, tableRef.table());
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String column = rows.getString("COLUMN_NAME");
                        if (column != null) {
                            collations.put(normalize(column), new CollationRecord(
                                    rows.getString("COLLATION_NAME"), rows.getString("PAD_ATTRIBUTE")));
                        }
                    }
                }
            }
            if (collations.isEmpty()) {
                throw mismatch("Cannot verify MySQL identity collation for table: " + spec.name());
            }
            for (ColumnSpec column : spec.columns()) {
                if (!column.isIdentity()) {
                    continue;
                }
                CollationRecord info = collations.get(normalize(column.name()));
                if (info == null || !isNoPadIdentityCollation(info.collationName(), info.padAttribute())) {
                    throw mismatch("Invalid MySQL identity column collation on " + spec.name() + "." + column.name()
                            + ": expected no-pad binary collation utf8mb4_0900_bin but found "
                            + (info == null ? null : info.collationName())
                            + " (PAD_ATTRIBUTE=" + (info == null ? null : info.padAttribute()) + ")");
                }
            }
        }
    }

    /** Converts an unquoted logical identifier into the driver's single reported storage spelling. */
    private static String storedIdentifier(DatabaseMetaData metadata, String logicalIdentifier)
            throws SQLException {
        boolean upper = metadata.storesUpperCaseIdentifiers();
        boolean lower = metadata.storesLowerCaseIdentifiers();
        boolean mixed = metadata.storesMixedCaseIdentifiers();
        if ((upper ? 1 : 0) + (lower ? 1 : 0) + (mixed ? 1 : 0) != 1) {
            throw mismatch("Cannot determine JDBC identifier storage convention for physical table lookup");
        }
        return upper ? logicalIdentifier.toUpperCase(Locale.ROOT)
                : (lower ? logicalIdentifier.toLowerCase(Locale.ROOT) : logicalIdentifier);
    }

    private static String escapePattern(String identifier, DatabaseMetaData metadata) throws SQLException {
        String escape = metadata.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) {
            escape = "\\";
        }
        StringBuilder escaped = new StringBuilder(identifier.length() + 4);
        for (int i = 0; i < identifier.length(); i++) {
            char ch = identifier.charAt(i);
            if (ch == '_' || ch == '%' || escape.indexOf(ch) >= 0) {
                escaped.append(escape);
            }
            escaped.append(ch);
        }
        return escaped.toString();
    }

    private static boolean isExactTableIdentity(
            ResultSet rows, String catCol, String schemCol, String tableCol, TableRef expected)
            throws SQLException {
        return exactId(rows.getString(catCol), expected.catalog())
                && exactId(rows.getString(schemCol), expected.schema())
                && exactId(rows.getString(tableCol), expected.table());
    }

    private static String describeForeignKey(List<ForeignKeyColumn> columns) {
        return String.join(",", columns.stream().map(c -> c.fromColumn() + "->" + c.toColumn()).toList());
    }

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

    private static String normalize(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }

    private static boolean exactId(String actual, String expected) {
        return Objects.equals(actual == null ? "" : actual, expected == null ? "" : expected);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    private static SessionStorageException mismatch(String message) {
        return new SessionStorageException(message, null);
    }

    private static final class MutableIndex {
        private final String name;
        private final boolean nonUnique;
        private final List<PositionedName> columns = new ArrayList<>();

        private MutableIndex(String name, boolean nonUnique) {
            this.name = name;
            this.nonUnique = nonUnique;
        }

        private IndexInfo freeze() {
            return new IndexInfo(name, nonUnique, columns.stream()
                    .sorted(Comparator.comparingInt(PositionedName::position))
                    .map(PositionedName::name)
                    .toList());
        }
    }

    private static final class MutableForeignKey {
        private final List<PositionedFkColumn> columns = new ArrayList<>();
        private int deleteRule = -1;

        private ActualForeignKey freeze() {
            return new ActualForeignKey(columns.stream()
                    .sorted(Comparator.comparingInt(PositionedFkColumn::position))
                    .map(c -> new ForeignKeyColumn(c.fromColumn(), c.toColumn()))
                    .toList(), deleteRule);
        }
    }

    private record PositionedName(short position, String name) {
    }

    private record IndexInfo(String name, boolean nonUnique, List<String> columns) {
        private boolean unique() {
            return !nonUnique;
        }
    }

    private record ColumnInfo(String typeName, long size, boolean nullable, boolean nullabilityUnknown) {
    }

    private record PositionedFkColumn(short position, String fromColumn, String toColumn) {
    }

    private record ActualForeignKey(List<ForeignKeyColumn> columns, int deleteRule) {
    }

    private record CollationRecord(String collationName, String padAttribute) {
    }

    private record TableRef(String catalog, String schema, String table) {
    }
}
