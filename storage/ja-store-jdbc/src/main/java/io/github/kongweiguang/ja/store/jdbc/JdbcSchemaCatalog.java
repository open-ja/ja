/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.ATTACHMENT_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.CHECKPOINT_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.COMPONENT;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.CURRENT_SCHEMA_VERSION;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.ENTRY_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.OPERATION_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.RUN_COMMAND_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.RUN_EVENT_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.RUN_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.SCHEMA_VERSION_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.SESSION_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.SUSPENSION_ITEM_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.SUSPENSION_TABLE;
import static io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema.TOOL_INTENT_TABLE;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Single declarative catalog of all 12 Ja 1.0 JDBC tables, columns, constraints, and indexes.
 *
 * <p>Drives live schema installation, DDL script rendering, MySQL {@code utf8mb4} key-budget
 * estimation, and metadata verification (including identity collation and large-text checks)
 * from one source of truth so dialect SQL and verification never drift.
 *
 * @author kongweiguang
 */
final class JdbcSchemaCatalog {
    /** Shared logical prefix owned by every Ja 1.0 store table. */
    static final String TABLE_PREFIX = "ja_";

    private static final List<String> SESSION_KEY = List.of("tenant_id", "user_id", "session_id");
    private static final List<String> RUN_KEY = List.of("tenant_id", "user_id", "session_id", "run_id");
    private static final List<String> ENTRY_KEY = List.of("tenant_id", "user_id", "session_id", "entry_id");
    private static final List<String> SUSPENSION_KEY =
            List.of("tenant_id", "user_id", "session_id", "run_id", "batch_id");

    /** Ordered in FK-safe installation sequence from root tables to leaves. */
    private static final List<TableSpec> TABLES = List.of(
            table(SCHEMA_VERSION_TABLE, List.of(
                    str("component", 64, false), i32("schema_version", false), i64("installed_at_ms", false)),
                    List.of("component"), List.of(), List.of(), List.of()),
            table(SESSION_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    i64("version", false), str("tip_entry_id", 128, true), str("active_run_id", 128, true),
                    str("title", 255, true), text("metadata_json", false),
                    i64("created_at_ms", false), i64("updated_at_ms", false), i64("archived_at_ms", true)),
                    SESSION_KEY, List.of(), List.of(), List.of(
                            idx("idx_ja_session_tenant_user_updated", "tenant_id", "user_id", "updated_at_ms"),
                            idx("idx_ja_session_updated", "updated_at_ms"),
                            idx("idx_ja_session_archived", "archived_at_ms", "tenant_id", "user_id", "session_id"))),
            table(ENTRY_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("entry_id", 128, false), str("parent_id", 128, true), i64("revision", false),
                    str("entry_kind", 64, false), text("payload_json", false), i64("created_at_ms", false)),
                    ENTRY_KEY, List.of(uk("uk_ja_entry_revision", "tenant_id", "user_id", "session_id", "revision")),
                    List.of(fk("fk_ja_entry_session", SESSION_TABLE, SESSION_KEY)), List.of()),
            table(ATTACHMENT_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("attachment_id", 128, false), str("entry_id", 128, false), i32("block_index", false),
                    str("modality", 32, false), str("mime_type", 128, false), str("file_name", 255, true),
                    i64("size_bytes", false), str("sha256", 64, false), str("storage_key", 512, false),
                    i64("created_at_ms", false)),
                    List.of("tenant_id", "user_id", "session_id", "attachment_id"),
                    List.of(uk("uk_ja_attachment_entry_block", "tenant_id", "user_id", "session_id", "entry_id", "block_index")),
                    List.of(fk("fk_ja_attachment_entry", ENTRY_TABLE, ENTRY_KEY)), List.of()),
            table(OPERATION_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("operation_key", 128, false), str("request_fingerprint", 128, false),
                    str("run_id", 128, false), i64("created_at_ms", false)),
                    List.of("tenant_id", "user_id", "session_id", "operation_key"), List.of(),
                    List.of(fk("fk_ja_operation_session", SESSION_TABLE, SESSION_KEY)), List.of()),
            table(RUN_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), str("run_state", 32, false), str("execution_phase", 32, false),
                    i64("run_revision", false), str("owner_id", 128, true), i64("generation", false),
                    i64("lease_until_ms", true),
                    // Contractually nullable for entryless accounting-only runs (e.g. non-applied compactions).
                    reqNullStr("first_entry_id", 128), str("final_entry_id", 128, true),
                    str("parent_session_id", 128, true), str("parent_run_id", 128, true), i32("subrun_depth", false),
                    str("output_contract_id", 128, true), str("output_contract_fingerprint", 128, true),
                    text("profile_json", false), text("accounting_json", false),
                    str("estimated_cost_currency", 16, true), dec("estimated_cost_amount", true),
                    text("terminal_result_json", true), str("error_code", 64, true), text("error_message", true),
                    text("cancellation_json", true), i64("created_at_ms", false), i64("updated_at_ms", false),
                    i64("completed_at_ms", true)),
                    RUN_KEY, List.of(), List.of(fk("fk_ja_run_session", SESSION_TABLE, SESSION_KEY)), List.of(
                            idx("idx_ja_run_recovery", "run_state", "lease_until_ms", "run_id"),
                            idx("idx_ja_run_parent", "tenant_id", "user_id", "parent_session_id", "parent_run_id"),
                            idx("idx_ja_run_session_state", "tenant_id", "user_id", "session_id", "run_state"),
                            idx("idx_ja_run_cost", "estimated_cost_currency", "estimated_cost_amount"))),
            table(CHECKPOINT_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), i64("revision", false), text("payload_json", false),
                    i64("updated_at_ms", false)),
                    RUN_KEY, List.of(), List.of(fk("fk_ja_checkpoint_run", RUN_TABLE, RUN_KEY)), List.of()),
            table(TOOL_INTENT_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), str("batch_id", 64, false), i32("call_index", false),
                    str("tool_call_id", 128, false), str("tool_name", 255, false),
                    // 191 chars keeps utf8mb4 unique keys well inside InnoDB's 3072-byte limit.
                    str("execution_key", 191, false), str("intent_state", 32, false),
                    i32("attempt", false), i64("generation", false), text("arguments_json", false),
                    str("tool_fingerprint", 128, false), str("replay_policy", 32, false),
                    text("result_json", true), text("projected_result_json", true),
                    str("resolution_actor", 128, true), text("resolution_reason", true),
                    text("tool_origin_json", false), i64("created_at_ms", false), i64("updated_at_ms", false)),
                    List.of("tenant_id", "user_id", "session_id", "run_id", "batch_id", "call_index"),
                    List.of(uk("uk_ja_tool_intent_exec_key", "tenant_id", "user_id", "session_id", "execution_key")),
                    List.of(fk("fk_ja_tool_intent_run", RUN_TABLE, RUN_KEY)),
                    List.of(idx("idx_ja_tool_intent_session_state", "tenant_id", "user_id", "session_id", "intent_state"))),
            table(SUSPENSION_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), str("batch_id", 64, false), i64("revision", false),
                    str("suspension_state", 32, false), i64("created_at_ms", false),
                    i64("updated_at_ms", false), i64("ready_at_ms", true)),
                    SUSPENSION_KEY, List.of(), List.of(fk("fk_ja_suspension_run", RUN_TABLE, RUN_KEY)),
                    List.of(idx("idx_ja_suspension_session_state", "tenant_id", "user_id", "session_id", "suspension_state"))),
            table(SUSPENSION_ITEM_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), str("batch_id", 64, false), str("item_id", 64, false),
                    i32("ordinal", false), str("intent_id", 191, true), str("item_kind", 32, false),
                    str("item_state", 32, false), i64("expires_at_ms", true), text("request_json", false),
                    text("answer_json", true), str("actor", 128, true), str("operation_key", 128, true),
                    i64("created_at_ms", false), i64("decided_at_ms", true), i64("updated_at_ms", false)),
                    List.of("tenant_id", "user_id", "session_id", "run_id", "batch_id", "item_id"),
                    List.of(
                            uk("uk_ja_suspension_item_ordinal", "tenant_id", "user_id", "session_id", "run_id", "batch_id", "ordinal"),
                            uk("uk_ja_suspension_item_opkey", "tenant_id", "user_id", "session_id", "run_id", "batch_id", "operation_key")),
                    List.of(fk("fk_ja_suspension_item_batch", SUSPENSION_TABLE, SUSPENSION_KEY)),
                    List.of(
                            idx("idx_ja_suspension_item_due", "item_state", "expires_at_ms"),
                            idx("idx_ja_suspension_item_kind_state", "item_kind", "item_state", "item_id"))),
            table(RUN_EVENT_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), i64("event_cursor", false), str("event_type", 64, false),
                    str("entry_id", 128, true), text("payload_json", false), i64("created_at_ms", false)),
                    List.of("tenant_id", "user_id", "session_id", "run_id", "event_cursor"),
                    List.of(), List.of(fk("fk_ja_run_event_run", RUN_TABLE, RUN_KEY)), List.of()),
            table(RUN_COMMAND_TABLE, List.of(
                    str("tenant_id", 128, false), str("user_id", 128, false), str("session_id", 128, false),
                    str("run_id", 128, false), str("command_id", 128, false), str("command_kind", 32, false),
                    str("operation_key", 128, false), text("payload_json", true), str("actor", 128, true),
                    text("reason", true), i64("created_at_ms", false), i64("consumed_at_ms", true)),
                    List.of("tenant_id", "user_id", "session_id", "run_id", "command_id"),
                    List.of(uk("uk_ja_run_command_opkey", "tenant_id", "user_id", "session_id", "run_id", "operation_key")),
                    List.of(fk("fk_ja_run_command_run", RUN_TABLE, RUN_KEY)),
                    List.of(idx("idx_ja_run_command_pending", "tenant_id", "user_id", "session_id", "run_id", "consumed_at_ms", "command_kind", "created_at_ms"))));

    private static final Map<String, TableSpec> TABLES_BY_NAME = indexTables(TABLES);
    private static final List<String> ALL_TABLES = TABLES.stream().map(TableSpec::name).toList();

    private JdbcSchemaCatalog() {
    }

    /** Returns all declared table specifications in FK-safe installation order. */
    static List<TableSpec> tables() {
        return TABLES;
    }

    /** Returns the immutable list of all 12 Ja 1.0 schema table names in FK-safe order. */
    static List<String> allTables() {
        return ALL_TABLES;
    }

    /** Renders a complete, deterministic DDL script for {@code dialect} from {@link #TABLES}. */
    static String ddlScript(JdbcDialect dialect) {
        Objects.requireNonNull(dialect, "dialect");
        StringBuilder script = new StringBuilder(4096)
                .append("-- Ja 1.0 Agent Store DDL (").append(dialect.name()).append(")\n")
                .append("-- Component: ").append(COMPONENT)
                .append(", schema_version: ").append(CURRENT_SCHEMA_VERSION).append("\n\n");
        for (TableSpec spec : TABLES) {
            String createSql = createTableSql(dialect, spec.name());
            script.append(createSql.endsWith("\n") ? createSql.substring(0, createSql.length() - 1) : createSql)
                    .append(";\n\n");
        }
        for (TableSpec spec : TABLES) {
            for (IndexSpec index : spec.indexes()) {
                if (!dialect.supportsCreateIndexIfNotExists()) {
                    script.append("-- MySQL index creation is non-idempotent; run once on a fresh schema.\n");
                }
                script.append(index.createSql(dialect, spec.name())).append(";\n");
            }
        }
        return script.append('\n')
                .append("-- Replace installed_at_ms (0) with deployment epoch millis if desired.\n")
                .append(schemaVersionSeedSql(dialect)).append('\n')
                .toString();
    }

    /** Builds one {@code CREATE TABLE IF NOT EXISTS} statement for the selected dialect. */
    static String createTableSql(JdbcDialect dialect, String table) {
        Objects.requireNonNull(dialect, "dialect");
        TableSpec spec = TABLES_BY_NAME.get(table);
        if (spec == null) {
            throw new IllegalArgumentException("Unknown schema table: " + table);
        }
        List<String> items = new ArrayList<>(
                spec.columns().size() + 1 + spec.uniqueConstraints().size() + spec.foreignKeys().size());
        for (ColumnSpec column : spec.columns()) {
            items.add("    " + column.ddl(dialect));
        }
        items.add("    PRIMARY KEY (" + String.join(", ", spec.primaryKey()) + ")");
        for (UniqueSpec unique : spec.uniqueConstraints()) {
            items.add("    CONSTRAINT " + unique.name() + " UNIQUE (" + String.join(", ", unique.columns()) + ")");
        }
        for (ForeignKeySpec fk : spec.foreignKeys()) {
            items.add("    CONSTRAINT " + fk.name()
                    + " FOREIGN KEY (" + String.join(", ", fk.fromColumns()) + ")"
                    + " REFERENCES " + fk.referencedTable()
                    + " (" + String.join(", ", fk.toColumns()) + ") ON DELETE CASCADE");
        }
        return "CREATE TABLE IF NOT EXISTS " + spec.name() + " (\n"
                + String.join(",\n", items) + "\n)" + dialect.tableOptions() + '\n';
    }

    /**
     * Estimates conservative worst-case MySQL 8.4 InnoDB {@code utf8mb4} byte length for every
     * primary key, unique constraint, and secondary index across all tables.
     */
    static Map<String, Integer> mysqlIndexKeyByteLengths() {
        Map<String, Integer> lengths = new LinkedHashMap<>();
        for (TableSpec spec : TABLES) {
            lengths.put(spec.name() + ".PK", estimateMysqlKeyBytes(spec, spec.primaryKey()));
            for (UniqueSpec unique : spec.uniqueConstraints()) {
                lengths.put(spec.name() + "." + unique.name(), estimateMysqlKeyBytes(spec, unique.columns()));
            }
            for (IndexSpec index : spec.indexes()) {
                lengths.put(spec.name() + "." + index.name(), estimateMysqlKeyBytes(spec, index.columns()));
            }
        }
        return Map.copyOf(lengths);
    }

    private static int estimateMysqlKeyBytes(TableSpec table, List<String> keyColumns) {
        Map<String, ColumnSpec> byName = table.columnsByName();
        int total = 0;
        for (String name : keyColumns) {
            ColumnSpec column = byName.get(name);
            if (column == null) {
                throw new IllegalStateException("Unknown index column " + table.name() + "." + name);
            }
            total += switch (column.kind()) {
                case VARCHAR -> column.width() * JdbcDialect.MYSQL_UTF8MB4_BYTES_PER_CHAR + 2;
                case BIGINT -> 8;
                case INT -> 4;
                case DECIMAL -> 15;
                case LARGE_TEXT -> throw new IllegalStateException(
                        "Unbounded column cannot be indexed without prefix: " + table.name() + "." + name);
                default -> throw new IllegalStateException("Unexpected column kind: " + column.kind());
            };
            if (column.nullable()) {
                total += 1;
            }
        }
        return total;
    }

    private static String schemaVersionSeedSql(JdbcDialect dialect) {
        return switch (dialect) {
            case H2 -> "MERGE INTO " + SCHEMA_VERSION_TABLE
                    + " (component, schema_version, installed_at_ms) KEY (component) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0);";
            case POSTGRESQL -> "INSERT INTO " + SCHEMA_VERSION_TABLE
                    + " (component, schema_version, installed_at_ms) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0)"
                    + " ON CONFLICT (component) DO UPDATE SET"
                    + " schema_version = EXCLUDED.schema_version, installed_at_ms = EXCLUDED.installed_at_ms;";
            case MYSQL -> "INSERT INTO " + SCHEMA_VERSION_TABLE
                    + " (component, schema_version, installed_at_ms) VALUES ('"
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0) AS new_row"
                    + " ON DUPLICATE KEY UPDATE"
                    + " schema_version = new_row.schema_version, installed_at_ms = new_row.installed_at_ms;";
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
    }

    private static Map<String, TableSpec> indexTables(List<TableSpec> tables) {
        Map<String, TableSpec> map = new LinkedHashMap<>();
        for (TableSpec spec : tables) {
            map.put(spec.name(), spec);
        }
        return Map.copyOf(map);
    }

    private static ColumnSpec str(String name, int width, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.VARCHAR, width, nullable, false);
    }

    private static ColumnSpec reqNullStr(String name, int width) {
        return new ColumnSpec(name, ColumnKind.VARCHAR, width, true, true);
    }

    private static ColumnSpec i64(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.BIGINT, 0, nullable, false);
    }

    private static ColumnSpec i32(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.INT, 0, nullable, false);
    }

    private static ColumnSpec dec(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.DECIMAL, 0, nullable, false);
    }

    private static ColumnSpec text(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.LARGE_TEXT, 0, nullable, false);
    }

    private static UniqueSpec uk(String name, String... columns) {
        return new UniqueSpec(name, List.of(columns));
    }

    private static IndexSpec idx(String name, String... columns) {
        return new IndexSpec(name, List.of(columns));
    }

    private static ForeignKeySpec fk(String name, String referencedTable, List<String> columns) {
        return new ForeignKeySpec(
                name, referencedTable, columns.stream().map(c -> new ForeignKeyColumn(c, c)).toList());
    }

    private static TableSpec table(
            String name,
            List<ColumnSpec> columns,
            List<String> primaryKey,
            List<UniqueSpec> uniqueConstraints,
            List<ForeignKeySpec> foreignKeys,
            List<IndexSpec> indexes) {
        return new TableSpec(name, columns, primaryKey, uniqueConstraints, foreignKeys, indexes);
    }

    /** Physical column families mapped onto dialect-specific DDL types. */
    enum ColumnKind {
        VARCHAR,
        BIGINT,
        INT,
        DECIMAL,
        LARGE_TEXT
    }

    /** Declarative column specification shared by DDL generation, verification, and key sizing. */
    record ColumnSpec(String name, ColumnKind kind, int width, boolean nullable, boolean requireNullable) {
        ColumnSpec {
            if (requireNullable && !nullable) {
                throw new IllegalArgumentException(
                        "Column " + name + " cannot require nullable when declared NOT NULL");
            }
        }

        /** Returns whether this column participates in exact tenant, entity, or key identity. */
        boolean isIdentity() {
            String normalized = name.toLowerCase(Locale.ROOT);
            return normalized.equals("id")
                    || normalized.equals("component")
                    || normalized.endsWith("_id")
                    || normalized.endsWith("_key");
        }

        /** Renders this column's portable SQL declaration for {@code dialect}. */
        String ddl(JdbcDialect dialect) {
            String type = switch (kind) {
                case VARCHAR -> "VARCHAR(" + width + ")";
                case BIGINT -> "BIGINT";
                case INT -> "INT";
                case DECIMAL -> "DECIMAL(32, 12)";
                case LARGE_TEXT -> dialect.largeJsonType();
                default -> throw new IllegalStateException("Unexpected column kind: " + kind);
            };
            return name + ' ' + type + (nullable ? "" : " NOT NULL");
        }
    }

    /** Declarative unique constraint specification. */
    record UniqueSpec(String name, List<String> columns) {
        UniqueSpec {
            columns = List.copyOf(columns);
        }
    }

    /** Declarative non-unique secondary index specification. */
    record IndexSpec(String name, List<String> columns) {
        IndexSpec {
            columns = List.copyOf(columns);
        }

        /** Builds the portable CREATE INDEX statement (idempotent when supported by {@code dialect}). */
        String createSql(JdbcDialect dialect, String table) {
            String keyword = dialect.supportsCreateIndexIfNotExists() ? "CREATE INDEX IF NOT EXISTS " : "CREATE INDEX ";
            return keyword + name + " ON " + table + " (" + String.join(", ", columns) + ")";
        }
    }

    /** Declarative composite foreign key specification enforcing ON DELETE CASCADE. */
    record ForeignKeySpec(String name, String referencedTable, List<ForeignKeyColumn> columns) {
        ForeignKeySpec {
            columns = List.copyOf(columns);
        }

        List<String> fromColumns() {
            return columns.stream().map(ForeignKeyColumn::fromColumn).toList();
        }

        List<String> toColumns() {
            return columns.stream().map(ForeignKeyColumn::toColumn).toList();
        }
    }

    /** Normalized source-to-target column mapping of one imported foreign key. */
    record ForeignKeyColumn(String fromColumn, String toColumn) {
    }

    /** Complete declarative specification for one Ja 1.0 schema table. */
    record TableSpec(
            String name,
            List<ColumnSpec> columns,
            List<String> primaryKey,
            List<UniqueSpec> uniqueConstraints,
            List<ForeignKeySpec> foreignKeys,
            List<IndexSpec> indexes) {
        TableSpec {
            columns = List.copyOf(columns);
            primaryKey = List.copyOf(primaryKey);
            uniqueConstraints = List.copyOf(uniqueConstraints);
            foreignKeys = List.copyOf(foreignKeys);
            indexes = List.copyOf(indexes);
        }

        Map<String, ColumnSpec> columnsByName() {
            Map<String, ColumnSpec> byName = new LinkedHashMap<>();
            for (ColumnSpec column : columns) {
                byName.put(column.name(), column);
            }
            return byName;
        }
    }
}
