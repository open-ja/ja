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
import java.util.Map;
import java.util.Objects;

/**
 * Declarative table, column, constraint, and index catalog for the Ja 1.0 JDBC schema.
 *
 * <p>Keeping a single catalog shared by live schema installation, DDL script rendering, MySQL
 * {@code utf8mb4} key-budget estimation, and metadata verification eliminates schema drift across
 * dialects without introducing runtime migration patches.
 *
 * @author kongweiguang
 */
final class JdbcSchemaCatalog {
    private static final int COMPONENT_WIDTH = 64;
    private static final int TENANT_ID_WIDTH = 128;
    private static final int USER_ID_WIDTH = 128;
    private static final int SESSION_ID_WIDTH = 128;
    private static final int RUN_ID_WIDTH = 128;
    private static final int ENTRY_ID_WIDTH = 128;
    private static final int ATTACHMENT_ID_WIDTH = 128;
    private static final int BATCH_ID_WIDTH = 64;
    private static final int ITEM_ID_WIDTH = 64;
    private static final int OPERATION_KEY_WIDTH = 128;
    private static final int EXECUTION_KEY_WIDTH = 191;
    private static final int INTENT_ID_WIDTH = 191;
    private static final int TOOL_CALL_ID_WIDTH = 128;
    private static final int TOOL_NAME_WIDTH = 255;
    private static final int FINGERPRINT_WIDTH = 128;
    private static final int SHA256_WIDTH = 64;
    private static final int STATE_WIDTH = 32;
    private static final int KIND_WIDTH = 64;
    private static final int CODE_WIDTH = 64;
    private static final int ACTOR_WIDTH = 128;
    private static final int CURRENCY_WIDTH = 16;
    private static final int TITLE_WIDTH = 255;
    private static final int MIME_WIDTH = 128;
    private static final int FILE_NAME_WIDTH = 255;
    private static final int STORAGE_KEY_WIDTH = 512;

    private static final List<ColumnSpec> SCHEMA_VERSION_COLUMNS = List.of(
            varchar("component", COMPONENT_WIDTH, false),
            integer("schema_version", false),
            bigint("installed_at_ms", false));

    private static final List<ColumnSpec> SESSION_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            bigint("version", false),
            varchar("tip_entry_id", ENTRY_ID_WIDTH, true),
            varchar("active_run_id", RUN_ID_WIDTH, true),
            varchar("title", TITLE_WIDTH, true),
            largeJson("metadata_json", false),
            bigint("created_at_ms", false),
            bigint("updated_at_ms", false),
            bigint("archived_at_ms", true));

    private static final List<ColumnSpec> ENTRY_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("entry_id", ENTRY_ID_WIDTH, false),
            varchar("parent_id", ENTRY_ID_WIDTH, true),
            bigint("revision", false),
            varchar("entry_kind", KIND_WIDTH, false),
            largeJson("payload_json", false),
            bigint("created_at_ms", false));

    private static final List<ColumnSpec> ATTACHMENT_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("attachment_id", ATTACHMENT_ID_WIDTH, false),
            varchar("entry_id", ENTRY_ID_WIDTH, false),
            integer("block_index", false),
            varchar("modality", STATE_WIDTH, false),
            varchar("mime_type", MIME_WIDTH, false),
            varchar("file_name", FILE_NAME_WIDTH, true),
            bigint("size_bytes", false),
            varchar("sha256", SHA256_WIDTH, false),
            varchar("storage_key", STORAGE_KEY_WIDTH, false),
            bigint("created_at_ms", false));

    private static final List<ColumnSpec> OPERATION_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("operation_key", OPERATION_KEY_WIDTH, false),
            varchar("request_fingerprint", FINGERPRINT_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            bigint("created_at_ms", false));

    private static final List<ColumnSpec> RUN_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            varchar("run_state", STATE_WIDTH, false),
            varchar("execution_phase", STATE_WIDTH, false),
            bigint("run_revision", false),
            varchar("owner_id", ACTOR_WIDTH, true),
            bigintWithDefault("generation", "0"),
            bigint("lease_until_ms", true),
            // Contractually nullable to support entryless accounting-only runs (e.g. billable
            // non-applied manual compactions).
            varcharRequiredNullable("first_entry_id", ENTRY_ID_WIDTH),
            varchar("final_entry_id", ENTRY_ID_WIDTH, true),
            varchar("parent_session_id", SESSION_ID_WIDTH, true),
            varchar("parent_run_id", RUN_ID_WIDTH, true),
            integer("subrun_depth", false),
            varchar("output_contract_id", ENTRY_ID_WIDTH, true),
            varchar("output_contract_fingerprint", FINGERPRINT_WIDTH, true),
            largeJson("profile_json", false),
            largeJson("accounting_json", false),
            varchar("estimated_cost_currency", CURRENCY_WIDTH, true),
            decimal("estimated_cost_amount", true),
            largeJson("terminal_result_json", true),
            varchar("error_code", CODE_WIDTH, true),
            largeText("error_message", true),
            largeJson("cancellation_json", true),
            bigint("created_at_ms", false),
            bigint("updated_at_ms", false),
            bigint("completed_at_ms", true));

    private static final List<ColumnSpec> CHECKPOINT_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            bigint("revision", false),
            varchar("expected_tip_entry_id", ENTRY_ID_WIDTH, true),
            integer("turn_index", false),
            varchar("assistant_entry_id", ENTRY_ID_WIDTH, true),
            varchar("batch_id", BATCH_ID_WIDTH, true),
            largeJson("payload_json", false),
            bigint("updated_at_ms", false));

    private static final List<ColumnSpec> TOOL_INTENT_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            varchar("batch_id", BATCH_ID_WIDTH, false),
            integer("call_index", false),
            varchar("tool_call_id", TOOL_CALL_ID_WIDTH, false),
            varchar("tool_name", TOOL_NAME_WIDTH, false),
            varchar("execution_key", EXECUTION_KEY_WIDTH, false),
            varchar("intent_state", STATE_WIDTH, false),
            integer("attempt", false),
            bigint("generation", false),
            largeJson("arguments_json", false),
            varchar("tool_fingerprint", FINGERPRINT_WIDTH, false),
            varchar("replay_policy", STATE_WIDTH, false),
            largeJson("result_json", true),
            varchar("resolution_actor", ACTOR_WIDTH, true),
            largeText("resolution_reason", true),
            largeJson("tool_origin_json", true),
            bigint("created_at_ms", false),
            bigint("updated_at_ms", false));

    private static final List<ColumnSpec> SUSPENSION_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            varchar("batch_id", BATCH_ID_WIDTH, false),
            bigint("revision", false),
            varchar("suspension_state", STATE_WIDTH, false),
            bigint("created_at_ms", false),
            bigint("updated_at_ms", false),
            bigint("ready_at_ms", true));

    private static final List<ColumnSpec> SUSPENSION_ITEM_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            varchar("batch_id", BATCH_ID_WIDTH, false),
            varchar("item_id", ITEM_ID_WIDTH, false),
            integer("ordinal", false),
            varchar("intent_id", INTENT_ID_WIDTH, true),
            varchar("item_kind", STATE_WIDTH, false),
            varchar("item_state", STATE_WIDTH, false),
            bigint("expires_at_ms", true),
            largeJson("request_json", false),
            largeJson("answer_json", true),
            varchar("actor", ACTOR_WIDTH, true),
            varchar("operation_key", OPERATION_KEY_WIDTH, true),
            bigint("created_at_ms", false),
            bigint("decided_at_ms", true),
            bigint("updated_at_ms", false));

    private static final List<ColumnSpec> RUN_EVENT_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            bigint("event_cursor", false),
            varchar("event_type", KIND_WIDTH, false),
            varchar("entry_id", ENTRY_ID_WIDTH, true),
            largeJson("payload_json", false),
            bigint("created_at_ms", false));

    private static final List<ColumnSpec> RUN_COMMAND_COLUMNS = List.of(
            varchar("tenant_id", TENANT_ID_WIDTH, false),
            varchar("user_id", USER_ID_WIDTH, false),
            varchar("session_id", SESSION_ID_WIDTH, false),
            varchar("run_id", RUN_ID_WIDTH, false),
            varchar("command_id", ENTRY_ID_WIDTH, false),
            varchar("command_kind", STATE_WIDTH, false),
            varchar("operation_key", OPERATION_KEY_WIDTH, false),
            largeJson("payload_json", true),
            varchar("actor", ACTOR_WIDTH, true),
            largeText("reason", true),
            bigint("created_at_ms", false),
            bigint("consumed_at_ms", true));

    private static final List<String> SESSION_KEY_COLS =
            List.of("tenant_id", "user_id", "session_id");
    private static final List<String> RUN_KEY_COLS =
            List.of("tenant_id", "user_id", "session_id", "run_id");
    private static final List<String> ENTRY_KEY_COLS =
            List.of("tenant_id", "user_id", "session_id", "entry_id");
    private static final List<String> SUSPENSION_KEY_COLS =
            List.of("tenant_id", "user_id", "session_id", "run_id", "batch_id");

    /** Ordered in FK-safe installation sequence from roots to leaf tables. */
    private static final List<TableSpec> TABLES = List.of(
            new TableSpec(
                    SCHEMA_VERSION_TABLE,
                    SCHEMA_VERSION_COLUMNS,
                    List.of("component"),
                    List.of(),
                    List.of(),
                    List.of()),
            new TableSpec(
                    SESSION_TABLE,
                    SESSION_COLUMNS,
                    SESSION_KEY_COLS,
                    List.of(),
                    List.of(),
                    List.of(
                            new IndexSpec(
                                    "idx_ja_session_tenant_user_updated",
                                    List.of("tenant_id", "user_id", "updated_at_ms")),
                            new IndexSpec(
                                    "idx_ja_session_archived",
                                    List.of("archived_at_ms", "updated_at_ms")))),
            new TableSpec(
                    ENTRY_TABLE,
                    ENTRY_COLUMNS,
                    ENTRY_KEY_COLS,
                    List.of(new UniqueSpec(
                            "uk_ja_entry_revision",
                            List.of("tenant_id", "user_id", "session_id", "revision"))),
                    List.of(sameNameFk("fk_ja_entry_session", SESSION_TABLE, SESSION_KEY_COLS)),
                    List.of(new IndexSpec(
                            "idx_ja_entry_parent",
                            List.of("tenant_id", "user_id", "session_id", "parent_id")))),
            new TableSpec(
                    ATTACHMENT_TABLE,
                    ATTACHMENT_COLUMNS,
                    List.of("tenant_id", "user_id", "session_id", "attachment_id"),
                    List.of(new UniqueSpec(
                            "uk_ja_attachment_entry_block",
                            List.of("tenant_id", "user_id", "session_id",
                                    "entry_id", "block_index"))),
                    List.of(sameNameFk("fk_ja_attachment_entry", ENTRY_TABLE, ENTRY_KEY_COLS)),
                    List.of()),
            new TableSpec(
                    OPERATION_TABLE,
                    OPERATION_COLUMNS,
                    List.of("tenant_id", "user_id", "session_id", "operation_key"),
                    List.of(),
                    List.of(sameNameFk("fk_ja_operation_session", SESSION_TABLE, SESSION_KEY_COLS)),
                    List.of()),
            new TableSpec(
                    RUN_TABLE,
                    RUN_COLUMNS,
                    RUN_KEY_COLS,
                    List.of(),
                    List.of(sameNameFk("fk_ja_run_session", SESSION_TABLE, SESSION_KEY_COLS)),
                    List.of(
                            new IndexSpec(
                                    "idx_ja_run_recovery",
                                    List.of("run_state", "lease_until_ms", "run_id")),
                            new IndexSpec(
                                    "idx_ja_run_parent",
                                    List.of("tenant_id", "user_id",
                                            "parent_session_id", "parent_run_id")),
                            new IndexSpec(
                                    "idx_ja_run_session_state",
                                    List.of("tenant_id", "user_id", "session_id", "run_state")),
                            new IndexSpec(
                                    "idx_ja_run_cost",
                                    List.of("estimated_cost_currency", "estimated_cost_amount")))),
            new TableSpec(
                    CHECKPOINT_TABLE,
                    CHECKPOINT_COLUMNS,
                    RUN_KEY_COLS,
                    List.of(),
                    List.of(sameNameFk("fk_ja_checkpoint_run", RUN_TABLE, RUN_KEY_COLS)),
                    List.of()),
            new TableSpec(
                    TOOL_INTENT_TABLE,
                    TOOL_INTENT_COLUMNS,
                    List.of("tenant_id", "user_id", "session_id",
                            "run_id", "batch_id", "call_index"),
                    List.of(new UniqueSpec(
                            "uk_ja_tool_intent_exec_key",
                            List.of("tenant_id", "user_id", "session_id", "execution_key"))),
                    List.of(sameNameFk("fk_ja_tool_intent_run", RUN_TABLE, RUN_KEY_COLS)),
                    List.of(new IndexSpec(
                            "idx_ja_tool_intent_state",
                            List.of("intent_state", "updated_at_ms")))),
            new TableSpec(
                    SUSPENSION_TABLE,
                    SUSPENSION_COLUMNS,
                    SUSPENSION_KEY_COLS,
                    List.of(),
                    List.of(sameNameFk("fk_ja_suspension_run", RUN_TABLE, RUN_KEY_COLS)),
                    List.of(new IndexSpec(
                            "idx_ja_suspension_runnable",
                            List.of("suspension_state", "ready_at_ms", "batch_id")))),
            new TableSpec(
                    SUSPENSION_ITEM_TABLE,
                    SUSPENSION_ITEM_COLUMNS,
                    List.of("tenant_id", "user_id", "session_id",
                            "run_id", "batch_id", "item_id"),
                    List.of(
                            new UniqueSpec(
                                    "uk_ja_suspension_item_ordinal",
                                    List.of("tenant_id", "user_id", "session_id",
                                            "run_id", "batch_id", "ordinal")),
                            new UniqueSpec(
                                    "uk_ja_suspension_item_opkey",
                                    List.of("tenant_id", "user_id", "session_id",
                                            "run_id", "batch_id", "operation_key"))),
                    List.of(sameNameFk(
                            "fk_ja_suspension_item_batch",
                            SUSPENSION_TABLE,
                            SUSPENSION_KEY_COLS)),
                    List.of(
                            new IndexSpec(
                                    "idx_ja_suspension_item_due",
                                    List.of("item_state", "expires_at_ms")),
                            new IndexSpec(
                                    "idx_ja_suspension_item_kind_state",
                                    List.of("item_kind", "item_state", "item_id")))),
            new TableSpec(
                    RUN_EVENT_TABLE,
                    RUN_EVENT_COLUMNS,
                    List.of("tenant_id", "user_id", "session_id", "run_id", "event_cursor"),
                    List.of(),
                    List.of(sameNameFk("fk_ja_run_event_run", RUN_TABLE, RUN_KEY_COLS)),
                    List.of(new IndexSpec(
                            "idx_ja_run_event_created",
                            List.of("created_at_ms")))),
            new TableSpec(
                    RUN_COMMAND_TABLE,
                    RUN_COMMAND_COLUMNS,
                    List.of("tenant_id", "user_id", "session_id", "run_id", "command_id"),
                    List.of(new UniqueSpec(
                            "uk_ja_run_command_opkey",
                            List.of("tenant_id", "user_id", "session_id",
                                    "run_id", "operation_key"))),
                    List.of(sameNameFk("fk_ja_run_command_run", RUN_TABLE, RUN_KEY_COLS)),
                    List.of(new IndexSpec(
                            "idx_ja_run_command_pending",
                            List.of("tenant_id", "user_id", "session_id",
                                    "run_id", "consumed_at_ms", "command_kind",
                                    "created_at_ms")))));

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

    /**
     * Renders a complete, deterministic DDL script for {@code dialect} directly from the
     * declarative {@link TableSpec} catalog.
     */
    static String ddlScript(JdbcDialect dialect) {
        Objects.requireNonNull(dialect, "dialect");
        StringBuilder script = new StringBuilder(4096);
        script.append("-- Ja 1.0 Agent Store DDL (").append(dialect.name()).append(")\n");
        script.append("-- Component: ").append(COMPONENT)
                .append(", schema_version: ").append(CURRENT_SCHEMA_VERSION).append("\n\n");
        for (TableSpec table : TABLES) {
            String createSql = createTableSql(dialect, table.name());
            script.append(stripTrailingNewline(createSql)).append(";\n\n");
        }
        for (TableSpec table : TABLES) {
            for (IndexSpec index : table.indexes()) {
                String createSql = index.createSql(table.name());
                if (dialect.supportsCreateIndexIfNotExists()) {
                    int marker = createSql.indexOf("CREATE INDEX ");
                    createSql = createSql.substring(0, marker + "CREATE INDEX ".length())
                            + "IF NOT EXISTS "
                            + createSql.substring(marker + "CREATE INDEX ".length());
                } else {
                    script.append("-- MySQL index creation is non-idempotent; ")
                            .append("run once on a fresh schema.\n");
                }
                script.append(createSql).append(";\n");
            }
        }
        script.append('\n');
        script.append("-- Replace installed_at_ms (0) with deployment epoch millis if desired.\n");
        script.append(schemaVersionSeedSql(dialect)).append('\n');
        return script.toString();
    }

    /**
     * Builds one {@code CREATE TABLE IF NOT EXISTS} DDL statement for the selected dialect.
     */
    static String createTableSql(JdbcDialect dialect, String table) {
        Objects.requireNonNull(dialect, "dialect");
        TableSpec spec = TABLES_BY_NAME.get(table);
        if (spec == null) {
            throw new IllegalArgumentException("Unknown schema table: " + table);
        }
        StringBuilder sql = new StringBuilder(512);
        sql.append("CREATE TABLE IF NOT EXISTS ").append(spec.name()).append(" (\n");
        List<String> items = new ArrayList<>(
                spec.columns().size() + 1 + spec.uniqueConstraints().size()
                        + spec.foreignKeys().size());
        for (ColumnSpec column : spec.columns()) {
            items.add("    " + column.ddl(dialect));
        }
        items.add("    PRIMARY KEY (" + String.join(", ", spec.primaryKey()) + ")");
        for (UniqueSpec unique : spec.uniqueConstraints()) {
            items.add("    CONSTRAINT " + unique.name()
                    + " UNIQUE (" + String.join(", ", unique.columns()) + ")");
        }
        for (ForeignKeySpec foreignKey : spec.foreignKeys()) {
            items.add("    CONSTRAINT " + foreignKey.name()
                    + " FOREIGN KEY (" + String.join(", ", foreignKey.fromColumns()) + ")"
                    + " REFERENCES " + foreignKey.referencedTable()
                    + " (" + String.join(", ", foreignKey.toColumns()) + ") ON DELETE CASCADE");
        }
        sql.append(String.join(",\n", items)).append("\n)");
        String tableOptions = dialect.tableOptions();
        if (!tableOptions.isEmpty()) {
            sql.append(tableOptions);
        }
        sql.append('\n');
        return sql.toString();
    }

    /**
     * Estimates the conservative worst-case MySQL 8.4 InnoDB {@code utf8mb4} byte length for every
     * primary key, unique constraint, and secondary index across all tables.
     *
     * <p>Each {@code VARCHAR(N)} counts {@code 4 * N + 2} bytes (4 bytes per {@code utf8mb4}
     * code point plus the 2-byte length prefix), {@code BIGINT} counts 8 bytes, {@code INT} counts
     * 4 bytes, {@code DECIMAL(32, 12)} counts 15 bytes, and every nullable column adds 1
     * null-indicator byte.
     */
    static Map<String, Integer> mysqlIndexKeyByteLengths() {
        Map<String, Integer> lengths = new LinkedHashMap<>();
        for (TableSpec table : TABLES) {
            lengths.put(
                    table.name() + ".PK",
                    estimateMysqlKeyBytes(table, table.primaryKey()));
            for (UniqueSpec unique : table.uniqueConstraints()) {
                lengths.put(
                        table.name() + "." + unique.name(),
                        estimateMysqlKeyBytes(table, unique.columns()));
            }
            for (IndexSpec index : table.indexes()) {
                lengths.put(
                        table.name() + "." + index.name(),
                        estimateMysqlKeyBytes(table, index.columns()));
            }
        }
        return Map.copyOf(lengths);
    }

    /** Computes the conservative MySQL InnoDB index key length in bytes for one column list. */
    private static int estimateMysqlKeyBytes(TableSpec table, List<String> keyColumns) {
        Map<String, ColumnSpec> byName = table.columnsByName();
        int total = 0;
        for (String name : keyColumns) {
            ColumnSpec column = byName.get(name);
            if (column == null) {
                throw new IllegalStateException(
                        "Unknown index column " + table.name() + "." + name);
            }
            total += switch (column.kind()) {
                case VARCHAR -> column.width() * JdbcDialect.MYSQL_UTF8MB4_BYTES_PER_CHAR + 2;
                case BIGINT -> 8;
                case INT -> 4;
                case DECIMAL -> 15;
                case LARGE_TEXT -> throw new IllegalStateException(
                        "Unbounded column cannot be indexed without prefix: "
                                + table.name() + "." + name);
                default -> throw new IllegalStateException(
                        "Unexpected column kind: " + column.kind());
            };
            if (column.nullable()) {
                total += 1;
            }
        }
        return total;
    }

    /** Produces the dialect-specific idempotent seed upsert for {@code ja_schema_version}. */
    private static String schemaVersionSeedSql(JdbcDialect dialect) {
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
                    + COMPONENT + "', " + CURRENT_SCHEMA_VERSION + ", 0)"
                    + " ON DUPLICATE KEY UPDATE"
                    + " schema_version = VALUES(schema_version),"
                    + " installed_at_ms = VALUES(installed_at_ms);";
            default -> throw new IllegalStateException("Unexpected JDBC dialect: " + dialect);
        };
    }

    /** Removes a single trailing newline so generated scripts append semicolons cleanly. */
    private static String stripTrailingNewline(String sql) {
        return sql.endsWith("\n") ? sql.substring(0, sql.length() - 1) : sql;
    }

    /** Builds a lookup map of table definitions keyed by logical table name. */
    private static Map<String, TableSpec> indexTables(List<TableSpec> tables) {
        Map<String, TableSpec> map = new LinkedHashMap<>();
        for (TableSpec table : tables) {
            map.put(table.name(), table);
        }
        return Map.copyOf(map);
    }

    private static ColumnSpec varchar(String name, int width, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.VARCHAR, width, nullable, false, null);
    }

    /** Declares a VARCHAR column that runtime writes contractually require to allow NULL. */
    private static ColumnSpec varcharRequiredNullable(String name, int width) {
        return new ColumnSpec(name, ColumnKind.VARCHAR, width, true, true, null);
    }

    private static ColumnSpec bigint(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.BIGINT, 0, nullable, false, null);
    }

    private static ColumnSpec bigintWithDefault(String name, String defaultValue) {
        return new ColumnSpec(name, ColumnKind.BIGINT, 0, false, false, defaultValue);
    }

    private static ColumnSpec integer(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.INT, 0, nullable, false, null);
    }

    private static ColumnSpec decimal(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.DECIMAL, 0, nullable, false, null);
    }

    private static ColumnSpec largeText(String name, boolean nullable) {
        return new ColumnSpec(name, ColumnKind.LARGE_TEXT, 0, nullable, false, null);
    }

    private static ColumnSpec largeJson(String name, boolean nullable) {
        return largeText(name, nullable);
    }

    private static ForeignKeySpec sameNameFk(
            String name, String referencedTable, List<String> columns) {
        List<ForeignKeyColumn> mappings = columns.stream()
                .map(column -> new ForeignKeyColumn(column, column))
                .toList();
        return new ForeignKeySpec(name, referencedTable, mappings);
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
    record ColumnSpec(
            String name,
            ColumnKind kind,
            int width,
            boolean nullable,
            boolean requireNullable,
            String defaultValue) {
        ColumnSpec {
            if (requireNullable && !nullable) {
                throw new IllegalArgumentException(
                        "Column " + name + " cannot require nullable when declared NOT NULL");
            }
        }

        /** Renders this column's portable SQL type declaration for the target dialect. */
        String sqlType(JdbcDialect dialect) {
            return switch (kind) {
                case VARCHAR -> "VARCHAR(" + width + ")";
                case BIGINT -> "BIGINT";
                case INT -> "INT";
                case DECIMAL -> "DECIMAL(32, 12)";
                case LARGE_TEXT -> dialect.largeJsonType();
                default -> throw new IllegalStateException("Unexpected column kind: " + kind);
            };
        }

        /** Renders this column's portable SQL declaration for the target dialect. */
        String ddl(JdbcDialect dialect) {
            StringBuilder definition = new StringBuilder(64);
            definition.append(name).append(' ').append(sqlType(dialect));
            if (!nullable) {
                definition.append(" NOT NULL");
            }
            if (defaultValue != null) {
                definition.append(" DEFAULT ").append(defaultValue);
            }
            return definition.toString();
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

        /** Builds the portable CREATE INDEX statement for H2, PostgreSQL, or MySQL. */
        String createSql(String table) {
            return "CREATE INDEX " + name + " ON " + table + " ("
                    + String.join(", ", columns) + ")";
        }
    }

    /** Declarative composite foreign key specification enforcing ON DELETE CASCADE. */
    record ForeignKeySpec(
            String name, String referencedTable, List<ForeignKeyColumn> columns) {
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
