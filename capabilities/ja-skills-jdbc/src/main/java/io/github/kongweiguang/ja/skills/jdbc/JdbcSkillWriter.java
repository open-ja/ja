/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.skills.jdbc;

import io.github.kongweiguang.ja.skills.SkillDescriptor;
import io.github.kongweiguang.ja.skills.SkillDocument;
import io.github.kongweiguang.ja.skills.markdown.SkillMarkdownParser;
import io.github.kongweiguang.ja.skills.SkillScope;
import io.github.kongweiguang.ja.skills.SkillSourceException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Clock;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * Administrative writer for inserting, updating, and deleting skills inside one {@link SkillScope}.
 *
 * <p>Kept separate from {@link JdbcSkillSource} so runtime agent execution stays strictly
 * read-only while management endpoints mutate tenant partitions inside explicit transactions using
 * dialect-native atomic upserts with bounded transient deadlock/serialization retries.
 *
 * @author kongweiguang
 */
public final class JdbcSkillWriter {
    private static final int MAX_SAVE_ATTEMPTS = 3;
    private static final int MYSQL_DUPLICATE_KEY_ERROR = 1062;
    private static final int MYSQL_DEADLOCK_ERROR = 1213;

    private static final String POSTGRES_UPSERT_SQL = """
            INSERT INTO ja_skill (
                tenant_id, namespace, name, description, body, disable_model_invocation, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (tenant_id, namespace, name) DO UPDATE SET
                description = EXCLUDED.description,
                body = EXCLUDED.body,
                disable_model_invocation = EXCLUDED.disable_model_invocation,
                updated_at_ms = EXCLUDED.updated_at_ms
            """;

    private static final String MYSQL_LEGACY_UPSERT_SQL = """
            INSERT INTO ja_skill (
                tenant_id, namespace, name, description, body, disable_model_invocation, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                description = VALUES(description),
                body = VALUES(body),
                disable_model_invocation = VALUES(disable_model_invocation),
                updated_at_ms = VALUES(updated_at_ms)
            """;

    private static final String MYSQL_UPSERT_SQL = """
            INSERT INTO ja_skill (
                tenant_id, namespace, name, description, body, disable_model_invocation, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?) AS new_row
            ON DUPLICATE KEY UPDATE
                description = new_row.description,
                body = new_row.body,
                disable_model_invocation = new_row.disable_model_invocation,
                updated_at_ms = new_row.updated_at_ms
            """;

    private static final String H2_UPSERT_SQL = """
            MERGE INTO ja_skill (
                tenant_id, namespace, name, description, body, disable_model_invocation, updated_at_ms
            ) KEY (tenant_id, namespace, name) VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String UPDATE_SQL = """
            UPDATE ja_skill
            SET description = ?, body = ?, disable_model_invocation = ?, updated_at_ms = ?
            WHERE tenant_id = ? AND namespace = ? AND name = ?
            """;

    private static final String INSERT_SQL = """
            INSERT INTO ja_skill (
                tenant_id, namespace, name, description, body, disable_model_invocation, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String DELETE_SQL = """
            DELETE FROM ja_skill
            WHERE tenant_id = ? AND namespace = ? AND name = ?
            """;

    private final DataSource dataSource;
    private final SkillScope scope;
    private final Clock clock;
    private final String sourceId;

    /** Creates a writer bound to {@link SkillScope#DEFAULT} using {@link Clock#systemUTC()}. */
    public JdbcSkillWriter(DataSource dataSource) {
        this(dataSource, SkillScope.DEFAULT, Clock.systemUTC());
    }

    /** Creates a writer bound to the given scope using {@link Clock#systemUTC()}. */
    public JdbcSkillWriter(DataSource dataSource, SkillScope scope) {
        this(dataSource, scope, Clock.systemUTC());
    }

    /** Creates a writer bound to the given scope and clock; mutations never affect other scopes. */
    public JdbcSkillWriter(DataSource dataSource, SkillScope scope, Clock clock) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.scope = Objects.requireNonNull(scope, "scope");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sourceId = JdbcSkillSource.sourceIdFor(scope);
    }

    /** Returns the scope isolating all mutations performed by this writer. */
    public SkillScope scope() {
        return scope;
    }

    /**
     * Atomically inserts or updates a validated skill document within this writer's scope.
     *
     * <p>Uses dialect-native atomic upserts for PostgreSQL, MySQL 8+, and H2, falling back to
     * savepoint-protected update-then-insert on other dialects only for genuine unique violations.
     * Retries up to {@value #MAX_SAVE_ATTEMPTS} times on transient serialization or deadlock errors.
     *
     * @param document validated skill document to persist
     * @return the normalized persisted descriptor reflecting the JDBC source id and location
     * @throws SkillSourceException if persistence fails
     */
    public SkillDescriptor save(SkillDocument document) {
        Objects.requireNonNull(document, "document");
        SkillDescriptor input = document.descriptor();
        if (document.body().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                > SkillMarkdownParser.MAX_FILE_BYTES) {
            throw new SkillSourceException(
                    "Skill body exceeds maximum allowed size of "
                            + SkillMarkdownParser.MAX_FILE_BYTES + " UTF-8 bytes for '"
                            + input.name() + "'");
        }
        long updatedAtMs = clock.instant().toEpochMilli();
        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                for (int attempt = 1; attempt <= MAX_SAVE_ATTEMPTS; attempt++) {
                    try {
                        upsert(connection, input, document.body(), updatedAtMs);
                        connection.commit();
                        return savedDescriptor(input);
                    } catch (SQLException error) {
                        JdbcSkillSchema.rollbackQuietly(connection, error);
                        if (attempt < MAX_SAVE_ATTEMPTS && isTransientConflict(error)) {
                            continue;
                        }
                        throw error;
                    } catch (RuntimeException error) {
                        JdbcSkillSchema.rollbackQuietly(connection, error);
                        throw error;
                    }
                }
            } finally {
                JdbcSkillSchema.restoreAutoCommitQuietly(connection, originalAutoCommit);
            }
        } catch (SQLException error) {
            throw JdbcSkillSchema.storageException(
                    "save skill '" + input.name() + "' for " + sourceId, error);
        }
        throw new IllegalStateException("Unreachable save retry exit for skill '" + input.name() + "'");
    }

    /**
     * Deletes one skill by validated name strictly within this writer's scope inside an explicit
     * transaction boundary so pooled non-autoCommit connections always commit or roll back cleanly.
     *
     * @param name validated ASCII lowercase kebab-case skill name
     * @return {@code true} if a row was removed, {@code false} if no matching skill existed
     * @throws SkillSourceException if deletion fails
     */
    public boolean delete(String name) {
        String validName = SkillDescriptor.requireValidName(name);
        try (Connection connection = dataSource.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(DELETE_SQL)) {
                statement.setString(1, scope.tenantId());
                statement.setString(2, scope.namespace());
                statement.setString(3, validName);
                boolean deleted = statement.executeUpdate() > 0;
                connection.commit();
                return deleted;
            } catch (SQLException | RuntimeException error) {
                JdbcSkillSchema.rollbackQuietly(connection, error);
                throw error;
            } finally {
                JdbcSkillSchema.restoreAutoCommitQuietly(connection, originalAutoCommit);
            }
        } catch (SQLException error) {
            throw JdbcSkillSchema.storageException(
                    "delete skill '" + validName + "' for " + sourceId, error);
        }
    }

    /** Builds the normalized descriptor returned after a committed save. */
    private SkillDescriptor savedDescriptor(SkillDescriptor input) {
        return new SkillDescriptor(
                input.name(),
                input.description(),
                sourceId,
                List.of(),
                input.disableModelInvocation(),
                JdbcSkillSource.location(scope, input.name()));
    }

    /** Dispatches to a dialect-native atomic upsert or the savepoint-protected fallback. */
    private void upsert(
            Connection connection, SkillDescriptor descriptor, String body, long updatedAtMs)
            throws SQLException {
        String upsertSql = nativeUpsertSql(
                connection.getMetaData().getDatabaseProductName(),
                connection.getMetaData().getDatabaseMajorVersion(),
                connection.getMetaData().getDatabaseMinorVersion(),
                connection.getMetaData().getDatabaseProductVersion());
        if (upsertSql != null) {
            executeInsertStyle(connection, upsertSql, descriptor, body, updatedAtMs);
            return;
        }
        fallbackUpsert(connection, descriptor, body, updatedAtMs);
    }

    /** Selects the native atomic upsert statement for supported dialects, or {@code null}. */
    static String nativeUpsertSql(String productName) {
        return nativeUpsertSql(productName, 8, 0, "8.0.19");
    }

    /** Selects the dialect- and version-appropriate atomic upsert statement. */
    static String nativeUpsertSql(
            String productName, int majorVersion, int minorVersion, String productVersion) {
        String normalized = productName == null ? "" : productName.toLowerCase(Locale.ROOT);
        if (normalized.contains("postgres")) {
            return POSTGRES_UPSERT_SQL;
        }
        if (JdbcSkillSchema.isMysql(productName)) {
            boolean isMariaDb = productVersion != null
                    && productVersion.toLowerCase(Locale.ROOT).contains("mariadb");
            if (isMariaDb || majorVersion < 8 || (majorVersion == 8 && minorVersion == 0
                    && !isMysql8019OrLater(productVersion))) {
                return MYSQL_LEGACY_UPSERT_SQL;
            }
            return MYSQL_UPSERT_SQL;
        }
        if (normalized.contains("h2")) {
            return H2_UPSERT_SQL;
        }
        return null;
    }

    private static boolean isMysql8019OrLater(String version) {
        if (version == null) {
            return false;
        }
        String[] parts = version.split("[^0-9]+");
        int[] nums = new int[3];
        int count = 0;
        for (String part : parts) {
            if (!part.isEmpty()) {
                try {
                    nums[count++] = Integer.parseInt(part);
                } catch (NumberFormatException ignored) {
                    return false;
                }
                if (count == 3) {
                    break;
                }
            }
        }
        if (count < 3) {
            return false;
        }
        return nums[0] > 8
                || (nums[0] == 8 && (nums[1] > 0 || nums[2] >= 19));
    }

    /** Performs update-then-insert fallback retrying update once only on genuine unique conflicts. */
    private void fallbackUpsert(
            Connection connection, SkillDescriptor descriptor, String body, long updatedAtMs)
            throws SQLException {
        if (executeUpdate(connection, descriptor, body, updatedAtMs) > 0) {
            return;
        }
        boolean useSavepoint = connection.getMetaData().supportsSavepoints();
        Savepoint savepoint = useSavepoint ? connection.setSavepoint("ja_skill_insert") : null;
        try {
            executeInsertStyle(connection, INSERT_SQL, descriptor, body, updatedAtMs);
        } catch (SQLException insertError) {
            if (!isUniqueViolation(insertError)) {
                throw insertError;
            }
            if (savepoint != null) {
                connection.rollback(savepoint);
            }
            if (executeUpdate(connection, descriptor, body, updatedAtMs) == 0) {
                throw new SkillSourceException(
                        "Concurrent modification prevented saving skill '" + descriptor.name()
                                + "' in " + sourceId);
            }
        }
    }

    /** Updates an existing row strictly matching this writer's composite primary key. */
    private int executeUpdate(
            Connection connection, SkillDescriptor descriptor, String body, long updatedAtMs)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(UPDATE_SQL)) {
            statement.setString(1, descriptor.description());
            statement.setString(2, body);
            statement.setBoolean(3, descriptor.disableModelInvocation());
            statement.setLong(4, updatedAtMs);
            statement.setString(5, scope.tenantId());
            statement.setString(6, scope.namespace());
            statement.setString(7, descriptor.name());
            return statement.executeUpdate();
        }
    }

    /** Binds and executes an insert-ordered statement ({@code INSERT}, {@code ON CONFLICT}, or {@code MERGE}). */
    private void executeInsertStyle(
            Connection connection, String sql, SkillDescriptor descriptor, String body, long updatedAtMs)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scope.tenantId());
            statement.setString(2, scope.namespace());
            statement.setString(3, descriptor.name());
            statement.setString(4, descriptor.description());
            statement.setString(5, body);
            statement.setBoolean(6, descriptor.disableModelInvocation());
            statement.setLong(7, updatedAtMs);
            statement.executeUpdate();
        }
    }

    /** Identifies only genuine unique-key violations without swallowing FK or CHECK failures. */
    static boolean isUniqueViolation(SQLException error) {
        String state = error.getSQLState();
        return "23505".equals(state) || error.getErrorCode() == MYSQL_DUPLICATE_KEY_ERROR;
    }

    /** Identifies retryable serialization failures and deadlocks across PostgreSQL, MySQL, and H2. */
    static boolean isTransientConflict(SQLException error) {
        String state = error.getSQLState();
        return "40001".equals(state)
                || "40P01".equals(state)
                || error.getErrorCode() == MYSQL_DEADLOCK_ERROR;
    }
}
