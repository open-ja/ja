/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.skills.jdbc;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.skills.SkillDescriptor;
import io.github.kongweiguang.ja.skills.SkillDocument;
import io.github.kongweiguang.ja.skills.SkillScope;
import io.github.kongweiguang.ja.skills.SkillSourceException;
import io.github.kongweiguang.ja.skills.markdown.SkillMarkdownParser;
import java.lang.reflect.Proxy;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for Wave 1B {@code ja-skills-jdbc} fixes: MySQL 8.0.0–8.0.18 / MariaDB upsert
 * compatibility and {@link SkillMarkdownParser#MAX_FILE_BYTES} enforcement.
 *
 * @author kongweiguang
 */
class Wave1BSkillsJdbcRegressionTest {
    @Test
    void selectsCompatibleMysqlUpsertForPre8019AndMariaDb() {
        String legacy = JdbcSkillWriter.nativeUpsertSql("MySQL", 8, 0, "8.0.18");
        assertTrue(legacy.contains("VALUES(description)"), legacy);

        String maria = JdbcSkillWriter.nativeUpsertSql("MySQL", 10, 11, "10.11.6-MariaDB");
        assertTrue(maria.contains("VALUES(description)"), maria);

        String modern = JdbcSkillWriter.nativeUpsertSql("MySQL", 8, 0, "8.0.36");
        assertTrue(modern.contains("AS new_row"), modern);
    }

    @Test
    void rejectsOversizedSkillBodyBeforeOpeningConnection() {
        DataSource failIfCalled = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                    throw new AssertionError("DataSource should not be touched for oversized skill");
                });
        JdbcSkillWriter writer = new JdbcSkillWriter(failIfCalled, SkillScope.of("t1", "ns1"));
        // 400,000 3-byte UTF-8 chars passes SkillDocument's 1M char check but exceeds 1 MiB UTF-8.
        String hugeBody = "中".repeat(400_000);
        SkillDescriptor descriptor = new SkillDescriptor(
                "huge-skill", "desc", "jdbc:t1:ns1", List.of(), false, "jdbc:t1:ns1/huge-skill");
        SkillDocument doc = new SkillDocument(descriptor, hugeBody);
        SkillSourceException error = assertThrows(SkillSourceException.class, () -> writer.save(doc));
        assertTrue(error.getMessage().contains(String.valueOf(SkillMarkdownParser.MAX_FILE_BYTES)));
    }
}
