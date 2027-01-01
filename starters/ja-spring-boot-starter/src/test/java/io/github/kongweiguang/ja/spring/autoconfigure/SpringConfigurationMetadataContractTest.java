/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRedisProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Guards {@code META-INF/additional-spring-configuration-metadata.json} against syntax errors and
 * drift from {@code ja-starter-common} property beans.
 *
 * @author kongweiguang
 */
class SpringConfigurationMetadataContractTest {
    private static final String RESOURCE = "META-INF/additional-spring-configuration-metadata.json";

    @Test
    void metadataCoversCoreAgentStorageAndRedisProperties() throws Exception {
        Set<String> documented = new HashSet<>();
        try (InputStream stream = getClass().getClassLoader().getResourceAsStream(RESOURCE)) {
            assertThat(stream).as(RESOURCE).isNotNull();
            JsonNode root = new ObjectMapper().readTree(stream);
            JsonNode properties = root.get("properties");
            assertThat(properties).isNotNull();
            assertThat(properties.isArray()).isTrue();
            for (JsonNode entry : properties) {
                String name = entry.get("name").asText();
                assertThat(name).isNotBlank();
                assertThat(entry.get("type").asText()).isNotBlank();
                assertThat(documented.add(name)).as("duplicate property %s", name).isTrue();
            }
        }

        assertLeafFieldsDocumented("ja.agent", JaProperties.class, documented);
        assertLeafFieldsDocumented("ja.storage", JaStorageProperties.class, documented);
        assertLeafFieldsDocumented("ja.agent.redis", JaRedisProperties.class, documented);
    }

    private static void assertLeafFieldsDocumented(
            String prefix, Class<?> type, Set<String> documented) {
        for (Field field : type.getDeclaredFields()) {
            if (Modifier.isStatic(field.getModifiers())
                    || field.isSynthetic()
                    || field.getType().getSimpleName().endsWith("Properties")) {
                continue;
            }
            String key = prefix + "." + toKebab(field.getName());
            assertThat(documented).as("missing metadata for %s", key).contains(key);
        }
    }

    private static String toKebab(String camel) {
        return camel.replaceAll("([a-z0-9])([A-Z])", "$1-$2").toLowerCase();
    }
}
