/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * Unified storage mode and local directory settings bound under {@code ja.storage.*}.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.storage")
public class JaStorageProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaStoragePropertiesBase {
    @NestedConfigurationProperty
    private final Local local = new Local();
    @NestedConfigurationProperty
    private final Jdbc jdbc = new Jdbc();

    /** Returns local filesystem bundle settings under {@code ja.storage.local.*}. */
    @Override
    public Local getLocal() {
        return local;
    }

    /** Returns JDBC storage settings under {@code ja.storage.jdbc.*}. */
    @Override
    public Jdbc getJdbc() {
        return jdbc;
    }
}
