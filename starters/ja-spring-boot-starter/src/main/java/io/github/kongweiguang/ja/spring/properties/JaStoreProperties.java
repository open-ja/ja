/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

/**
 * Session store selection and JDBC schema management settings.
 *
 * @author kongweiguang
 */
public class JaStoreProperties {
    private JaProperties.StoreType type;
    private String directory;
    private boolean autoInstallSchema;

    /** Returns the selected store type. */
    public JaProperties.StoreType getType() {
        return type;
    }

    /** Sets the selected store type. */
    public void setType(JaProperties.StoreType type) {
        this.type = type;
    }

    /** Returns the JSONL directory, or {@code null} to use the local temporary default. */
    public String getDirectory() {
        return directory;
    }

    /** Sets the JSONL directory. */
    public void setDirectory(String directory) {
        this.directory = directory;
    }

    /**
     * Returns whether {@code JdbcAgentSchema.install(DataSource)} runs automatically at startup;
     * defaults to {@code false} so production deployments verify schemas instead of mutating DDL.
     */
    public boolean isAutoInstallSchema() {
        return autoInstallSchema;
    }

    /** Sets whether startup installs the JDBC schema automatically instead of only verifying it. */
    public void setAutoInstallSchema(boolean autoInstallSchema) {
        this.autoInstallSchema = autoInstallSchema;
    }
}
