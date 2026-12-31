/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import org.noear.solon.core.Props;

/**
 * Unified storage mode and local directory settings bound under {@code ja.storage.*}.
 *
 * @author kongweiguang
 */
public class JaStorageProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaStoragePropertiesBase {
    private final Local local = new Local();
    private final Jdbc jdbc = new Jdbc();

    /**
     * Binds {@code ja.storage.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound storage properties instance
     */
    public static JaStorageProperties bind(Props rootProps) {
        JaStorageProperties properties = new JaStorageProperties();
        if (rootProps == null) {
            return properties;
        }
        Props storageProps = rootProps.getProp("ja.storage");
        if (storageProps == null || storageProps.isEmpty()) {
            return properties;
        }
        properties.setMode(PropsBindingSupport.readEnum(
                storageProps, Mode.class, properties.getMode(), "mode"));
        Props localProps = storageProps.getProp("local");
        if (localProps != null && !localProps.isEmpty()) {
            properties.getLocal().setDir(PropsBindingSupport.readString(
                    localProps, properties.getLocal().getDir(), "dir"));
            properties.getLocal().setDurabilityMode(PropsBindingSupport.readString(
                    localProps,
                    properties.getLocal().getDurabilityMode(),
                    "durabilityMode",
                    "durability-mode"));
        }
        Props jdbcProps = storageProps.getProp("jdbc");
        if (jdbcProps != null && !jdbcProps.isEmpty()) {
            properties.getJdbc().setAutoInstallSchema(PropsBindingSupport.readBoolean(
                    jdbcProps,
                    properties.getJdbc().isAutoInstallSchema(),
                    "autoInstallSchema",
                    "auto-install-schema"));
        }
        return properties;
    }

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
