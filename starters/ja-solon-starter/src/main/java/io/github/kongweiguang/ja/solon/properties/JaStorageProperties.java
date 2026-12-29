/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import org.noear.solon.core.Props;

/**
 * Unified storage mode and local directory settings bound under {@code ja.storage.*}.
 *
 * <p>Resolution priority when no custom {@code AgentStore} bean is supplied:
 * {@code JDBC > LOCAL > EPHEMERAL}. When {@link #mode} is {@link Mode#AUTO} (the default), JDBC
 * activates if {@code ja-store-jdbc} and a {@code DataSource} bean are present; otherwise
 * {@code ja-store-local} opens a {@code LocalStorageBundle} at {@code local.dir}; otherwise the
 * starter falls back to {@code InMemoryAgentStore} with an explicit startup warning.
 *
 * @author kongweiguang
 */
public class JaStorageProperties {
    /** Default root directory holding {@code sessions/}, {@code blobs/}, and {@code tool-outputs/}. */
    public static final String DEFAULT_LOCAL_DIR = "./ja-data";

    private Mode mode = Mode.AUTO;
    private final Local local = new Local();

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
        }
        return properties;
    }

    /** Returns the requested storage mode (defaults to {@link Mode#AUTO}). */
    public Mode getMode() {
        return mode;
    }

    /** Sets the requested storage mode; {@code null} resets to {@link Mode#AUTO}. */
    public void setMode(Mode mode) {
        this.mode = mode == null ? Mode.AUTO : mode;
    }

    /** Returns local filesystem bundle settings under {@code ja.storage.local.*}. */
    public Local getLocal() {
        return local;
    }

    /** Supported storage selection modes for {@code ja.storage.mode}. */
    public enum Mode {
        /** Automatically pick {@code JDBC} &gt; {@code LOCAL} &gt; {@code EPHEMERAL}. */
        AUTO,
        /** Require {@code ja-store-jdbc} and a {@code DataSource} bean. */
        JDBC,
        /** Require {@code ja-store-local} and persist via {@code LocalStorageBundle}. */
        LOCAL,
        /** Use transient {@code InMemoryAgentStore} with an explicit warning log. */
        EPHEMERAL
    }

    /**
     * Settings for single-node persistent storage under {@code ja.storage.local.*}.
     *
     * @author kongweiguang
     */
    public static class Local {
        private String dir = DEFAULT_LOCAL_DIR;

        /** Returns the root directory for {@code LocalStorageBundle}. */
        public String getDir() {
            return dir;
        }

        /** Sets the root directory for {@code LocalStorageBundle}; blank reverts to default. */
        public void setDir(String dir) {
            this.dir = dir == null || dir.isBlank() ? DEFAULT_LOCAL_DIR : dir;
        }
    }
}
