/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import java.util.Locale;

/**
 * Unified storage mode and nested group definitions bound under {@code ja.storage.*}.
 *
 * <p>Framework subclasses own the {@code local} and {@code jdbc} fields so Spring metadata
 * generation and existing SpotBugs exclusions remain unchanged.
 *
 * @author kongweiguang
 */
public abstract class JaStoragePropertiesBase {
    /** Default root directory holding {@code sessions/}, {@code blobs/}, and {@code tool-outputs/}. */
    public static final String DEFAULT_LOCAL_DIR = "./ja-data";

    private Mode mode = Mode.AUTO;

    /** Returns the requested storage mode (defaults to {@link Mode#AUTO}). */
    public Mode getMode() {
        return mode;
    }

    /** Sets the requested storage mode; {@code null} resets to {@link Mode#AUTO}. */
    public void setMode(Mode mode) {
        this.mode = mode == null ? Mode.AUTO : mode;
    }

    /** Returns local filesystem bundle settings under {@code ja.storage.local.*}. */
    public abstract Local getLocal();

    /** Returns JDBC storage settings under {@code ja.storage.jdbc.*}. */
    public abstract Jdbc getJdbc();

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
        /** Default JSONL durability mode for {@code LocalStorageBundle}. */
        public static final String DEFAULT_DURABILITY_MODE = "STRICT_FSYNC";

        private String dir = DEFAULT_LOCAL_DIR;
        private String durabilityMode = DEFAULT_DURABILITY_MODE;

        /** Returns the root directory for {@code LocalStorageBundle}. */
        public String getDir() {
            return dir;
        }

        /** Sets the root directory for {@code LocalStorageBundle}; blank reverts to default. */
        public void setDir(String dir) {
            this.dir = dir == null || dir.isBlank() ? DEFAULT_LOCAL_DIR : dir;
        }

        /**
         * Returns the JSONL durability mode for {@code LocalStorageBundle}: {@code STRICT_FSYNC}
         * (default, fsyncs every WAL append and atomic rewrite) or {@code BUFFERED_FLUSH} (relies
         * on the OS page cache while preserving cross-process file locks).
         */
        public String getDurabilityMode() {
            return durabilityMode;
        }

        /**
         * Sets the JSONL durability mode for {@code LocalStorageBundle}; {@code null} or blank
         * reverts to {@code STRICT_FSYNC}, and non-blank values are trimmed and upper-cased.
         */
        public void setDurabilityMode(String durabilityMode) {
            this.durabilityMode = durabilityMode == null || durabilityMode.isBlank()
                    ? DEFAULT_DURABILITY_MODE
                    : durabilityMode.trim().toUpperCase(Locale.ROOT);
        }
    }

    /**
     * Settings for JDBC persistent storage under {@code ja.storage.jdbc.*}.
     *
     * @author kongweiguang
     */
    public static class Jdbc {
        private boolean autoInstallSchema;

        /** Returns whether missing JDBC schema tables are installed automatically on startup. */
        public boolean isAutoInstallSchema() {
            return autoInstallSchema;
        }

        /** Sets whether missing JDBC schema tables are installed automatically on startup. */
        public void setAutoInstallSchema(boolean autoInstallSchema) {
            this.autoInstallSchema = autoInstallSchema;
        }
    }
}
