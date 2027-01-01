/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * Shared lightweight JDBC store and schema readiness probe backed by unified {@code ja_schema_meta}.
 *
 * <p>Filters explicitly on {@code component = 'agent-store'} so sibling components such as
 * {@code agent-skills} sharing the same database never cause false version mismatches. On failure,
 * returns only sanitized ANSI SQLState and vendor error codes — never raw {@link SQLException}
 * messages or JDBC URLs.
 *
 * @author kongweiguang
 */
public final class JaHealthProbe {
    /** Connection validation timeout in seconds. */
    public static final int VALIDATION_TIMEOUT_SECONDS = 2;
    /** Expected agent-store schema version in {@code ja_schema_meta}. */
    public static final int EXPECTED_SCHEMA_VERSION = 2;
    /** Parameter-free single-row lookup against unified schema metadata. */
    public static final String SCHEMA_VERSION_QUERY =
            "SELECT schema_version FROM ja_schema_meta WHERE component = 'agent-store'";

    private JaHealthProbe() {
    }

    /** Outcome of probing a JDBC {@link DataSource} for connectivity and schema readiness. */
    public enum Status {
        OK,
        SCHEMA_MISSING,
        SCHEMA_MISMATCH,
        DOWN
    }

    /** Immutable sanitized probe snapshot safe to expose through health endpoints. */
    public record ProbeResult(
            Status status,
            String store,
            String schema,
            Integer schemaVersion,
            String sqlState,
            Integer errorCode) {
        /** Returns {@code true} only when both database connectivity and schema version match. */
        public boolean isHealthy() {
            return status == Status.OK;
        }
    }

    /** Probes database reachability and {@code ja_schema_meta} version for {@code agent-store}. */
    public static ProbeResult probeJdbc(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        try (Connection connection = dataSource.getConnection()) {
            if (!connection.isValid(VALIDATION_TIMEOUT_SECONDS)) {
                return new ProbeResult(Status.DOWN, "DOWN", "UNKNOWN", null, null, null);
            }
            try (PreparedStatement statement = connection.prepareStatement(SCHEMA_VERSION_QUERY);
                    ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return new ProbeResult(Status.SCHEMA_MISSING, "UP", "MISSING", null, null, null);
                }
                int version = rows.getInt(1);
                if (rows.next()) {
                    return new ProbeResult(Status.SCHEMA_MISMATCH, "UP", "MISMATCH", null, null, null);
                }
                if (version != EXPECTED_SCHEMA_VERSION) {
                    return new ProbeResult(Status.SCHEMA_MISMATCH, "UP", "MISMATCH", version, null, null);
                }
                return new ProbeResult(Status.OK, "UP", "OK", version, null, null);
            }
        } catch (SQLException error) {
            return new ProbeResult(
                    Status.DOWN,
                    "DOWN",
                    "UNKNOWN",
                    null,
                    sanitizeSqlState(error.getSQLState()),
                    error.getErrorCode());
        }
    }

    /** Keeps only strict 5-character alphanumeric ANSI/ISO SQLState codes. */
    private static String sanitizeSqlState(String raw) {
        if (raw == null || raw.length() != 5) {
            return null;
        }
        for (int i = 0; i < 5; i++) {
            char c = raw.charAt(i);
            boolean alnum = (c >= '0' && c <= '9')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z');
            if (!alnum) {
                return null;
            }
        }
        return raw;
    }
}
