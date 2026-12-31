/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import java.io.IOException;
import java.io.Reader;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * Restart-durable JDBC {@link ToolOutputStore} persisting offloaded tool outputs in
 * {@code ja_tool_output}.
 *
 * <p>Because {@code ja_tool_output} intentionally omits a foreign key to {@code ja_session_index},
 * this store works both standalone and alongside {@link JdbcAgentStore}. When used together,
 * {@link JdbcSessionWalRepository} purges {@code ja_tool_output} rows inside the same ACID
 * transaction as session deletion and retention cleanup.
 *
 * <p>Read and search operations stream character content directly from the JDBC {@link Reader}
 * inside the active connection scope so large outputs are paged or searched without loading full
 * line lists into heap memory.
 *
 * @author kongweiguang
 */
public final class JdbcToolOutputStore implements ToolOutputStore {
    private static final int MAX_ID_LENGTH = 128;
    private static final int MAX_TOOL_NAME_LENGTH = 256;
    private static final int IO_BUFFER_SIZE = 8192;

    private static final String INSERT_TOOL_OUTPUT =
            "INSERT INTO ja_tool_output ("
                    + "tenant_id, user_id, session_id, output_id, "
                    + "run_id, tool_call_id, tool_name, "
                    + "content, size_bytes, total_lines, created_at"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    private static final String SELECT_TOOL_OUTPUT =
            "SELECT size_bytes, total_lines, content FROM ja_tool_output "
                    + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? AND output_id = ?";
    private static final String DELETE_BY_SESSION =
            "DELETE FROM ja_tool_output WHERE tenant_id = ? AND user_id = ? AND session_id = ?";

    private final DataSource dataSource;
    private final Clock clock;

    /** Creates a JDBC tool output store using the UTC system clock. */
    public JdbcToolOutputStore(DataSource dataSource) {
        this(dataSource, Clock.systemUTC());
    }

    /** Creates a JDBC tool output store with an explicit clock for deterministic timestamps. */
    public JdbcToolOutputStore(DataSource dataSource, Clock clock) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Persists full textual tool output under {@code sessionKey} after validating non-blank
     * correlation fields and schema column length bounds upfront so invalid callers fail before
     * hitting dialect-specific truncation or SQL errors.
     */
    @Override
    public StoredToolOutputRef save(
            SessionKey sessionKey, String runId, String toolCallId, String toolName, String content) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(content, "content");
        requireNonBlank(runId, "runId");
        requireNonBlank(toolCallId, "toolCallId");
        requireNonBlank(toolName, "toolName");
        requireMaxLength(sessionKey.tenantId(), "tenantId", MAX_ID_LENGTH);
        requireMaxLength(sessionKey.userId(), "userId", MAX_ID_LENGTH);
        requireMaxLength(sessionKey.sessionId(), "sessionId", MAX_ID_LENGTH);
        requireMaxLength(runId, "runId", MAX_ID_LENGTH);
        requireMaxLength(toolCallId, "toolCallId", MAX_ID_LENGTH);
        requireMaxLength(toolName, "toolName", MAX_TOOL_NAME_LENGTH);

        String outputId = "out-" + UUID.randomUUID();
        long sizeBytes = utf8Length(content);
        int totalLines = countLines(content);
        Instant createdAt = JdbcTransactions.nowMillis(clock);

        JdbcTransactions.execute(dataSource, "save tool output", connection -> {
            try (PreparedStatement statement = connection.prepareStatement(INSERT_TOOL_OUTPUT)) {
                JdbcValues.bindSessionKey(statement, 1, sessionKey);
                statement.setString(4, outputId);
                statement.setString(5, runId);
                statement.setString(6, toolCallId);
                statement.setString(7, toolName);
                statement.setString(8, content);
                statement.setLong(9, sizeBytes);
                statement.setInt(10, totalLines);
                statement.setLong(11, createdAt.toEpochMilli());
                statement.executeUpdate();
            }
            return null;
        });

        return new StoredToolOutputRef(
                outputId, sessionKey, runId, toolCallId, toolName, sizeBytes, totalLines, createdAt);
    }

    /**
     * Reads a 1-indexed page of lines from a stored output strictly owned by {@code sessionKey}.
     *
     * <p>Invalid or oversized {@code outputId} values short-circuit to {@link Optional#empty()}
     * before issuing SQL so untrusted probes cannot trigger column-length errors or enumerate IDs.
     */
    @Override
    public Optional<ToolOutputSlice> readLines(
            SessionKey sessionKey, String outputId, int startLine, int maxLines) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        if (startLine < 1) {
            throw new IllegalArgumentException("startLine must be at least 1");
        }
        if (maxLines < 1) {
            throw new IllegalArgumentException("maxLines must be at least 1");
        }
        if (isInvalidOutputId(outputId)) {
            return Optional.empty();
        }
        // Widen before arithmetic so callers passing Integer.MAX_VALUE never wrap to a negative bound.
        long endLineLimit = (long) startLine + (long) maxLines - 1L;
        return JdbcTransactions.read(dataSource, "read tool output", connection ->
                JdbcValues.queryOne(connection, SELECT_TOOL_OUTPUT, statement -> {
                    JdbcValues.bindSessionKey(statement, 1, sessionKey);
                    statement.setString(4, outputId);
                }, rows -> readPageSlice(rows, outputId, startLine, endLineLimit)));
    }

    /**
     * Performs a case-insensitive literal substring search strictly within {@code sessionKey}.
     *
     * <p>Uses literal matching rather than regular expressions so untrusted model-supplied queries
     * can never trigger catastrophic backtracking (ReDoS). Whitespace-only queries remain valid.
     */
    @Override
    public Optional<ToolOutputSlice> search(
            SessionKey sessionKey, String outputId, String query, int maxMatches) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(query, "query");
        if (query.isEmpty()) {
            throw new IllegalArgumentException("query cannot be empty");
        }
        if (maxMatches < 1) {
            throw new IllegalArgumentException("maxMatches must be at least 1");
        }
        if (isInvalidOutputId(outputId)) {
            return Optional.empty();
        }
        String needle = query.toLowerCase(Locale.ROOT);
        return JdbcTransactions.read(dataSource, "search tool output", connection ->
                JdbcValues.queryOne(connection, SELECT_TOOL_OUTPUT, statement -> {
                    JdbcValues.bindSessionKey(statement, 1, sessionKey);
                    statement.setString(4, outputId);
                }, rows -> searchOutputSlice(rows, outputId, needle, maxMatches)));
    }

    /** Idempotently deletes all stored tool outputs owned by {@code sessionKey}. */
    @Override
    public void deleteBySession(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        JdbcTransactions.execute(dataSource, "delete tool outputs", connection -> {
            JdbcValues.update(
                    connection,
                    DELETE_BY_SESSION,
                    statement -> JdbcValues.bindSessionKey(statement, 1, sessionKey));
            return null;
        });
    }

    private static ToolOutputSlice readPageSlice(
            ResultSet rows, String outputId, int startLine, long endLineLimit) throws SQLException {
        long totalBytes = rows.getLong("size_bytes");
        int storedTotalLines = rows.getInt("total_lines");
        // Short-circuit before opening the CLOB stream when the requested page starts past EOF.
        if (storedTotalLines == 0 || startLine > storedTotalLines) {
            return new ToolOutputSlice(outputId, "", 0, 0, storedTotalLines, totalBytes, false, 0);
        }
        List<String> sliceLines = new ArrayList<>();
        int[] observedLines = new int[1];
        streamContentColumn(rows, "read", (lineNumber, line) -> {
            observedLines[0] = lineNumber;
            if (lineNumber >= startLine && lineNumber <= endLineLimit) {
                sliceLines.add(line);
            }
            return lineNumber < endLineLimit;
        });
        if (sliceLines.isEmpty()) {
            return new ToolOutputSlice(outputId, "", 0, 0, observedLines[0], totalBytes, false, 0);
        }
        int endLine = startLine + sliceLines.size() - 1;
        boolean truncated = endLine < storedTotalLines;
        return new ToolOutputSlice(
                outputId,
                String.join("\n", sliceLines),
                startLine,
                endLine,
                storedTotalLines,
                totalBytes,
                truncated,
                0);
    }

    private static ToolOutputSlice searchOutputSlice(
            ResultSet rows, String outputId, String needle, int maxMatches) throws SQLException {
        long totalBytes = rows.getLong("size_bytes");
        List<String> matched = new ArrayList<>();
        // [0] = total lines seen, [1] = total matches, [2] = first match line, [3] = last returned line.
        int[] counters = new int[4];
        streamContentColumn(rows, "search", (lineNumber, line) -> {
            counters[0] = lineNumber;
            if (!line.toLowerCase(Locale.ROOT).contains(needle)) {
                return true;
            }
            counters[1]++;
            if (matched.size() < maxMatches) {
                if (counters[2] == 0) {
                    counters[2] = lineNumber;
                }
                counters[3] = lineNumber;
                matched.add(lineNumber + ": " + line);
            }
            return true;
        });
        int lineCount = counters[0];
        int totalMatches = counters[1];
        if (totalMatches == 0) {
            return new ToolOutputSlice(outputId, "", 0, 0, lineCount, totalBytes, false, 0);
        }
        return new ToolOutputSlice(
                outputId,
                String.join("\n", matched),
                counters[2],
                counters[3],
                lineCount,
                totalBytes,
                totalMatches > maxMatches,
                totalMatches);
    }

    /**
     * Streams the {@code content} CLOB/TEXT column directly without an extra buffer layer while
     * keeping the JDBC stream closed cleanly and redacting IO failure details so user output text
     * never leaks into exception messages.
     */
    private static void streamContentColumn(ResultSet rows, String action, LinePredicate predicate)
            throws SQLException {
        try (Reader raw = rows.getCharacterStream("content")) {
            if (raw == null) {
                // content is NOT NULL; guard legacy drivers that return null for empty CLOBs.
                return;
            }
            streamLines(raw, predicate);
        } catch (IOException error) {
            throw new SessionStorageException(
                    "JDBC tool output store failed to " + action + " output stream", null);
        }
    }

    /**
     * Streams lines matching {@code text.split("\\R", -1)} semantics, handling CRLF pairs split
     * across read-buffer boundaries, emitting a final empty line after trailing breaks, and
     * stopping early as soon as {@code predicate} returns {@code false}.
     */
    private static void streamLines(Reader reader, LinePredicate predicate) throws IOException {
        char[] buffer = new char[IO_BUFFER_SIZE];
        StringBuilder current = new StringBuilder();
        boolean sawAnyChar = false;
        boolean endedWithBreak = false;
        boolean pendingLf = false;
        int lineNumber = 0;
        int read;
        while ((read = reader.read(buffer)) != -1) {
            for (int i = 0; i < read; i++) {
                char ch = buffer[i];
                if (pendingLf) {
                    pendingLf = false;
                    if (ch == '\n') {
                        continue;
                    }
                }
                sawAnyChar = true;
                if (isLineBreak(ch)) {
                    lineNumber++;
                    if (!predicate.accept(lineNumber, current.toString())) {
                        return;
                    }
                    current.setLength(0);
                    endedWithBreak = true;
                    pendingLf = ch == '\r';
                } else {
                    current.append(ch);
                    endedWithBreak = false;
                }
            }
        }
        if (sawAnyChar) {
            lineNumber++;
            predicate.accept(lineNumber, endedWithBreak ? "" : current.toString());
        }
    }

    /**
     * Computes exact UTF-8 byte length without allocating an encoded copy, matching
     * {@code text.getBytes(StandardCharsets.UTF_8).length} for valid surrogate pairs and
     * single-byte replacement of unpaired surrogates.
     */
    private static long utf8Length(String text) {
        long bytes = 0L;
        int length = text.length();
        for (int i = 0; i < length; i++) {
            char ch = text.charAt(i);
            if (ch < 0x80) {
                bytes += 1L;
            } else if (ch < 0x800) {
                bytes += 2L;
            } else if (Character.isHighSurrogate(ch)
                    && i + 1 < length
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                bytes += 4L;
                i++;
            } else if (Character.isSurrogate(ch)) {
                bytes += 1L;
            } else {
                bytes += 3L;
            }
        }
        return bytes;
    }

    /** Counts lines matching {@code text.split("\\R", -1).length} without allocating a line list. */
    private static int countLines(String text) {
        if (text.isEmpty()) {
            return 0;
        }
        int lines = 1;
        int length = text.length();
        for (int i = 0; i < length; i++) {
            char ch = text.charAt(i);
            if (isLineBreak(ch)) {
                lines++;
                if (ch == '\r' && i + 1 < length && text.charAt(i + 1) == '\n') {
                    i++;
                }
            }
        }
        return lines;
    }

    private static boolean isLineBreak(int ch) {
        return ch == '\n'
                || ch == '\r'
                || ch == '\u000B'
                || ch == '\u000C'
                || ch == '\u0085'
                || ch == '\u2028'
                || ch == '\u2029';
    }

    private static boolean isInvalidOutputId(String outputId) {
        return outputId == null || outputId.isBlank() || outputId.length() > MAX_ID_LENGTH;
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
    }

    private static void requireMaxLength(String value, String name, int maxLength) {
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(
                    name + " length exceeds maximum of " + maxLength + ": " + value.length());
        }
    }

    @FunctionalInterface
    private interface LinePredicate {
        /** Returns {@code true} to keep streaming or {@code false} to stop early. */
        boolean accept(int lineNumber, String line);
    }
}
