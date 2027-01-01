/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Restart-durable local filesystem {@link ToolOutputStore} partitioned by a single
 * length-prefixed SHA-256 tenant/user/session digest.
 *
 * <p>Full UTF-8 tool outputs are persisted atomically at
 * {@code {toolOutputsDir}/{sha256(len:tenant|len:user|len:session)}/{outputId}.txt}.
 * Reads and searches derive directly from disk under the caller's {@link SessionKey} rather than
 * maintaining an in-memory index, so stored outputs survive restarts seamlessly and cross-tenant
 * or traversal probes always return {@link Optional#empty()}.
 *
 * @author kongweiguang
 */
public final class LocalFileToolOutputStore implements ToolOutputStore, AutoCloseable {
    private static final String FILE_SUFFIX = ".txt";

    private final Path rootDir;
    private final Clock clock;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /** Creates a local tool output store rooted at {@code toolOutputsDir} using UTC system clock. */
    public LocalFileToolOutputStore(Path toolOutputsDir) {
        this(toolOutputsDir, Clock.systemUTC());
    }

    /** Creates a local tool output store with an explicit clock for deterministic timestamps. */
    public LocalFileToolOutputStore(Path toolOutputsDir, Clock clock) {
        Objects.requireNonNull(toolOutputsDir, "toolOutputsDir");
        this.clock = Objects.requireNonNull(clock, "clock");
        try {
            this.rootDir = LocalAtomicFiles.ensureDirectory(toolOutputsDir);
        } catch (IOException error) {
            throw new SessionStorageException(
                    "Cannot initialize tool output directory: " + toolOutputsDir, error);
        }
        LocalAtomicFiles.cleanupMatchingFilesRecursively(
                this.rootDir,
                name -> name.startsWith(".ja-") && name.endsWith(".tmp"),
                "orphan tool output temp");
    }

    /** Returns the canonical root directory holding partitioned tool output files. */
    public Path rootDir() {
        return rootDir;
    }

    /** Atomically saves full UTF-8 tool output text under the owning session directory. */
    @Override
    public StoredToolOutputRef save(
            SessionKey sessionKey, String runId, String toolCallId, String toolName, String content) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        requireNonBlank(runId, "runId");
        requireNonBlank(toolCallId, "toolCallId");
        requireNonBlank(toolName, "toolName");
        Objects.requireNonNull(content, "content");

        String outputId = "out-" + UUID.randomUUID();
        byte[] utf8Bytes = content.getBytes(StandardCharsets.UTF_8);
        int totalLines = countLines(content);
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);
        Path target = resolveOutputFile(sessionDir, outputId);

        LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            try {
                LocalAtomicFiles.writeAtomically(target, utf8Bytes);
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot write local tool output: " + outputId, error);
            }
        });

        return new StoredToolOutputRef(
                outputId,
                sessionKey,
                runId,
                toolCallId,
                toolName,
                utf8Bytes.length,
                totalLines,
                clock.instant());
    }

    /**
     * Reads a 1-indexed page of lines from a stored output strictly owned by {@code sessionKey}.
     *
     * <p>Returns {@link Optional#empty()} when the output is missing, belongs to a different
     * session, or carries an invalid/traversal {@code outputId}.
     */
    @Override
    public Optional<ToolOutputSlice> readLines(
            SessionKey sessionKey, String outputId, int startLine, int maxLines) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        if (startLine < 1) {
            throw new IllegalArgumentException("startLine must be at least 1");
        }
        if (maxLines < 1) {
            throw new IllegalArgumentException("maxLines must be at least 1");
        }
        OwnedOutput owned = resolveOwnedOutput(sessionKey, outputId);
        if (owned == null) {
            return Optional.empty();
        }
        long endLineLimit = (long) startLine + (long) maxLines - 1L;
        return LocalAtomicFiles.withStripeLock(owned.sessionDir(), () -> {
            ensureOpen();
            if (!Files.isRegularFile(owned.target())) {
                return Optional.empty();
            }
            try {
                long totalBytes = Files.size(owned.target());
                List<String> sliceLines = new ArrayList<>();
                int[] totalLines = new int[1];
                try (BufferedReader reader =
                        Files.newBufferedReader(owned.target(), StandardCharsets.UTF_8)) {
                    streamLines(reader, (lineNumber, line) -> {
                        totalLines[0] = lineNumber;
                        if (lineNumber >= startLine && lineNumber <= endLineLimit) {
                            sliceLines.add(line);
                        }
                    });
                }
                int lineCount = totalLines[0];
                if (lineCount == 0 || startLine > lineCount) {
                    return Optional.of(new ToolOutputSlice(
                            outputId, "", 0, 0, lineCount, totalBytes, false, 0));
                }
                int endLine = startLine + sliceLines.size() - 1;
                boolean truncated = endLine < lineCount;
                return Optional.of(new ToolOutputSlice(
                        outputId,
                        String.join("\n", sliceLines),
                        startLine,
                        endLine,
                        lineCount,
                        totalBytes,
                        truncated,
                        0));
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot read local tool output: " + owned.safeId(), error);
            }
        });
    }

    /**
     * Performs a case-insensitive literal substring search strictly within {@code sessionKey}.
     *
     * <p>Avoids regular expressions deliberately so untrusted model-supplied queries cannot
     * trigger catastrophic backtracking (ReDoS).
     */
    @Override
    public Optional<ToolOutputSlice> search(
            SessionKey sessionKey, String outputId, String query, int maxMatches) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(query, "query");
        if (query.isEmpty()) {
            throw new IllegalArgumentException("query cannot be empty");
        }
        if (maxMatches < 1) {
            throw new IllegalArgumentException("maxMatches must be at least 1");
        }
        OwnedOutput owned = resolveOwnedOutput(sessionKey, outputId);
        if (owned == null) {
            return Optional.empty();
        }
        String needle = query.toLowerCase(Locale.ROOT);
        return LocalAtomicFiles.withStripeLock(owned.sessionDir(), () -> {
            ensureOpen();
            if (!Files.isRegularFile(owned.target())) {
                return Optional.empty();
            }
            try {
                long totalBytes = Files.size(owned.target());
                List<String> matched = new ArrayList<>();
                int[] counters = new int[4];
                try (BufferedReader reader =
                        Files.newBufferedReader(owned.target(), StandardCharsets.UTF_8)) {
                    streamLines(reader, (lineNumber, line) -> {
                        counters[0] = lineNumber;
                        if (!line.toLowerCase(Locale.ROOT).contains(needle)) {
                            return;
                        }
                        counters[1]++;
                        if (matched.size() < maxMatches) {
                            if (counters[2] == 0) {
                                counters[2] = lineNumber;
                            }
                            counters[3] = lineNumber;
                            matched.add(lineNumber + ": " + line);
                        }
                    });
                }
                int lineCount = counters[0];
                int totalMatches = counters[1];
                if (totalMatches == 0) {
                    return Optional.of(new ToolOutputSlice(
                            outputId, "", 0, 0, lineCount, totalBytes, false, 0));
                }
                return Optional.of(new ToolOutputSlice(
                        outputId,
                        String.join("\n", matched),
                        counters[2],
                        counters[3],
                        lineCount,
                        totalBytes,
                        totalMatches > maxMatches,
                        totalMatches));
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot read local tool output: " + owned.safeId(), error);
            }
        });
    }

    /** Recursively removes all stored tool outputs belonging to {@code sessionKey}. */
    @Override
    public void deleteBySession(SessionKey sessionKey) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);
        LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            try {
                LocalAtomicFiles.deleteRecursively(rootDir, sessionDir);
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot delete tool output directory for session: " + sessionKey.sessionId(),
                        error);
            }
        });
    }

    /** Marks this store closed idempotently; subsequent operations throw {@link IllegalStateException}. */
    @Override
    public void close() {
        closed.set(true);
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("LocalFileToolOutputStore is closed");
        }
    }

    private OwnedOutput resolveOwnedOutput(SessionKey sessionKey, String outputId) {
        if (outputId == null) {
            return null;
        }
        String safeId;
        try {
            safeId = LocalPathHasher.validateSafeSegment(outputId, "outputId");
        } catch (IllegalArgumentException invalid) {
            // Return empty on blank/traversal probes so callers cannot enumerate valid IDs.
            return null;
        }
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);
        Path target = resolveOutputFile(sessionDir, safeId);
        return new OwnedOutput(safeId, sessionDir, target);
    }

    private static Path resolveOutputFile(Path sessionDir, String safeId) {
        Path target = sessionDir.resolve(safeId + FILE_SUFFIX).normalize();
        if (!target.startsWith(sessionDir) || target.equals(sessionDir)) {
            throw new SecurityException("Resolved tool output path escapes session partition");
        }
        return target;
    }

    /**
     * Streams lines from a UTF-8 reader matching {@code text.split("\\R", -1)} semantics without
     * materializing the full file into memory.
     */
    private static void streamLines(BufferedReader reader, LineConsumer consumer) throws IOException {
        char[] buffer = new char[8192];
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
                    consumer.accept(lineNumber, current.toString());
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
            // Matches split("\\R", -1): a trailing line terminator emits a final empty line.
            lineNumber++;
            consumer.accept(lineNumber, endedWithBreak ? "" : current.toString());
        }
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

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
    }

    private record OwnedOutput(String safeId, Path sessionDir, Path target) {
    }

    @FunctionalInterface
    private interface LineConsumer {
        void accept(int lineNumber, String line);
    }
}
