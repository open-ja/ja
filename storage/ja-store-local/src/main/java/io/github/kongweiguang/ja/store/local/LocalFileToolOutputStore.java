/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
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
        int totalLines = splitLines(content).size();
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
        LoadedOutput loaded = loadOwnedOutput(sessionKey, outputId);
        if (loaded == null) {
            return Optional.empty();
        }
        List<String> lines = loaded.lines();
        if (lines.isEmpty() || startLine > lines.size()) {
            return Optional.of(new ToolOutputSlice(
                    outputId, "", 0, 0, lines.size(), loaded.totalBytes(), false, 0));
        }
        int fromIndex = startLine - 1;
        int toIndex = (int) Math.min((long) lines.size(), (long) fromIndex + (long) maxLines);
        String sliceText = String.join("\n", lines.subList(fromIndex, toIndex));
        boolean truncated = toIndex < lines.size();
        return Optional.of(new ToolOutputSlice(
                outputId,
                sliceText,
                startLine,
                toIndex,
                lines.size(),
                loaded.totalBytes(),
                truncated,
                0));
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
        LoadedOutput loaded = loadOwnedOutput(sessionKey, outputId);
        if (loaded == null) {
            return Optional.empty();
        }
        String needle = query.toLowerCase(Locale.ROOT);
        List<String> lines = loaded.lines();
        List<String> matched = new ArrayList<>();
        int totalMatches = 0;
        int firstMatchedLine = 0;
        int lastReturnedLine = 0;
        for (int index = 0; index < lines.size(); index++) {
            String line = lines.get(index);
            if (!line.toLowerCase(Locale.ROOT).contains(needle)) {
                continue;
            }
            totalMatches++;
            if (matched.size() < maxMatches) {
                int lineNumber = index + 1;
                if (firstMatchedLine == 0) {
                    firstMatchedLine = lineNumber;
                }
                lastReturnedLine = lineNumber;
                matched.add(lineNumber + ": " + line);
            }
        }
        if (totalMatches == 0) {
            return Optional.of(new ToolOutputSlice(
                    outputId, "", 0, 0, lines.size(), loaded.totalBytes(), false, 0));
        }
        return Optional.of(new ToolOutputSlice(
                outputId,
                String.join("\n", matched),
                firstMatchedLine,
                lastReturnedLine,
                lines.size(),
                loaded.totalBytes(),
                totalMatches > maxMatches,
                totalMatches));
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

    private LoadedOutput loadOwnedOutput(SessionKey sessionKey, String outputId) {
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
        return LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            if (!Files.isRegularFile(target)) {
                return null;
            }
            try {
                byte[] raw = Files.readAllBytes(target);
                String text = new String(raw, StandardCharsets.UTF_8);
                return new LoadedOutput(raw.length, splitLines(text));
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot read local tool output: " + safeId, error);
            }
        });
    }

    private static Path resolveOutputFile(Path sessionDir, String safeId) {
        Path target = sessionDir.resolve(safeId + FILE_SUFFIX).normalize();
        if (!target.startsWith(sessionDir) || target.equals(sessionDir)) {
            throw new SecurityException("Resolved tool output path escapes session partition");
        }
        return target;
    }

    /** Splits text on Unicode line breaks, returning an empty list for empty content. */
    private static List<String> splitLines(String text) {
        if (text.isEmpty()) {
            return List.of();
        }
        return List.of(text.split("\\R", -1));
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
    }

    private record LoadedOutput(long totalBytes, List<String> lines) {
    }
}
