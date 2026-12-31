/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Thread-safe bounded in-memory {@link ToolOutputStore} with dual entry-count and UTF-8 byte LRU
 * eviction.
 *
 * <p>LRU promotion happens only after {@link SessionKey} ownership is verified so unauthorized
 * cross-tenant probes cannot alter cache retention order or leak entry existence.
 *
 * @author kongweiguang
 */
public final class InMemoryToolOutputStore implements ToolOutputStore {
    /** Default maximum number of retained tool outputs. */
    public static final int DEFAULT_MAX_ENTRIES = 256;
    /** Default maximum cumulative UTF-8 byte budget: 32 MiB. */
    public static final long DEFAULT_MAX_TOTAL_BYTES = 32L * 1024L * 1024L;

    private final int maxEntries;
    private final long maxTotalBytes;
    private final Clock clock;
    private final Object lock = new Object();
    /** Insertion-ordered map updated explicitly on authorized reads to keep cross-tenant lookups side-effect free. */
    private final LinkedHashMap<String, StoredEntry> entries = new LinkedHashMap<>();
    private long totalBytes;

    /** Creates an in-memory store with default count (256) and byte (32 MiB) budgets. */
    public InMemoryToolOutputStore() {
        this(DEFAULT_MAX_ENTRIES, DEFAULT_MAX_TOTAL_BYTES, Clock.systemUTC());
    }

    /** Creates an in-memory store with custom entry-count and cumulative UTF-8 byte budgets. */
    public InMemoryToolOutputStore(int maxEntries, long maxTotalBytes) {
        this(maxEntries, maxTotalBytes, Clock.systemUTC());
    }

    /** Creates an in-memory store with explicit budgets and clock for deterministic testing. */
    public InMemoryToolOutputStore(int maxEntries, long maxTotalBytes, Clock clock) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be at least 1");
        }
        if (maxTotalBytes < 1L) {
            throw new IllegalArgumentException("maxTotalBytes must be at least 1");
        }
        this.maxEntries = maxEntries;
        this.maxTotalBytes = maxTotalBytes;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Persists output text and evicts eldest entries until both count and byte budgets hold.
     *
     * <p>Single payloads exceeding {@code maxTotalBytes} are rejected cleanly before mutating
     * existing entries so callers such as {@link OffloadingToolOutputProjector} can fall back to
     * head/tail truncation without losing previously cached outputs.
     */
    @Override
    public StoredToolOutputRef save(
            SessionKey sessionKey, String runId, String toolCallId, String toolName, String content) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        requireNonBlank(runId, "runId");
        requireNonBlank(toolCallId, "toolCallId");
        requireNonBlank(toolName, "toolName");
        Objects.requireNonNull(content, "content");

        long entryBytes = utf8Length(content);
        if (entryBytes > maxTotalBytes) {
            throw new IllegalArgumentException(
                    "Tool output exceeds store byte budget: " + entryBytes + " > " + maxTotalBytes);
        }
        List<String> lines = splitLines(content);
        String outputId = "out-" + UUID.randomUUID();
        StoredToolOutputRef ref = new StoredToolOutputRef(
                outputId, sessionKey, runId, toolCallId, toolName, entryBytes, lines.size(), clock.instant());
        StoredEntry entry = new StoredEntry(ref, lines);

        synchronized (lock) {
            // Subtract instead of adding so budgets near Long.MAX_VALUE never wrap negative.
            while (!entries.isEmpty()
                    && (entries.size() >= maxEntries || entryBytes > maxTotalBytes - totalBytes)) {
                evictEldestLocked();
            }
            entries.put(outputId, entry);
            totalBytes += entryBytes;
        }
        return ref;
    }

    /** Reads a 1-indexed page of lines after enforcing strict session ownership. */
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
        StoredEntry entry = getOwnedAndPromote(sessionKey, outputId);
        if (entry == null) {
            return Optional.empty();
        }
        List<String> lines = entry.lines();
        StoredToolOutputRef ref = entry.ref();
        if (lines.isEmpty() || startLine > lines.size()) {
            return Optional.of(new ToolOutputSlice(
                    ref.outputId(), "", 0, 0, ref.totalLines(), ref.totalBytes(), false, 0));
        }
        int fromIndex = startLine - 1;
        // Widen to long before adding so maxLines = Integer.MAX_VALUE with startLine > 1 cannot overflow.
        int toIndex = (int) Math.min(lines.size(), (long) fromIndex + (long) maxLines);
        String sliceText = String.join("\n", lines.subList(fromIndex, toIndex));
        boolean truncated = toIndex < lines.size();
        return Optional.of(new ToolOutputSlice(
                ref.outputId(),
                sliceText,
                startLine,
                toIndex,
                ref.totalLines(),
                ref.totalBytes(),
                truncated,
                0));
    }

    /**
     * Searches stored lines using case-insensitive literal substring matching.
     *
     * <p>Avoids regular expressions deliberately so untrusted model-supplied queries can never
     * trigger catastrophic backtracking (ReDoS).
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
        StoredEntry entry = getOwnedAndPromote(sessionKey, outputId);
        if (entry == null) {
            return Optional.empty();
        }
        String needle = query.toLowerCase(Locale.ROOT);
        List<String> lines = entry.lines();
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
        StoredToolOutputRef ref = entry.ref();
        if (totalMatches == 0) {
            return Optional.of(new ToolOutputSlice(
                    ref.outputId(), "", 0, 0, ref.totalLines(), ref.totalBytes(), false, 0));
        }
        return Optional.of(new ToolOutputSlice(
                ref.outputId(),
                String.join("\n", matched),
                firstMatchedLine,
                lastReturnedLine,
                ref.totalLines(),
                ref.totalBytes(),
                totalMatches > maxMatches,
                totalMatches));
    }

    /** Removes every entry belonging to {@code sessionKey} and releases its accounted byte budget. */
    @Override
    public void deleteBySession(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        synchronized (lock) {
            Iterator<Map.Entry<String, StoredEntry>> iterator = entries.entrySet().iterator();
            while (iterator.hasNext()) {
                StoredEntry entry = iterator.next().getValue();
                if (entry.ref().sessionKey().equals(sessionKey)) {
                    totalBytes -= entry.ref().totalBytes();
                    iterator.remove();
                }
            }
        }
    }

    /** Returns the current number of retained entries. */
    public int size() {
        synchronized (lock) {
            return entries.size();
        }
    }

    /** Returns the current cumulative UTF-8 byte footprint of retained entries. */
    public long totalBytes() {
        synchronized (lock) {
            return totalBytes;
        }
    }

    /** Looks up an entry and promotes it to most-recently-used only when ownership matches. */
    private StoredEntry getOwnedAndPromote(SessionKey sessionKey, String outputId) {
        if (outputId == null || outputId.isBlank()) {
            return null;
        }
        synchronized (lock) {
            StoredEntry entry = entries.get(outputId);
            if (entry == null || !entry.ref().sessionKey().equals(sessionKey)) {
                return null;
            }
            entries.remove(outputId);
            entries.put(outputId, entry);
            return entry;
        }
    }

    /** Evicts the least-recently-used entry; caller must hold {@link #lock}. */
    private void evictEldestLocked() {
        Iterator<Map.Entry<String, StoredEntry>> iterator = entries.entrySet().iterator();
        if (iterator.hasNext()) {
            StoredEntry evicted = iterator.next().getValue();
            totalBytes -= evicted.ref().totalBytes();
            iterator.remove();
        }
    }

    /** Splits text on Unicode line breaks, returning an empty list for empty content. */
    private static List<String> splitLines(String text) {
        if (text.isEmpty()) {
            return List.of();
        }
        return List.of(text.split("\\R", -1));
    }

    /** Rejects null or whitespace-only correlation identifiers. */
    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
    }

    /** Computes exact UTF-8 bytes without allocating an encoded byte array copy. */
    private static long utf8Length(String text) {
        long bytes = 0L;
        for (int offset = 0; offset < text.length();) {
            int codePoint = text.codePointAt(offset);
            bytes += utf8Length(codePoint);
            offset += Character.charCount(codePoint);
        }
        return bytes;
    }

    /** Returns the UTF-8 width of one Unicode code point. */
    private static int utf8Length(int codePoint) {
        if (codePoint <= 0x7f) {
            return 1;
        }
        if (codePoint <= 0x7ff) {
            return 2;
        }
        if (codePoint <= 0xffff) {
            return 3;
        }
        return 4;
    }

    /** Internal immutable record grouping metadata with pre-split lines. */
    private record StoredEntry(StoredToolOutputRef ref, List<String> lines) {
    }
}
