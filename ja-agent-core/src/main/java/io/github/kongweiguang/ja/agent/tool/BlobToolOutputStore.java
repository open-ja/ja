/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Optional {@link ToolOutputStore} adapter backed by an external {@link AttachmentBlobStore}.
 *
 * <p>Stores each offloaded UTF-8 tool output as a {@code text/plain} blob under the owning
 * {@link SessionKey} and verifies SHA-256 integrity on every read through {@link StoredAttachment}.
 * A bounded LRU index tracks {@code outputId -> (outputRef, attachmentRef, storageKey)} in memory
 * for fast single-node ownership checks and paging; multi-node clusters sharing object storage
 * require a shared metadata index or deterministic key lookup to resolve {@code outputId} across
 * pods.
 *
 * <p>{@link #deleteBySession(SessionKey)} removes only tracked tool-output objects via
 * {@link AttachmentBlobStore#delete(SessionKey, String)} rather than calling
 * {@link AttachmentBlobStore#deleteSession(SessionKey)} so sharing one blob store with session
 * media attachments never deletes user attachments.
 *
 * @author kongweiguang
 */
public final class BlobToolOutputStore implements ToolOutputStore {
    /** Default maximum number of indexed tool outputs retained in this node's LRU map. */
    public static final int DEFAULT_MAX_ENTRIES = 1024;
    private static final String TEXT_PLAIN_MIME = "text/plain";
    private static final System.Logger LOGGER =
            System.getLogger(BlobToolOutputStore.class.getName());

    private final AttachmentBlobStore blobStore;
    private final int maxEntries;
    private final Clock clock;
    private final Object lock = new Object();
    /** Updated explicitly only on authorized reads so cross-tenant probes never alter LRU order. */
    private final LinkedHashMap<String, StoredOutputMeta> index = new LinkedHashMap<>();

    /** Creates a blob-backed tool output store with default index capacity and UTC clock. */
    public BlobToolOutputStore(AttachmentBlobStore blobStore) {
        this(blobStore, DEFAULT_MAX_ENTRIES, Clock.systemUTC());
    }

    /** Creates a blob-backed tool output store with explicit index capacity and UTC clock. */
    public BlobToolOutputStore(AttachmentBlobStore blobStore, int maxEntries) {
        this(blobStore, maxEntries, Clock.systemUTC());
    }

    /** Creates a blob-backed tool output store with explicit index capacity and clock. */
    public BlobToolOutputStore(AttachmentBlobStore blobStore, int maxEntries, Clock clock) {
        this.blobStore = Objects.requireNonNull(blobStore, "blobStore");
        if (blobStore.isInline()) {
            throw new IllegalArgumentException(
                    "BlobToolOutputStore requires an external (non-inline) AttachmentBlobStore");
        }
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be at least 1");
        }
        this.maxEntries = maxEntries;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Persists UTF-8 output bytes in the configured {@link AttachmentBlobStore} and indexes the
     * returned {@code storageKey} under {@code outputId}.
     */
    @Override
    public StoredToolOutputRef save(
            SessionKey sessionKey, String runId, String toolCallId, String toolName, String content) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        requireNonBlank(runId, "runId");
        requireNonBlank(toolCallId, "toolCallId");
        requireNonBlank(toolName, "toolName");
        Objects.requireNonNull(content, "content");

        byte[] payload = content.getBytes(StandardCharsets.UTF_8);
        int totalLines = splitLines(content).size();
        String outputId = "out-" + UUID.randomUUID();
        AttachmentRef attachmentRef = new AttachmentRef(
                outputId,
                MediaModality.TEXT_DOCUMENT,
                TEXT_PLAIN_MIME,
                outputId + ".txt",
                payload.length,
                sha256Hex(payload));
        String storageKey = blobStore.put(sessionKey, attachmentRef, payload);
        if (storageKey == null || storageKey.isBlank()) {
            throw new IllegalStateException(
                    "AttachmentBlobStore returned blank storage key for tool output: " + outputId);
        }

        StoredToolOutputRef ref = new StoredToolOutputRef(
                outputId,
                sessionKey,
                runId,
                toolCallId,
                toolName,
                payload.length,
                totalLines,
                clock.instant());
        StoredOutputMeta meta = new StoredOutputMeta(ref, attachmentRef, storageKey);

        List<StoredOutputMeta> evicted = new ArrayList<>();
        synchronized (lock) {
            while (!index.isEmpty() && index.size() >= maxEntries) {
                StoredOutputMeta eldest = evictEldestLocked();
                if (eldest != null) {
                    evicted.add(eldest);
                }
            }
            index.put(outputId, meta);
        }
        for (StoredOutputMeta item : evicted) {
            deleteBlobBestEffort(item);
        }
        return ref;
    }

    /** Reads a 1-indexed page of lines after verifying session ownership and SHA-256 integrity. */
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
        StoredOutputMeta meta = getOwnedAndPromote(sessionKey, outputId);
        if (meta == null) {
            return Optional.empty();
        }
        Optional<List<String>> maybeLines = loadVerifiedLines(meta);
        if (maybeLines.isEmpty()) {
            return Optional.empty();
        }
        List<String> lines = maybeLines.get();
        StoredToolOutputRef ref = meta.ref();
        if (lines.isEmpty() || startLine > lines.size()) {
            return Optional.of(new ToolOutputSlice(
                    ref.outputId(), "", 0, 0, ref.totalLines(), ref.totalBytes(), false, 0));
        }
        int fromIndex = startLine - 1;
        int toIndex = Math.min(lines.size(), fromIndex + maxLines);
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
     * Performs a case-insensitive literal substring search after verifying session ownership and
     * SHA-256 integrity.
     *
     * <p>Uses literal matching rather than regular expressions so untrusted queries cannot trigger
     * catastrophic backtracking (ReDoS).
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
        StoredOutputMeta meta = getOwnedAndPromote(sessionKey, outputId);
        if (meta == null) {
            return Optional.empty();
        }
        Optional<List<String>> maybeLines = loadVerifiedLines(meta);
        if (maybeLines.isEmpty()) {
            return Optional.empty();
        }
        String needle = query.toLowerCase(Locale.ROOT);
        List<String> lines = maybeLines.get();
        List<String> matched = new ArrayList<>();
        int totalMatches = 0;
        int firstMatchedLine = 0;
        int lastReturnedLine = 0;
        for (int lineIndex = 0; lineIndex < lines.size(); lineIndex++) {
            String line = lines.get(lineIndex);
            if (!line.toLowerCase(Locale.ROOT).contains(needle)) {
                continue;
            }
            totalMatches++;
            if (matched.size() < maxMatches) {
                int lineNumber = lineIndex + 1;
                if (firstMatchedLine == 0) {
                    firstMatchedLine = lineNumber;
                }
                lastReturnedLine = lineNumber;
                matched.add(lineNumber + ": " + line);
            }
        }
        StoredToolOutputRef ref = meta.ref();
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

    /**
     * Deletes every tool output currently indexed under {@code sessionKey}.
     *
     * <p>Deletes individual tracked keys instead of {@link AttachmentBlobStore#deleteSession} so
     * sharing the blob store with session media attachments never removes user attachments.
     */
    @Override
    public void deleteBySession(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        List<StoredOutputMeta> removed = new ArrayList<>();
        synchronized (lock) {
            Iterator<Map.Entry<String, StoredOutputMeta>> iterator = index.entrySet().iterator();
            while (iterator.hasNext()) {
                StoredOutputMeta meta = iterator.next().getValue();
                if (meta.ref().sessionKey().equals(sessionKey)) {
                    removed.add(meta);
                    iterator.remove();
                }
            }
        }
        for (StoredOutputMeta meta : removed) {
            deleteBlobBestEffort(meta);
        }
    }

    /** Returns the number of tool outputs currently tracked in the local LRU index. */
    public int indexedSize() {
        synchronized (lock) {
            return index.size();
        }
    }

    private Optional<List<String>> loadVerifiedLines(StoredOutputMeta meta) {
        Optional<byte[]> maybeBytes = blobStore.get(meta.ref().sessionKey(), meta.storageKey());
        if (maybeBytes.isEmpty()) {
            return Optional.empty();
        }
        // Reuses StoredAttachment's byte-length and SHA-256 verification.
        StoredAttachment verified = new StoredAttachment(meta.attachmentRef(), maybeBytes.get());
        String text = new String(verified.content(), StandardCharsets.UTF_8);
        return Optional.of(splitLines(text));
    }

    private StoredOutputMeta getOwnedAndPromote(SessionKey sessionKey, String outputId) {
        if (outputId == null || outputId.isBlank()) {
            return null;
        }
        synchronized (lock) {
            StoredOutputMeta meta = index.get(outputId);
            if (meta == null || !meta.ref().sessionKey().equals(sessionKey)) {
                return null;
            }
            index.remove(outputId);
            index.put(outputId, meta);
            return meta;
        }
    }

    private StoredOutputMeta evictEldestLocked() {
        Iterator<Map.Entry<String, StoredOutputMeta>> iterator = index.entrySet().iterator();
        if (!iterator.hasNext()) {
            return null;
        }
        StoredOutputMeta evicted = iterator.next().getValue();
        iterator.remove();
        return evicted;
    }

    private void deleteBlobBestEffort(StoredOutputMeta meta) {
        try {
            blobStore.delete(meta.ref().sessionKey(), meta.storageKey());
        } catch (RuntimeException cleanupError) {
            LOGGER.log(
                    System.Logger.Level.WARNING,
                    "Failed to delete tool output blob ("
                            + cleanupError.getClass().getSimpleName() + ")");
        }
    }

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

    private static String sha256Hex(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", error);
        }
    }

    /** Metadata binding an offloaded output handle to its external blob storage key. */
    private record StoredOutputMeta(
            StoredToolOutputRef ref,
            AttachmentRef attachmentRef,
            String storageKey) {
    }
}
