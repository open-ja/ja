/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Stateless {@link ToolOutputStore} adapter backed directly by an {@link AttachmentBlobStore}.
 *
 * <p>Every offloaded UTF-8 tool output is stored under a deterministic {@code "out-" + UUID}
 * object identifier within the owning {@link SessionKey} partition. Reads and searches resolve
 * the storage key directly via {@link AttachmentBlobStore#resolveStorageKey(SessionKey, String)}
 * without maintaining any node-local index, so cross-node access works immediately and uniformly.
 *
 * <p>{@link #deleteBySession(SessionKey)} removes only tool-output blobs matching the
 * {@value #OUTPUT_ID_PREFIX} prefix via
 * {@link AttachmentBlobStore#deleteByPrefix(SessionKey, String)} so sharing a blob store with
 * session media attachments never removes user attachments.
 *
 * @author kongweiguang
 */
public final class BlobToolOutputStore implements ToolOutputStore {
    private static final String OUTPUT_ID_PREFIX = "out-";
    private static final String TEXT_PLAIN_MIME = "text/plain";

    private final AttachmentBlobStore blobStore;
    private final Clock clock;

    /** Creates a stateless blob-backed tool output store using the UTC system clock. */
    public BlobToolOutputStore(AttachmentBlobStore blobStore) {
        this(blobStore, Clock.systemUTC());
    }

    /** Creates a stateless blob-backed tool output store using the supplied clock. */
    public BlobToolOutputStore(AttachmentBlobStore blobStore, Clock clock) {
        this.blobStore = Objects.requireNonNull(blobStore, "blobStore");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Persists UTF-8 output bytes in the configured {@link AttachmentBlobStore} under a fresh
     * {@code "out-" + UUID} identifier.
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
        String outputId = OUTPUT_ID_PREFIX + UUID.randomUUID();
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
        return new StoredToolOutputRef(
                outputId,
                sessionKey,
                runId,
                toolCallId,
                toolName,
                payload.length,
                totalLines,
                clock.instant());
    }

    /** Reads a 1-indexed page of lines via deterministic storage-key resolution. */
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
        return loadOutput(sessionKey, outputId)
                .map(output -> sliceLines(output, startLine, maxLines));
    }

    /**
     * Performs a case-insensitive literal substring search via deterministic storage-key lookup.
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
        return loadOutput(sessionKey, outputId)
                .map(output -> searchLines(output, query, maxMatches));
    }

    /**
     * Deletes every tool output blob belonging to {@code sessionKey} using prefix deletion so
     * media attachments sharing the same blob store remain intact.
     */
    @Override
    public void deleteBySession(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        blobStore.deleteByPrefix(sessionKey, OUTPUT_ID_PREFIX);
    }

    /** Resolves and loads UTF-8 output lines statelessly from the backing blob store. */
    private Optional<LoadedOutput> loadOutput(SessionKey sessionKey, String outputId) {
        // Restrict reads to the tool-output prefix so shared blob stores cannot expose session attachments.
        if (outputId == null || outputId.isBlank() || !outputId.startsWith(OUTPUT_ID_PREFIX)) {
            return Optional.empty();
        }
        Optional<String> resolvedKey = blobStore.resolveStorageKey(sessionKey, outputId);
        if (resolvedKey.isEmpty()) {
            return Optional.empty();
        }
        Optional<byte[]> maybeBytes = blobStore.get(sessionKey, resolvedKey.get());
        if (maybeBytes.isEmpty()) {
            return Optional.empty();
        }
        byte[] bytes = maybeBytes.get();
        String text = new String(bytes, StandardCharsets.UTF_8);
        return Optional.of(new LoadedOutput(outputId, splitLines(text), bytes.length));
    }

    private static ToolOutputSlice sliceLines(LoadedOutput output, int startLine, int maxLines) {
        List<String> lines = output.lines();
        if (lines.isEmpty() || startLine > lines.size()) {
            return new ToolOutputSlice(
                    output.outputId(), "", 0, 0, lines.size(), output.totalBytes(), false, 0);
        }
        int fromIndex = startLine - 1;
        // Widen to long before adding so maxLines = Integer.MAX_VALUE with startLine > 1 cannot overflow.
        int toIndex = (int) Math.min(lines.size(), (long) fromIndex + (long) maxLines);
        String sliceText = String.join("\n", lines.subList(fromIndex, toIndex));
        boolean truncated = toIndex < lines.size();
        return new ToolOutputSlice(
                output.outputId(),
                sliceText,
                startLine,
                toIndex,
                lines.size(),
                output.totalBytes(),
                truncated,
                0);
    }

    private static ToolOutputSlice searchLines(LoadedOutput output, String query, int maxMatches) {
        String needle = query.toLowerCase(Locale.ROOT);
        List<String> lines = output.lines();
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
        if (totalMatches == 0) {
            return new ToolOutputSlice(
                    output.outputId(), "", 0, 0, lines.size(), output.totalBytes(), false, 0);
        }
        return new ToolOutputSlice(
                output.outputId(),
                String.join("\n", matched),
                firstMatchedLine,
                lastReturnedLine,
                lines.size(),
                output.totalBytes(),
                totalMatches > maxMatches,
                totalMatches);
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

    /** Decoded output content ready for paging or literal substring search. */
    private record LoadedOutput(
            String outputId,
            List<String> lines,
            long totalBytes) {
    }
}
