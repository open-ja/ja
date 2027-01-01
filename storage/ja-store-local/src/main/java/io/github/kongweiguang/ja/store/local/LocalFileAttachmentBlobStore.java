/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Restart-durable local filesystem {@link AttachmentBlobStore} partitioned by a single
 * length-prefixed SHA-256 tenant/user/session digest.
 *
 * <p>Raw attachment bytes live at
 * {@code {blobsDir}/{sha256(len:tenant|len:user|len:session)}/{attachmentId}} and are
 * published atomically through same-directory temporary files, avoiding deeply nested hash paths
 * that risk Windows {@code MAX_PATH} limits. A sibling metadata sidecar under
 * {@code .ja-meta/{attachmentId}} records declared byte length and SHA-256 digest so reads detect
 * disk corruption or tampering even without re-supplying {@link AttachmentRef}.
 *
 * @author kongweiguang
 */
public final class LocalFileAttachmentBlobStore implements AttachmentBlobStore {
    /** Default maximum allowed single attachment size (50 MiB). */
    public static final long DEFAULT_MAX_OBJECT_BYTES = 50L * 1024L * 1024L;
    private static final String META_DIRECTORY_NAME = ".ja-meta";

    private final Path rootDir;
    private final long maxObjectBytes;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /** Creates a local attachment store rooted at {@code blobsDir} with a 50 MiB per-object cap. */
    public LocalFileAttachmentBlobStore(Path blobsDir) {
        this(blobsDir, DEFAULT_MAX_OBJECT_BYTES);
    }

    /** Creates a local attachment store rooted at {@code blobsDir} with an explicit byte limit. */
    public LocalFileAttachmentBlobStore(Path blobsDir, long maxObjectBytes) {
        Objects.requireNonNull(blobsDir, "blobsDir");
        if (maxObjectBytes <= 0L) {
            throw new IllegalArgumentException("maxObjectBytes must be positive");
        }
        try {
            this.rootDir = LocalAtomicFiles.ensureDirectory(blobsDir);
        } catch (IOException error) {
            throw new SessionStorageException("Cannot initialize blob directory: " + blobsDir, error);
        }
        this.maxObjectBytes = maxObjectBytes;
        LocalAtomicFiles.cleanupMatchingFilesRecursively(
                this.rootDir, name -> name.startsWith(".ja-") && name.endsWith(".tmp"), "orphan blob temp");
    }

    /** Returns the canonical root directory holding partitioned attachment blobs. */
    public Path rootDir() {
        return rootDir;
    }

    /**
     * Atomically writes attachment bytes and integrity metadata under the owning session partition.
     *
     * @throws IllegalArgumentException when payload length exceeds {@code maxObjectBytes} or
     *     mismatches {@link AttachmentRef#sizeBytes()} / {@link AttachmentRef#sha256()}
     */
    @Override
    public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(content, "content");
        if (content.length > maxObjectBytes) {
            throw new IllegalArgumentException(
                    "Attachment payload size " + content.length
                            + " exceeds maxObjectBytes " + maxObjectBytes);
        }
        if (content.length != ref.sizeBytes()) {
            throw new IllegalArgumentException(
                    "Attachment payload length " + content.length
                            + " does not match declared sizeBytes " + ref.sizeBytes());
        }
        String actualSha256 = LocalPathHasher.sha256Hex(content);
        if (!actualSha256.equalsIgnoreCase(ref.sha256())) {
            throw new IllegalArgumentException(
                    "Attachment payload SHA-256 digest does not match declared metadata");
        }
        String safeId = LocalPathHasher.validateSafeSegment(ref.attachmentId(), "attachmentId");
        String storageKey = LocalPathHasher.sessionRelativePrefix(sessionKey) + safeId;
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);
        Path target = LocalPathHasher.resolveInside(rootDir, storageKey);
        Path metaFile = metaFileFor(sessionDir, safeId);
        byte[] metaBytes = (ref.sizeBytes() + "\n" + actualSha256).getBytes(StandardCharsets.UTF_8);

        return LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            boolean metaExisted = Files.exists(metaFile);
            try {
                LocalAtomicFiles.writeAtomically(metaFile, metaBytes);
                LocalAtomicFiles.writeAtomically(target, content);
                return storageKey;
            } catch (IOException error) {
                if (!metaExisted) {
                    try {
                        Files.deleteIfExists(metaFile);
                    } catch (IOException ignored) {
                        // Best-effort cleanup of newly created sidecar after data write failure.
                    }
                }
                throw new SessionStorageException(
                        "Cannot write local attachment blob: " + storageKey, error);
            }
        });
    }

    /**
     * Reads attachment bytes after verifying session ownership, declared byte length, and SHA-256
     * digest.
     *
     * @throws SecurityException when {@code storageKey} belongs to another session partition or
     *     contains unsafe path segments
     * @throws JaException when persisted bytes or metadata fail integrity verification
     */
    @Override
    public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
        ensureOpen();
        String safeId = LocalPathHasher.validateOwnershipAndExtractSegment(sessionKey, storageKey);
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);
        Path target = LocalPathHasher.resolveInside(rootDir, storageKey);
        Path metaFile = metaFileFor(sessionDir, safeId);

        return LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            if (!Files.isRegularFile(target)) {
                return Optional.empty();
            }
            try {
                long fileSize = Files.size(target);
                if (fileSize > maxObjectBytes) {
                    throw JaException.invalidAttachment(
                            "Stored attachment blob exceeds maxObjectBytes: " + fileSize);
                }
                byte[] bytes = Files.readAllBytes(target);
                verifyIntegrity(metaFile, safeId, bytes);
                return Optional.of(bytes);
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot read local attachment blob: " + storageKey, error);
            }
        });
    }

    /**
     * Computes the deterministic SHA-256 partitioned storage key matching {@link #put}, returning
     * {@link Optional#empty()} when {@code objectId} is not a safe single path segment.
     */
    @Override
    public Optional<String> resolveStorageKey(SessionKey sessionKey, String objectId) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(objectId, "objectId");
        String safeId;
        try {
            safeId = LocalPathHasher.validateSafeSegment(objectId, "objectId");
        } catch (IllegalArgumentException | SecurityException invalid) {
            return Optional.empty();
        }
        return Optional.of(LocalPathHasher.sessionRelativePrefix(sessionKey) + safeId);
    }

    /**
     * Deletes one attachment blob and its integrity sidecar after verifying session ownership.
     * Missing files succeed idempotently.
     */
    @Override
    public void delete(SessionKey sessionKey, String storageKey) {
        ensureOpen();
        String safeId = LocalPathHasher.validateOwnershipAndExtractSegment(sessionKey, storageKey);
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);
        Path target = LocalPathHasher.resolveInside(rootDir, storageKey);
        Path metaFile = metaFileFor(sessionDir, safeId);

        LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            try {
                Files.deleteIfExists(target);
                Files.deleteIfExists(metaFile);
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot delete local attachment blob: " + storageKey, error);
            }
        });
    }

    /**
     * Deletes every regular blob file and matching {@code .ja-meta} sidecar inside
     * {@code sessionKey}'s partition whose filename starts with {@code objectIdPrefix}.
     *
     * <p>Missing session directories or non-matching prefixes succeed idempotently, and the
     * metadata subdirectory itself is always skipped so prefix deletion cannot remove unrelated
     * sidecars or sibling attachment categories.
     */
    @Override
    public void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        String safePrefix = LocalPathHasher.validateSafeSegment(objectIdPrefix, "objectIdPrefix");
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);

        LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            if (!Files.isDirectory(sessionDir)) {
                return;
            }
            try {
                List<String> matchingNames;
                try (Stream<Path> entries = Files.list(sessionDir)) {
                    matchingNames = entries
                            .filter(Files::isRegularFile)
                            .map(Path::getFileName)
                            .filter(Objects::nonNull)
                            .map(Path::toString)
                            .filter(name -> !META_DIRECTORY_NAME.equals(name) && name.startsWith(safePrefix))
                            .toList();
                }
                for (String name : matchingNames) {
                    Files.deleteIfExists(sessionDir.resolve(name));
                    Files.deleteIfExists(metaFileFor(sessionDir, name));
                }
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot delete local attachment blobs by prefix: " + safePrefix, error);
            }
        });
    }

    /** Recursively removes all attachment blobs and metadata belonging to {@code sessionKey}. */
    @Override
    public void deleteSession(SessionKey sessionKey) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Path sessionDir = LocalPathHasher.sessionDirectory(rootDir, sessionKey);

        LocalAtomicFiles.withStripeLock(sessionDir, () -> {
            ensureOpen();
            try {
                LocalAtomicFiles.deleteRecursively(rootDir, sessionDir);
            } catch (IOException error) {
                throw new SessionStorageException(
                        "Cannot delete attachment directory for session: " + sessionKey.sessionId(),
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
            throw new IllegalStateException("LocalFileAttachmentBlobStore is closed");
        }
    }

    private static Path metaFileFor(Path sessionDir, String safeId) {
        Path metaDir = sessionDir.resolve(META_DIRECTORY_NAME).normalize();
        Path metaFile = metaDir.resolve(safeId).normalize();
        if (!metaFile.startsWith(metaDir) || metaFile.equals(metaDir)) {
            throw new SecurityException("Resolved metadata path escapes session partition");
        }
        return metaFile;
    }

    /** Verifies persisted byte length and SHA-256 digest against the sibling metadata sidecar. */
    private static void verifyIntegrity(Path metaFile, String attachmentId, byte[] bytes)
            throws IOException {
        if (!Files.isRegularFile(metaFile)) {
            throw JaException.invalidAttachment(
                    "Missing integrity metadata for local attachment '" + attachmentId + "'");
        }
        String raw = Files.readString(metaFile, StandardCharsets.UTF_8);
        String[] lines = raw.split("\\R", -1);
        if (lines.length < 2) {
            throw JaException.invalidAttachment(
                    "Corrupt integrity metadata for local attachment '" + attachmentId + "'");
        }
        long expectedSize;
        try {
            expectedSize = Long.parseLong(lines[0].trim());
        } catch (NumberFormatException invalid) {
            throw JaException.invalidAttachment(
                    "Invalid size metadata for local attachment '" + attachmentId + "'");
        }
        String expectedSha256 = lines[1].trim();
        if (bytes.length != expectedSize) {
            throw JaException.invalidAttachment(
                    "Attachment '" + attachmentId + "' declared " + expectedSize
                            + " bytes but read " + bytes.length);
        }
        String actualSha256 = LocalPathHasher.sha256Hex(bytes);
        if (!actualSha256.equalsIgnoreCase(expectedSha256)) {
            throw JaException.invalidAttachment(
                    "Attachment '" + attachmentId
                            + "' SHA-256 digest does not match persisted metadata");
        }
    }
}
