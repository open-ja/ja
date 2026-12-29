/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link LocalFileAttachmentBlobStore} covering round-trip durability, SHA-256
 * tamper detection, cross-tenant rejection, traversal rejection, atomic overwrite, and cleanup.
 *
 * @author kongweiguang
 */
class LocalFileAttachmentBlobStoreTest {
    private static final SessionKey SESSION_A = new SessionKey("tenant-a", "user-1", "session-1");
    private static final SessionKey SESSION_B = new SessionKey("tenant-b", "user-1", "session-1");

    @Test
    void putGetOverwriteDeleteAndRestartRoundTrip(@TempDir Path dir) throws IOException {
        Path blobsDir = dir.resolve("blobs");
        byte[] payload = "binary-payload-v1".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("report.pdf", "application/pdf", payload);
        String storageKey;

        try (LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir)) {
            storageKey = store.put(SESSION_A, ref, payload);
            assertFalse(storageKey.contains("tenant-a"));
            assertTrue(storageKey.endsWith("/report.pdf"));

            Path expectedPath = blobsDir.resolve(storageKey);
            assertTrue(Files.isRegularFile(expectedPath));
            assertArrayEquals(payload, store.get(SESSION_A, storageKey).orElseThrow());

            byte[] updated = "binary-payload-version-2".getBytes(StandardCharsets.UTF_8);
            AttachmentRef updatedRef = refFor("report.pdf", "application/pdf", updated);
            String updatedKey = store.put(SESSION_A, updatedRef, updated);
            assertEquals(storageKey, updatedKey);
            assertArrayEquals(updated, store.get(SESSION_A, storageKey).orElseThrow());
        }

        // Reopen to confirm disk durability without in-memory state.
        try (LocalFileAttachmentBlobStore reopened = new LocalFileAttachmentBlobStore(blobsDir)) {
            assertArrayEquals(
                    "binary-payload-version-2".getBytes(StandardCharsets.UTF_8),
                    reopened.get(SESSION_A, storageKey).orElseThrow());

            reopened.delete(SESSION_A, storageKey);
            assertEquals(Optional.empty(), reopened.get(SESSION_A, storageKey));
            // Idempotent repeat delete.
            reopened.delete(SESSION_A, storageKey);
            assertNoTempFiles(blobsDir);
        }
    }

    @Test
    void detectsTamperedBytesAndMissingMetadataSidecar(@TempDir Path dir) throws IOException {
        Path blobsDir = dir.resolve("blobs");
        try (LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir)) {
            byte[] payload = "integrity-protected".getBytes(StandardCharsets.UTF_8);
            String storageKey = store.put(SESSION_A, refFor("doc-1.bin", "application/octet-stream", payload), payload);

            Path blobFile = blobsDir.resolve(storageKey);
            byte[] tampered = payload.clone();
            tampered[0] ^= 0x5A;
            Files.write(blobFile, tampered);

            JaException mismatch = assertThrows(JaException.class, () -> store.get(SESSION_A, storageKey));
            assertTrue(mismatch.getMessage().contains("SHA-256"));

            // Also reject when metadata sidecar is deleted out from under a present blob.
            byte[] sizeTampered = "short".getBytes(StandardCharsets.UTF_8);
            Files.write(blobFile, sizeTampered);
            Path metaFile = blobFile.resolveSibling(".ja-meta").resolve("doc-1.bin");
            assertThrows(JaException.class, () -> store.get(SESSION_A, storageKey));

            Files.deleteIfExists(metaFile);
            assertThrows(JaException.class, () -> store.get(SESSION_A, storageKey));
        }
    }

    @Test
    void rejectsCrossTenantAccessAndPathTraversal(@TempDir Path dir) {
        Path blobsDir = dir.resolve("blobs");
        try (LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir)) {
            byte[] payload = "secret".getBytes(StandardCharsets.UTF_8);
            String keyA = store.put(SESSION_A, refFor("secret.txt", "text/plain", payload), payload);

            assertThrows(SecurityException.class, () -> store.get(SESSION_B, keyA));
            assertThrows(SecurityException.class, () -> store.delete(SESSION_B, keyA));
            assertTrue(store.get(SESSION_A, keyA).isPresent());

            String prefixA = LocalPathHasher.sessionRelativePrefix(SESSION_A);
            assertThrows(SecurityException.class, () -> store.get(SESSION_A, prefixA + "../escape"));
            assertThrows(SecurityException.class, () -> store.get(SESSION_A, prefixA + "sub/file"));
            assertThrows(SecurityException.class, () -> store.get(SESSION_A, "../outside"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.put(SESSION_A, refFor("../escape", "text/plain", payload), payload));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.put(SESSION_A, refFor("a/b", "text/plain", payload), payload));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.put(SESSION_A, refFor("a\\b", "text/plain", payload), payload));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.put(SESSION_A, refFor("C:evil", "text/plain", payload), payload));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.put(SESSION_A, refFor("..", "text/plain", payload), payload));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.put(SESSION_A, refFor(".", "text/plain", payload), payload));
        }
    }

    @Test
    void enforcesMaxObjectBytesSizeAndDigestMatch(@TempDir Path dir) {
        Path blobsDir = dir.resolve("blobs");
        try (LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir, 8L)) {
            byte[] tooLarge = "123456789".getBytes(StandardCharsets.UTF_8);
            AttachmentRef largeRef = refFor("big.bin", "application/octet-stream", tooLarge);
            assertThrows(IllegalArgumentException.class, () -> store.put(SESSION_A, largeRef, tooLarge));

            byte[] valid = "1234".getBytes(StandardCharsets.UTF_8);
            AttachmentRef wrongSize = new AttachmentRef(
                    "bad-size", MediaModality.TEXT_DOCUMENT, "text/plain", "bad-size", 5L,
                    LocalPathHasher.sha256Hex(valid));
            assertThrows(IllegalArgumentException.class, () -> store.put(SESSION_A, wrongSize, valid));

            AttachmentRef wrongHash = new AttachmentRef(
                    "bad-hash", MediaModality.TEXT_DOCUMENT, "text/plain", "bad-hash", valid.length,
                    "0".repeat(64));
            assertThrows(IllegalArgumentException.class, () -> store.put(SESSION_A, wrongHash, valid));
        }
    }

    @Test
    void deleteSessionIsIsolatedAndCloseIsIdempotent(@TempDir Path dir) {
        Path blobsDir = dir.resolve("blobs");
        LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir);
        byte[] payload = "keep-or-delete".getBytes(StandardCharsets.UTF_8);
        String keyA1 = store.put(SESSION_A, refFor("a-1.txt", "text/plain", payload), payload);
        String keyA2 = store.put(SESSION_A, refFor("a-2.txt", "text/plain", payload), payload);
        String keyB = store.put(SESSION_B, refFor("b-1.txt", "text/plain", payload), payload);

        store.deleteSession(SESSION_A);
        // Deleting an already-empty session is a safe no-op.
        store.deleteSession(SESSION_A);

        assertEquals(Optional.empty(), store.get(SESSION_A, keyA1));
        assertEquals(Optional.empty(), store.get(SESSION_A, keyA2));
        assertArrayEquals(payload, store.get(SESSION_B, keyB).orElseThrow());

        store.close();
        store.close();
        assertThrows(IllegalStateException.class, () -> store.get(SESSION_B, keyB));
        assertThrows(IllegalStateException.class, () -> store.deleteSession(SESSION_B));
    }

    private static AttachmentRef refFor(String id, String mimeType, byte[] payload) {
        return new AttachmentRef(
                id,
                MediaModality.TEXT_DOCUMENT,
                mimeType,
                id,
                payload.length,
                LocalPathHasher.sha256Hex(payload));
    }

    private static void assertNoTempFiles(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            assertTrue(paths.filter(Files::isRegularFile)
                    .noneMatch(path -> path.getFileName().toString().endsWith(".tmp")));
        }
    }
}
