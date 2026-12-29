/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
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

    @Test
    void resolveStorageKeyMatchesPutRejectsUnsafeSegmentsAndSupportsCrossNodeToolOutputs(@TempDir Path dir) {
        Path blobsDir = dir.resolve("blobs");
        try (LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir)) {
            byte[] payload = "local-det".getBytes(StandardCharsets.UTF_8);
            String putKey = store.put(SESSION_A, refFor("att-det.txt", "text/plain", payload), payload);
            assertEquals(Optional.of(putKey), store.resolveStorageKey(SESSION_A, "att-det.txt"));

            for (String unsafe : new String[] {"", "   ", "../etc/passwd", "a/b", "a\\b", "C:evil", "..", "."}) {
                assertEquals(Optional.empty(), store.resolveStorageKey(SESSION_A, unsafe));
            }
            assertThrows(NullPointerException.class, () -> store.resolveStorageKey(null, "ok"));
            assertThrows(NullPointerException.class, () -> store.resolveStorageKey(SESSION_A, null));

            BlobToolOutputStore nodeA = new BlobToolOutputStore(store);
            BlobToolOutputStore nodeB = new BlobToolOutputStore(store);
            String content = "alpha\nBeta target\ngamma\nbeta second";
            StoredToolOutputRef first = nodeA.save(SESSION_A, "run-1", "call-1", "shell", content);
            nodeA.save(SESSION_A, "run-1", "call-2", "shell", "second");
            nodeA.save(SESSION_A, "run-1", "call-3", "shell", "third");

            // nodeB reads statelessly directly from local storage without any shared in-memory index.
            ToolOutputSlice page = nodeB.readLines(SESSION_A, first.outputId(), 2, 2).orElseThrow();
            assertEquals("Beta target\ngamma", page.content());
            assertEquals(4, page.totalLines());
            assertEquals(content.getBytes(StandardCharsets.UTF_8).length, page.totalBytes());
            ToolOutputSlice hits = nodeB.search(SESSION_A, first.outputId(), "beta", 5).orElseThrow();
            assertEquals(2, hits.matchCount());

            assertTrue(nodeB.readLines(SESSION_B, first.outputId(), 1, 5).isEmpty());
            assertTrue(nodeB.search(SESSION_B, first.outputId(), "beta", 5).isEmpty());
            assertTrue(nodeB.readLines(SESSION_A, "../etc/passwd", 1, 5).isEmpty());
            assertTrue(nodeB.readLines(SESSION_A, "  ", 1, 5).isEmpty());

            store.close();
            assertThrows(IllegalStateException.class, () -> store.resolveStorageKey(SESSION_A, "ok"));
        }
    }

    @Test
    void singleHashPartitionLayoutAndDeleteByPrefixCleansOnlyMatchingEntriesAndSidecars(@TempDir Path dir) {
        Path blobsDir = dir.resolve("blobs");
        SessionKey missingSession = new SessionKey("tenant-missing", "user-1", "session-0");

        String prefixA = LocalPathHasher.sessionRelativePrefix(SESSION_A);
        assertEquals(65, prefixA.length());
        assertEquals(64, prefixA.indexOf('/'));
        assertEquals(blobsDir.toAbsolutePath().normalize(), LocalPathHasher.sessionDirectory(blobsDir, SESSION_A).getParent());

        try (LocalFileAttachmentBlobStore store = new LocalFileAttachmentBlobStore(blobsDir)) {
            // Missing session directory succeeds idempotently.
            store.deleteByPrefix(missingSession, "out-");

            byte[] payload = "prefix-test".getBytes(StandardCharsets.UTF_8);
            String outKey1 = store.put(SESSION_A, refFor("out-1.txt", "text/plain", payload), payload);
            String outKey2 = store.put(SESSION_A, refFor("out-2.txt", "text/plain", payload), payload);
            String attKey = store.put(SESSION_A, refFor("att-1.bin", "application/octet-stream", payload), payload);
            String otherOutKey = store.put(SESSION_B, refFor("out-1.txt", "text/plain", payload), payload);

            Path sessionDirA = LocalPathHasher.sessionDirectory(store.rootDir(), SESSION_A);
            assertTrue(Files.isRegularFile(sessionDirA.resolve(".ja-meta").resolve("out-1.txt")));
            assertTrue(Files.isRegularFile(sessionDirA.resolve(".ja-meta").resolve("out-2.txt")));
            assertTrue(Files.isRegularFile(sessionDirA.resolve(".ja-meta").resolve("att-1.bin")));

            // Non-matching prefix leaves all files and sidecars intact.
            store.deleteByPrefix(SESSION_A, "missing-");
            assertTrue(store.get(SESSION_A, outKey1).isPresent());

            // Deleting "out-" removes only out-* blobs and their .ja-meta sidecars in SESSION_A.
            store.deleteByPrefix(SESSION_A, "out-");
            assertEquals(Optional.empty(), store.get(SESSION_A, outKey1));
            assertEquals(Optional.empty(), store.get(SESSION_A, outKey2));
            assertFalse(Files.exists(sessionDirA.resolve(".ja-meta").resolve("out-1.txt")));
            assertFalse(Files.exists(sessionDirA.resolve(".ja-meta").resolve("out-2.txt")));
            assertArrayEquals(payload, store.get(SESSION_A, attKey).orElseThrow());
            assertTrue(Files.isRegularFile(sessionDirA.resolve(".ja-meta").resolve("att-1.bin")));
            assertArrayEquals(payload, store.get(SESSION_B, otherOutKey).orElseThrow());

            // Attempting a prefix matching ".ja-meta" never deletes the metadata directory.
            store.deleteByPrefix(SESSION_A, ".ja");
            assertTrue(Files.isDirectory(sessionDirA.resolve(".ja-meta")));
            assertArrayEquals(payload, store.get(SESSION_A, attKey).orElseThrow());

            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, ""));
            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, "../escape"));
            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, "out/sub"));
            assertThrows(NullPointerException.class, () -> store.deleteByPrefix(null, "out-"));
            assertThrows(NullPointerException.class, () -> store.deleteByPrefix(SESSION_A, null));

            store.close();
            assertThrows(IllegalStateException.class, () -> store.deleteByPrefix(SESSION_A, "out-"));
        }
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
