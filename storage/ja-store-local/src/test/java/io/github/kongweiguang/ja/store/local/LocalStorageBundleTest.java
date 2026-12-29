/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link LocalStorageBundle} verifying directory layout, unified lifecycle, and
 * cross-restart durability across sessions, blobs, and tool outputs.
 *
 * @author kongweiguang
 */
class LocalStorageBundleTest {
    private static final Instant T0 = Instant.parse("2026-12-29T08:30:00Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    @Test
    void openCreatesExpectedSubdirectoriesAndPersistsAcrossReopen(@TempDir Path dir) {
        Path dataDir = dir.resolve("ja-data");
        SessionKey session = new SessionKey("tenant-1", "user-1", "sess-1");
        byte[] blobBytes = "hello-bundle-blob".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = new AttachmentRef(
                "att-1",
                MediaModality.TEXT_DOCUMENT,
                "text/plain",
                "note.txt",
                blobBytes.length,
                LocalPathHasher.sha256Hex(blobBytes));
        String storageKey;
        StoredToolOutputRef outputRef;

        try (LocalStorageBundle bundle = LocalStorageBundle.open(dataDir, FIXED_CLOCK)) {
            assertTrue(Files.isDirectory(bundle.dataDir().resolve("sessions")));
            assertTrue(Files.isDirectory(bundle.dataDir().resolve("blobs")));
            assertTrue(Files.isDirectory(bundle.dataDir().resolve("tool-outputs")));

            bundle.agentStore().create(session, "Bundle session", Map.of("mode", "local"));
            storageKey = bundle.attachmentBlobStore().put(session, ref, blobBytes);
            outputRef = bundle.toolOutputStore().save(
                    session, "run-1", "call-1", "shell", "line-one\nline-two");
        }

        try (LocalStorageBundle reopened = LocalStorageBundle.open(dataDir)) {
            assertEquals("Bundle session", reopened.agentStore().find(session).orElseThrow().title());
            assertArrayEquals(
                    blobBytes,
                    reopened.attachmentBlobStore().get(session, storageKey).orElseThrow());
            assertEquals(
                    "line-two",
                    reopened.toolOutputStore().readLines(session, outputRef.outputId(), 2, 1)
                            .orElseThrow()
                            .content());
        }
    }

    @Test
    void closeIsIdempotentAndClosesChildStores(@TempDir Path dir) {
        LocalStorageBundle bundle = LocalStorageBundle.open(dir.resolve("ja-data"));
        bundle.close();
        bundle.close();
        SessionKey session = SessionKey.of("closed-check");
        assertThrows(
                IllegalStateException.class,
                () -> bundle.attachmentBlobStore().deleteSession(session));
        assertThrows(
                IllegalStateException.class,
                () -> bundle.toolOutputStore().deleteBySession(session));
    }
}
