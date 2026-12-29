/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for stateless {@link BlobToolOutputStore} covering cross-node deterministic reads,
 * tenant/user/session isolation, scoped prefix deletion preserving media attachments, and invalid
 * identifier rejection.
 *
 * @author kongweiguang
 */
class BlobToolOutputStoreTest {
    private static final Clock FIXED_CLOCK =
            Clock.fixed(Instant.parse("2026-12-29T09:00:00Z"), ZoneOffset.UTC);
    private static final SessionKey OWNER = new SessionKey("tenant-a", "user-1", "session-1");
    private static final SessionKey OTHER_TENANT = new SessionKey("tenant-b", "user-1", "session-1");
    private static final SessionKey OTHER_USER = new SessionKey("tenant-a", "user-2", "session-1");
    private static final SessionKey OTHER_SESSION = new SessionKey("tenant-a", "user-1", "session-2");

    @Test
    void crossNodeInstanceReadsAndSearchesDeterministically() {
        try (InMemoryAttachmentBlobStore shared = new InMemoryAttachmentBlobStore()) {
            BlobToolOutputStore nodeA = new BlobToolOutputStore(shared, FIXED_CLOCK);
            BlobToolOutputStore nodeB = new BlobToolOutputStore(shared, FIXED_CLOCK);

            String content = "line-1 alpha\nline-2 Beta (a+)+$\nline-3 gamma\nline-4 BETA";
            int expectedBytes = content.getBytes(StandardCharsets.UTF_8).length;
            StoredToolOutputRef ref = nodeA.save(OWNER, "run-1", "call-1", "shell", content);

            ToolOutputSlice page = nodeB.readLines(OWNER, ref.outputId(), 2, 2).orElseThrow();
            assertEquals(ref.outputId(), page.outputId());
            assertEquals("line-2 Beta (a+)+$\nline-3 gamma", page.content());
            assertEquals(2, page.startLine());
            assertEquals(3, page.endLine());
            assertEquals(4, page.totalLines());
            assertEquals(expectedBytes, page.totalBytes());
            assertTrue(page.truncated());
            assertEquals(0, page.matchCount());

            ToolOutputSlice hits = nodeB.search(OWNER, ref.outputId(), "beta", 1).orElseThrow();
            assertEquals("2: line-2 Beta (a+)+$", hits.content());
            assertEquals(2, hits.startLine());
            assertEquals(2, hits.endLine());
            assertEquals(4, hits.totalLines());
            assertEquals(expectedBytes, hits.totalBytes());
            assertEquals(2, hits.matchCount());
            assertTrue(hits.truncated());

            // Empty payload round-trips cleanly across nodes.
            StoredToolOutputRef empty = nodeA.save(OWNER, "run-1", "call-2", "shell", "");
            ToolOutputSlice emptySlice = nodeB.readLines(OWNER, empty.outputId(), 1, 5).orElseThrow();
            assertEquals("", emptySlice.content());
            assertEquals(0, emptySlice.startLine());
            assertEquals(0, emptySlice.endLine());
            assertEquals(0, emptySlice.totalLines());
            assertEquals(0L, emptySlice.totalBytes());
            assertFalse(emptySlice.truncated());
        }
    }

    @Test
    void enforcesCrossTenantUserAndSessionIsolationAcrossNodes() {
        try (InMemoryAttachmentBlobStore shared = new InMemoryAttachmentBlobStore()) {
            BlobToolOutputStore nodeA = new BlobToolOutputStore(shared, FIXED_CLOCK);
            BlobToolOutputStore nodeB = new BlobToolOutputStore(shared, FIXED_CLOCK);

            StoredToolOutputRef ref = nodeA.save(OWNER, "run-1", "call-1", "shell", "secret-token");
            for (SessionKey unauthorized : List.of(OTHER_TENANT, OTHER_USER, OTHER_SESSION)) {
                assertTrue(nodeB.readLines(unauthorized, ref.outputId(), 1, 5).isEmpty());
                assertTrue(nodeB.search(unauthorized, ref.outputId(), "secret", 5).isEmpty());
                assertTrue(nodeA.readLines(unauthorized, ref.outputId(), 1, 5).isEmpty());
            }
        }
    }

    @Test
    void deleteBySessionRemovesOnlyToolOutputsAndPreservesMediaAttachmentsAndSiblings() {
        try (InMemoryAttachmentBlobStore shared = new InMemoryAttachmentBlobStore()) {
            BlobToolOutputStore nodeA = new BlobToolOutputStore(shared, FIXED_CLOCK);
            BlobToolOutputStore nodeB = new BlobToolOutputStore(shared, FIXED_CLOCK);

            byte[] mediaBytes = new byte[] {1, 2, 3, 4};
            AttachmentRef mediaRef = new AttachmentRef(
                    "att-1",
                    MediaModality.IMAGE,
                    "image/png",
                    "pic.png",
                    mediaBytes.length,
                    "0".repeat(64));
            String mediaKey = shared.put(OWNER, mediaRef, mediaBytes);

            StoredToolOutputRef ownerOut = nodeA.save(OWNER, "run-1", "call-1", "shell", "owner-out");
            StoredToolOutputRef otherOut =
                    nodeA.save(OTHER_SESSION, "run-2", "call-2", "shell", "sibling-out");

            // Node B deletes OWNER outputs without ever having written them.
            nodeB.deleteBySession(OWNER);

            assertTrue(nodeA.readLines(OWNER, ownerOut.outputId(), 1, 5).isEmpty());
            assertTrue(nodeB.readLines(OWNER, ownerOut.outputId(), 1, 5).isEmpty());
            assertTrue(shared.get(OWNER, mediaKey).isPresent());
            assertEquals(
                    "sibling-out",
                    nodeB.readLines(OTHER_SESSION, otherOut.outputId(), 1, 5).orElseThrow().content());
        }
    }

    @Test
    void invalidAndNullOutputIdsReturnEmptyWithoutThrowing() {
        try (InMemoryAttachmentBlobStore shared = new InMemoryAttachmentBlobStore()) {
            BlobToolOutputStore store = new BlobToolOutputStore(shared, FIXED_CLOCK);
            for (String invalid : new String[] {"", "   ", "../etc/passwd", "a/b", "k".repeat(600)}) {
                assertTrue(store.readLines(OWNER, invalid, 1, 5).isEmpty());
                assertTrue(store.search(OWNER, invalid, "needle", 5).isEmpty());
            }
            assertTrue(store.readLines(OWNER, null, 1, 5).isEmpty());
            assertTrue(store.search(OWNER, null, "needle", 5).isEmpty());
        }
    }
}
