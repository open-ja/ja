/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link LocalFileToolOutputStore} covering persistence across restart, paged
 * reading, literal case-insensitive search, cross-tenant isolation, traversal rejection, and
 * session cleanup.
 *
 * @author kongweiguang
 */
class LocalFileToolOutputStoreTest {
    private static final Instant FIXED_TIME = Instant.parse("2026-12-29T08:00:00Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_TIME, ZoneOffset.UTC);
    private static final SessionKey SESSION_A = new SessionKey("tenant-a", "user-1", "s-1");
    private static final SessionKey SESSION_B = new SessionKey("tenant-b", "user-1", "s-1");

    @Test
    void saveReadLinesSearchAndSurviveReopen(@TempDir Path dir) {
        Path outputsDir = dir.resolve("tool-outputs");
        String content = "line-1 alpha\nLine-2 Regex.*[a-z]+\nline-3 middle\nLINE-4 regex.*[a-z]+\nline-5 omega";
        StoredToolOutputRef ref;

        try (LocalFileToolOutputStore store = new LocalFileToolOutputStore(outputsDir, FIXED_CLOCK)) {
            ref = store.save(SESSION_A, "run-1", "call-1", "shell", content);
            assertEquals(SESSION_A, ref.sessionKey());
            assertEquals(5, ref.totalLines());
            assertEquals(content.getBytes(StandardCharsets.UTF_8).length, ref.totalBytes());
            assertEquals(FIXED_TIME, ref.createdAt());
        }

        try (LocalFileToolOutputStore reopened = new LocalFileToolOutputStore(outputsDir, FIXED_CLOCK)) {
            ToolOutputSlice page = reopened.readLines(SESSION_A, ref.outputId(), 2, 2).orElseThrow();
            assertEquals("Line-2 Regex.*[a-z]+\nline-3 middle", page.content());
            assertEquals(2, page.startLine());
            assertEquals(3, page.endLine());
            assertEquals(5, page.totalLines());
            assertTrue(page.truncated());

            ToolOutputSlice tail = reopened.readLines(SESSION_A, ref.outputId(), 5, 10).orElseThrow();
            assertEquals("line-5 omega", tail.content());
            assertEquals(5, tail.startLine());
            assertEquals(5, tail.endLine());
            assertFalse(tail.truncated());

            ToolOutputSlice outOfRange = reopened.readLines(SESSION_A, ref.outputId(), 99, 5).orElseThrow();
            assertEquals("", outOfRange.content());
            assertEquals(0, outOfRange.startLine());
            assertEquals(0, outOfRange.endLine());
            assertFalse(outOfRange.truncated());

            // Literal case-insensitive search treats regex metacharacters as plain text.
            ToolOutputSlice search = reopened.search(SESSION_A, ref.outputId(), "regex.*[a-z]+", 1).orElseThrow();
            assertEquals("2: Line-2 Regex.*[a-z]+", search.content());
            assertEquals(2, search.startLine());
            assertEquals(2, search.endLine());
            assertEquals(2, search.matchCount());
            assertTrue(search.truncated());

            ToolOutputSlice noMatch = reopened.search(SESSION_A, ref.outputId(), "not-present", 5).orElseThrow();
            assertEquals("", noMatch.content());
            assertEquals(0, noMatch.matchCount());
            assertFalse(noMatch.truncated());
        }
    }

    @Test
    void enforcesCrossTenantIsolationTraversalSafetyAndEmptyContent(@TempDir Path dir) {
        Path outputsDir = dir.resolve("tool-outputs");
        try (LocalFileToolOutputStore store = new LocalFileToolOutputStore(outputsDir, FIXED_CLOCK)) {
            StoredToolOutputRef refA = store.save(SESSION_A, "run-1", "call-1", "grep", "secret data");
            StoredToolOutputRef emptyRef = store.save(SESSION_A, "run-1", "call-2", "cat", "");
            assertEquals(0, emptyRef.totalLines());
            assertEquals(0L, emptyRef.totalBytes());

            ToolOutputSlice emptySlice = store.readLines(SESSION_A, emptyRef.outputId(), 1, 10).orElseThrow();
            assertEquals("", emptySlice.content());
            assertEquals(0, emptySlice.startLine());
            assertEquals(0, emptySlice.endLine());

            assertEquals(Optional.empty(), store.readLines(SESSION_B, refA.outputId(), 1, 5));
            assertEquals(Optional.empty(), store.search(SESSION_B, refA.outputId(), "secret", 5));
            assertEquals(Optional.empty(), store.readLines(SESSION_A, "../escape", 1, 5));
            assertEquals(Optional.empty(), store.search(SESSION_A, "a/b", "secret", 5));
            assertEquals(Optional.empty(), store.readLines(SESSION_A, "missing-id", 1, 5));
            assertEquals(Optional.empty(), store.readLines(SESSION_A, null, 1, 5));

            assertThrows(IllegalArgumentException.class, () -> store.readLines(SESSION_A, refA.outputId(), 0, 5));
            assertThrows(IllegalArgumentException.class, () -> store.readLines(SESSION_A, refA.outputId(), 1, 0));
            assertThrows(IllegalArgumentException.class, () -> store.search(SESSION_A, refA.outputId(), "", 5));
            assertThrows(IllegalArgumentException.class, () -> store.search(SESSION_A, refA.outputId(), "x", 0));
        }
    }

    @Test
    void deleteBySessionRemovesOnlyTargetSessionAndCloseIsIdempotent(@TempDir Path dir) {
        Path outputsDir = dir.resolve("tool-outputs");
        LocalFileToolOutputStore store = new LocalFileToolOutputStore(outputsDir, FIXED_CLOCK);
        StoredToolOutputRef refA = store.save(SESSION_A, "run-a", "c-a", "shell", "output-a");
        StoredToolOutputRef refB = store.save(SESSION_B, "run-b", "c-b", "shell", "output-b");

        store.deleteBySession(SESSION_A);
        store.deleteBySession(SESSION_A);

        assertTrue(store.readLines(SESSION_A, refA.outputId(), 1, 5).isEmpty());
        assertEquals("output-b", store.readLines(SESSION_B, refB.outputId(), 1, 5).orElseThrow().content());

        store.close();
        store.close();
        assertThrows(IllegalStateException.class, () -> store.readLines(SESSION_B, refB.outputId(), 1, 5));
    }

    /** Regression test verifying {@code fromIndex + maxLines} never overflows 32-bit int. */
    @Test
    void readLinesHandlesIntegerMaxValueWithoutOverflow(@TempDir Path dir) {
        try (LocalFileToolOutputStore store =
                new LocalFileToolOutputStore(dir.resolve("tool-outputs"), FIXED_CLOCK)) {
            StringBuilder content = new StringBuilder();
            for (int i = 1; i <= 12; i++) {
                if (i > 1) {
                    content.append('\n');
                }
                content.append("line-").append(i);
            }
            StoredToolOutputRef ref = store.save(SESSION_A, "run-1", "call-1", "shell", content.toString());
            ToolOutputSlice slice = store.readLines(SESSION_A, ref.outputId(), 10, Integer.MAX_VALUE).orElseThrow();
            assertEquals("line-10\nline-11\nline-12", slice.content());
            assertEquals(10, slice.startLine());
            assertEquals(12, slice.endLine());
            assertFalse(slice.truncated());
        }
    }
}
