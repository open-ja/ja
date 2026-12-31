/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.RetentionBatchResult;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Contract and cross-store lifecycle tests for {@link JdbcToolOutputStore} covering H2 default
 * and PostgreSQL compatibility modes, paged reads, Unicode line breaks, literal search, strict
 * multi-tenant isolation, validation guards, restart durability, and atomic session purging.
 *
 * @author kongweiguang
 */
class JdbcToolOutputStoreTest {
    private static final Instant FIXED_TIME = Instant.parse("2026-12-31T08:00:00.123456Z");
    private static final Instant EXPECTED_CREATED_AT = Instant.parse("2026-12-31T08:00:00.123Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_TIME, ZoneOffset.UTC);

    private static final SessionKey SESSION_A = new SessionKey("tenant-a", "user-1", "s-1");
    private static final SessionKey SESSION_OTHER_TENANT = new SessionKey("tenant-b", "user-1", "s-1");
    private static final SessionKey SESSION_OTHER_USER = new SessionKey("tenant-a", "user-2", "s-1");
    private static final SessionKey SESSION_OTHER_SESSION = new SessionKey("tenant-a", "user-1", "s-2");

    /** Verifies save, paged reads, overflow safety, and restart durability across instances. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void saveReadLinesAndSurviveSeparateInstance(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        String content = "line-1 alpha\nline-2 beta\nline-3 gamma\nline-4 delta\nline-5 omega";

        JdbcToolOutputStore writer = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);
        StoredToolOutputRef ref = writer.save(SESSION_A, "run-1", "call-1", "shell", content);
        assertEquals(SESSION_A, ref.sessionKey());
        assertEquals("run-1", ref.runId());
        assertEquals("call-1", ref.toolCallId());
        assertEquals("shell", ref.toolName());
        assertEquals(5, ref.totalLines());
        assertEquals(content.getBytes(StandardCharsets.UTF_8).length, ref.totalBytes());
        assertEquals(EXPECTED_CREATED_AT, ref.createdAt());

        JdbcToolOutputStore reader = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);
        ToolOutputSlice first = reader.readLines(SESSION_A, ref.outputId(), 1, 2).orElseThrow();
        assertEquals("line-1 alpha\nline-2 beta", first.content());
        assertEquals(1, first.startLine());
        assertEquals(2, first.endLine());
        assertEquals(5, first.totalLines());
        assertEquals(ref.totalBytes(), first.totalBytes());
        assertTrue(first.truncated());
        assertEquals(0, first.matchCount());

        ToolOutputSlice middle = reader.readLines(SESSION_A, ref.outputId(), 2, 2).orElseThrow();
        assertEquals("line-2 beta\nline-3 gamma", middle.content());
        assertEquals(2, middle.startLine());
        assertEquals(3, middle.endLine());
        assertTrue(middle.truncated());

        ToolOutputSlice maxPage =
                reader.readLines(SESSION_A, ref.outputId(), 4, Integer.MAX_VALUE).orElseThrow();
        assertEquals("line-4 delta\nline-5 omega", maxPage.content());
        assertEquals(4, maxPage.startLine());
        assertEquals(5, maxPage.endLine());
        assertFalse(maxPage.truncated());

        ToolOutputSlice pastEof = reader.readLines(SESSION_A, ref.outputId(), 99, 5).orElseThrow();
        assertEquals("", pastEof.content());
        assertEquals(0, pastEof.startLine());
        assertEquals(0, pastEof.endLine());
        assertEquals(5, pastEof.totalLines());
        assertEquals(ref.totalBytes(), pastEof.totalBytes());
        assertFalse(pastEof.truncated());
    }

    /** Verifies exact {@code split("\\R", -1)} semantics including buffer-boundary CRLF pairs. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void handlesEmptyTrailingNewlinesCrlfAndUnicodeLineBreaks(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        JdbcToolOutputStore store = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);

        StoredToolOutputRef emptyRef = store.save(SESSION_A, "r", "c0", "cat", "");
        assertEquals(0, emptyRef.totalLines());
        assertEquals(0L, emptyRef.totalBytes());
        ToolOutputSlice emptySlice = store.readLines(SESSION_A, emptyRef.outputId(), 1, 10).orElseThrow();
        assertEquals("", emptySlice.content());
        assertEquals(0, emptySlice.startLine());
        assertEquals(0, emptySlice.endLine());
        assertEquals(0, emptySlice.totalLines());
        assertFalse(emptySlice.truncated());

        StoredToolOutputRef trailingRef = store.save(SESSION_A, "r", "c1", "cat", "a\n");
        assertEquals(2, trailingRef.totalLines());
        ToolOutputSlice trailing = store.readLines(SESSION_A, trailingRef.outputId(), 1, 5).orElseThrow();
        assertEquals("a\n", trailing.content());
        assertEquals(1, trailing.startLine());
        assertEquals(2, trailing.endLine());
        assertEquals(2, trailing.totalLines());

        String crlfContent = "one\r\ntwo\r\nthree\r\n";
        StoredToolOutputRef crlfRef = store.save(SESSION_A, "r", "c2", "cat", crlfContent);
        assertEquals(4, crlfRef.totalLines());
        ToolOutputSlice crlfSlice = store.readLines(SESSION_A, crlfRef.outputId(), 1, 10).orElseThrow();
        assertEquals("one\ntwo\nthree\n", crlfSlice.content());
        assertEquals(4, crlfSlice.totalLines());

        String unicodeContent = "ls\u2028ps\u2029nel\u0085cr\rff\fvt\u000Bend";
        StoredToolOutputRef unicodeRef = store.save(SESSION_A, "r", "c3", "cat", unicodeContent);
        assertEquals(7, unicodeRef.totalLines());
        ToolOutputSlice unicodeSlice =
                store.readLines(SESSION_A, unicodeRef.outputId(), 1, 10).orElseThrow();
        assertEquals("ls\nps\nnel\ncr\nff\nvt\nend", unicodeSlice.content());
        assertEquals(7, unicodeSlice.endLine());

        // Place '\r' at index 8191 and '\n' at index 8192 to straddle the stream read buffer.
        String boundaryLine = "a".repeat(8191);
        StoredToolOutputRef boundaryRef =
                store.save(SESSION_A, "r", "c4", "cat", boundaryLine + "\r\nafter");
        assertEquals(2, boundaryRef.totalLines());
        ToolOutputSlice boundarySlice =
                store.readLines(SESSION_A, boundaryRef.outputId(), 1, 10).orElseThrow();
        assertEquals(boundaryLine + "\nafter", boundarySlice.content());
        assertEquals(2, boundarySlice.totalLines());
    }

    /** Verifies literal case-insensitive search, regex safety, whitespace queries, and match truncation. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void searchUsesCaseInsensitiveLiteralMatchingAndReportsFullCount(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        JdbcToolOutputStore store = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);
        String content = String.join(
                "\n",
                "first (a+)+$ .* item",
                "plain line",
                "SECOND (A+)+$ .* item",
                "THIRD (a+)+$ .* ITEM",
                "no-space-here");
        StoredToolOutputRef ref = store.save(SESSION_A, "run-s", "call-s", "grep", content);

        ToolOutputSlice regexLiteral =
                store.search(SESSION_A, ref.outputId(), "(a+)+$ .*", 2).orElseThrow();
        assertEquals("1: first (a+)+$ .* item\n3: SECOND (A+)+$ .* item", regexLiteral.content());
        assertEquals(1, regexLiteral.startLine());
        assertEquals(3, regexLiteral.endLine());
        assertEquals(5, regexLiteral.totalLines());
        assertEquals(ref.totalBytes(), regexLiteral.totalBytes());
        assertEquals(3, regexLiteral.matchCount());
        assertTrue(regexLiteral.truncated());

        ToolOutputSlice whitespace = store.search(SESSION_A, ref.outputId(), " ", 10).orElseThrow();
        assertEquals(4, whitespace.matchCount());
        assertEquals(1, whitespace.startLine());
        assertEquals(4, whitespace.endLine());
        assertFalse(whitespace.truncated());

        ToolOutputSlice missing =
                store.search(SESSION_A, ref.outputId(), "absent-token", 5).orElseThrow();
        assertEquals("", missing.content());
        assertEquals(0, missing.startLine());
        assertEquals(0, missing.endLine());
        assertEquals(5, missing.totalLines());
        assertEquals(0, missing.matchCount());
        assertFalse(missing.truncated());
    }

    /** Verifies strict multi-tenant/user/session isolation and safe handling of invalid IDs. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void enforcesIsolationAndRejectsInvalidInputs(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        JdbcToolOutputStore store = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);
        StoredToolOutputRef ref = store.save(SESSION_A, "run-1", "call-1", "shell", "secret payload");

        assertEquals(Optional.empty(), store.readLines(SESSION_OTHER_TENANT, ref.outputId(), 1, 5));
        assertEquals(Optional.empty(), store.readLines(SESSION_OTHER_USER, ref.outputId(), 1, 5));
        assertEquals(Optional.empty(), store.readLines(SESSION_OTHER_SESSION, ref.outputId(), 1, 5));
        assertEquals(Optional.empty(), store.search(SESSION_OTHER_TENANT, ref.outputId(), "secret", 5));
        assertEquals(Optional.empty(), store.search(SESSION_OTHER_USER, ref.outputId(), "secret", 5));
        assertEquals(Optional.empty(), store.search(SESSION_OTHER_SESSION, ref.outputId(), "secret", 5));

        String oversizedId = "x".repeat(600);
        for (String badId : new String[] {null, "", "   ", "../escape", "missing-id", oversizedId}) {
            assertEquals(Optional.empty(), store.readLines(SESSION_A, badId, 1, 5));
            assertEquals(Optional.empty(), store.search(SESSION_A, badId, "secret", 5));
        }

        assertThrows(IllegalArgumentException.class, () -> store.readLines(SESSION_A, ref.outputId(), 0, 5));
        assertThrows(IllegalArgumentException.class, () -> store.readLines(SESSION_A, ref.outputId(), 1, 0));
        assertThrows(IllegalArgumentException.class, () -> store.search(SESSION_A, ref.outputId(), "", 5));
        assertThrows(IllegalArgumentException.class, () -> store.search(SESSION_A, ref.outputId(), "x", 0));
        assertThrows(IllegalArgumentException.class, () -> store.save(SESSION_A, " ", "c", "t", "x"));
        assertThrows(IllegalArgumentException.class, () -> store.save(SESSION_A, "r", "", "t", "x"));
        assertThrows(IllegalArgumentException.class, () -> store.save(SESSION_A, "r", "c", "  ", "x"));
        assertThrows(
                IllegalArgumentException.class,
                () -> store.save(SESSION_A, "r".repeat(129), "c", "t", "x"));
        assertThrows(
                IllegalArgumentException.class,
                () -> store.save(SESSION_A, "r", "c".repeat(129), "t", "x"));
        assertThrows(
                IllegalArgumentException.class,
                () -> store.save(SESSION_A, "r", "c", "t".repeat(257), "x"));
        SessionKey oversizedTenant = new SessionKey("t".repeat(129), "u", "s");
        assertThrows(
                IllegalArgumentException.class,
                () -> store.save(oversizedTenant, "r", "c", "t", "x"));
    }

    /** Verifies standalone usage without a session index row and atomic cleanup via JdbcAgentStore. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void supportsStandaloneUsageAndPurgesAtomicallyWithJdbcAgentStore(String mode)
            throws SQLException {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentStore agentStore = JdbcTestSupport.store(dataSource);
        JdbcToolOutputStore outputStore = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);

        // Standalone write/read/delete works with zero ja_session_index rows.
        StoredToolOutputRef standalone =
                outputStore.save(SESSION_A, "run-0", "call-0", "cat", "standalone");
        assertEquals(0, JdbcTestSupport.count(dataSource, JdbcAgentSchema.SESSION_INDEX_TABLE));
        assertEquals("standalone", outputStore.readLines(SESSION_A, standalone.outputId(), 1, 5).orElseThrow().content());
        outputStore.deleteBySession(SESSION_A);
        outputStore.deleteBySession(SESSION_A);
        assertTrue(outputStore.readLines(SESSION_A, standalone.outputId(), 1, 5).isEmpty());

        SessionKey deleteKey = new SessionKey("tenant-a", "user-1", "s-delete");
        SessionKey purgeKey = new SessionKey("tenant-a", "user-1", "s-purge");
        SessionKey archivedKey = new SessionKey("tenant-a", "user-1", "s-archived");
        SessionKey survivorKey = new SessionKey("tenant-a", "user-1", "s-survivor");
        agentStore.create(deleteKey, "delete", Map.of());
        agentStore.create(purgeKey, "purge", Map.of());
        agentStore.create(archivedKey, "archived", Map.of());
        agentStore.create(survivorKey, "survivor", Map.of());

        StoredToolOutputRef deleteRef = outputStore.save(deleteKey, "r1", "c1", "sh", "del-out");
        StoredToolOutputRef purgeRef = outputStore.save(purgeKey, "r2", "c2", "sh", "purge-out");
        StoredToolOutputRef archivedRef = outputStore.save(archivedKey, "r3", "c3", "sh", "arch-out");
        StoredToolOutputRef survivorRef = outputStore.save(survivorKey, "r4", "c4", "sh", "surv-out");

        agentStore.delete(deleteKey);
        assertTrue(outputStore.readLines(deleteKey, deleteRef.outputId(), 1, 5).isEmpty());

        agentStore.purge(purgeKey);
        assertTrue(outputStore.readLines(purgeKey, purgeRef.outputId(), 1, 5).isEmpty());

        Instant archivedAt = Instant.parse("2026-01-01T00:00:00Z");
        agentStore.archive(archivedKey, archivedAt);
        RetentionBatchResult batch =
                agentStore.purgeArchivedSessionsBefore(archivedAt.plusSeconds(60), 10);
        assertEquals(1, batch.purged());
        assertTrue(outputStore.readLines(archivedKey, archivedRef.outputId(), 1, 5).isEmpty());

        assertEquals(
                "surv-out",
                outputStore.readLines(survivorKey, survivorRef.outputId(), 1, 5).orElseThrow().content());
        assertEquals(1, JdbcTestSupport.count(dataSource, JdbcAgentSchema.TOOL_OUTPUT_TABLE));
    }

    /** Verifies early slice truncation and past-EOF reads on a 5000-line output. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void readsEarlySlicesAndPastEofOnLargeOutput(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        JdbcToolOutputStore store = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);

        StringBuilder content = new StringBuilder();
        for (int i = 1; i <= 5000; i++) {
            if (i > 1) {
                content.append('\n');
            }
            content.append("row-").append(i).append(" payload");
        }
        String text = content.toString();
        StoredToolOutputRef ref = store.save(SESSION_A, "run-big", "call-big", "cat", text);
        assertEquals(5000, ref.totalLines());
        assertEquals(text.getBytes(StandardCharsets.UTF_8).length, ref.totalBytes());

        ToolOutputSlice early = store.readLines(SESSION_A, ref.outputId(), 1, 3).orElseThrow();
        assertEquals("row-1 payload\nrow-2 payload\nrow-3 payload", early.content());
        assertEquals(1, early.startLine());
        assertEquals(3, early.endLine());
        assertEquals(5000, early.totalLines());
        assertEquals(ref.totalBytes(), early.totalBytes());
        assertTrue(early.truncated());

        ToolOutputSlice tail = store.readLines(SESSION_A, ref.outputId(), 4999, 5).orElseThrow();
        assertEquals("row-4999 payload\nrow-5000 payload", tail.content());
        assertEquals(4999, tail.startLine());
        assertEquals(5000, tail.endLine());
        assertEquals(5000, tail.totalLines());
        assertFalse(tail.truncated());

        ToolOutputSlice pastEof = store.readLines(SESSION_A, ref.outputId(), 5001, 10).orElseThrow();
        assertEquals("", pastEof.content());
        assertEquals(0, pastEof.startLine());
        assertEquals(0, pastEof.endLine());
        assertEquals(5000, pastEof.totalLines());
        assertEquals(ref.totalBytes(), pastEof.totalBytes());
        assertFalse(pastEof.truncated());
    }

    /** Verifies zero-allocation UTF-8 byte counting matches JDK encoding for CJK and surrogate pairs. */
    @ParameterizedTest
    @ValueSource(strings = {"", ";MODE=PostgreSQL"})
    void countsMultibyteUtf8AndSurrogatePairsExactly(String mode) {
        JdbcDataSource dataSource = JdbcTestSupport.dataSource(mode);
        JdbcAgentSchema.install(dataSource);
        JdbcToolOutputStore store = new JdbcToolOutputStore(dataSource, FIXED_CLOCK);

        String content = "ascii\ncjk: 你好世界\nlatin: café\nemoji: 🚀😀👨‍👩‍👧‍👦\nunpaired: \uD83D";
        long expectedBytes = content.getBytes(StandardCharsets.UTF_8).length;
        StoredToolOutputRef ref = store.save(SESSION_A, "run-u8", "call-u8", "echo", content);
        assertEquals(expectedBytes, ref.totalBytes());
        assertEquals(5, ref.totalLines());

        ToolOutputSlice slice = store.readLines(SESSION_A, ref.outputId(), 1, 5).orElseThrow();
        assertEquals(expectedBytes, slice.totalBytes());
        assertEquals(5, slice.totalLines());
        assertEquals(5, slice.endLine());
        assertFalse(slice.truncated());
    }
}
