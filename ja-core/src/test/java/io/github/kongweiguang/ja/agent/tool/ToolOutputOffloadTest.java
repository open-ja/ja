/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for bounded tool output offloading, LRU eviction, tenant isolation, and
 * {@link ReadToolOutputTool}.
 *
 * @author kongweiguang
 */
class ToolOutputOffloadTest {
    private static final Clock FIXED_CLOCK =
            Clock.fixed(Instant.parse("2026-12-29T07:00:00Z"), ZoneOffset.UTC);

    /** Verifies small outputs pass through untouched without writing to the store. */
    @Test
    void belowThresholdPassesThroughWithoutStoring() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store);
        ToolResult result = ToolResult.text("small output");

        ToolResult projected = projector.project(context("t1", "u1", "s1"), tool("bash", ToolFlags.defaults()), result);

        assertSame(result, projected);
        assertEquals(0, store.size());
    }

    /** Verifies byte overflow saves the full payload before replacing with preview and pointer. */
    @Test
    void byteOverflowOffloadsAndAllowsFullInspection() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 512, 100);
        String head = "HEAD-MARKER-";
        String tail = "-TAIL-MARKER";
        String original = head + "a".repeat(2000) + tail;

        ToolCallContext ctx = context("tenantA", "user1", "sess1");
        ToolResult projected = projector.project(ctx, tool("bash", ToolFlags.defaults()), ToolResult.text(original));

        assertEquals(1, store.size());
        String projectedText = projected.text();
        assertTrue(projectedText.startsWith("HEAD-"));
        assertTrue(projectedText.endsWith("MARKER"));
        assertTrue(projectedText.contains("[full output offloaded: outputId="));
        assertTrue(projectedText.contains("totalBytes=" + utf8Length(original)));
        assertTrue(projectedText.contains("totalLines=1"));
        assertTrue(projectedText.contains("call read_tool_output"));
        Map<String, Object> offload = JsonMaps.getObject(asMap(projected.details()), "offload");
        String outputId = JsonMaps.getString(offload, "outputId");
        assertEquals("BYTE_LIMIT", JsonMaps.getString(offload, "reason"));
        assertEquals(utf8Length(original), JsonMaps.getInt(offload, "totalBytes"));

        Optional<ToolOutputSlice> readBack = store.readLines(ctx.sessionKey(), outputId, 1, 10);
        assertTrue(readBack.isPresent());
        assertEquals(original, readBack.get().content());
        assertEquals(1, readBack.get().startLine());
        assertEquals(1, readBack.get().endLine());
        assertFalse(readBack.get().truncated());
    }

    /** Verifies line overflow triggers offloading with LINE_LIMIT reason. */
    @Test
    void lineOverflowOffloadsWithLineLimitReason() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 65_536, 10);
        String original = IntStream.rangeClosed(1, 50)
                .mapToObj(index -> "row-" + index)
                .collect(Collectors.joining("\n"));

        ToolResult projected = projector.project(
                context("t1", "u1", "s1"), tool("log_dump", ToolFlags.defaults()), ToolResult.text(original));

        assertEquals(1, store.size());
        assertTrue(projected.text().startsWith("row-1\n"));
        assertTrue(projected.text().endsWith("row-50"));
        assertTrue(projected.text().contains("totalLines=50"));
        Map<String, Object> offload = JsonMaps.getObject(asMap(projected.details()), "offload");
        assertEquals("LINE_LIMIT", JsonMaps.getString(offload, "reason"));
    }

    /** Verifies simultaneous byte and line overflow reports BYTE_AND_LINE_LIMIT. */
    @Test
    void combinedOverflowReportsBothReasons() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 512, 10);
        String original = IntStream.rangeClosed(1, 50)
                .mapToObj(index -> "row-" + index + "-" + "x".repeat(40))
                .collect(Collectors.joining("\n"));

        ToolResult projected = projector.project(
                context("t1", "u1", "s1"), tool("log_dump", ToolFlags.defaults()), ToolResult.text(original));

        Map<String, Object> offload = JsonMaps.getObject(asMap(projected.details()), "offload");
        assertEquals("BYTE_AND_LINE_LIMIT", JsonMaps.getString(offload, "reason"));
    }

    /** Verifies non-prunable tools are never offloaded even beyond both thresholds. */
    @Test
    void nonPrunableToolNeverOffloads() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 256, 5);
        ToolResult result = ToolResult.text("x".repeat(2000));
        ToolFlags flags = ToolFlags.builder().prunable(false).build();

        ToolResult projected = projector.project(context("t1", "u1", "s1"), tool("critical", flags), result);

        assertSame(result, projected);
        assertEquals(0, store.size());
    }

    /** Verifies read_tool_output is never offloaded even if mistakenly configured prunable=true. */
    @Test
    void readToolOutputNeverOffloadsEvenWhenPrunable() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 256, 5);
        ToolResult result = ToolResult.text("x".repeat(2000));
        AgentTool spoofedReadTool = tool(ReadToolOutputTool.TOOL_NAME, ToolFlags.defaults());

        ToolResult projected = projector.project(context("t1", "u1", "s1"), spoofedReadTool, result);

        assertSame(result, projected);
        assertEquals(0, store.size());
    }

    /** Verifies store failures gracefully fall back to DefaultToolOutputProjector truncation. */
    @Test
    void storeFailureFallsBackToDefaultProjector() {
        ToolOutputStore failingStore = new ToolOutputStore() {
            @Override
            public StoredToolOutputRef save(
                    SessionKey sessionKey, String runId, String toolCallId, String toolName, String content) {
                throw new IllegalStateException("storage unavailable with secret-payload");
            }

            @Override
            public Optional<ToolOutputSlice> readLines(
                    SessionKey sessionKey, String outputId, int startLine, int maxLines) {
                return Optional.empty();
            }

            @Override
            public Optional<ToolOutputSlice> search(
                    SessionKey sessionKey, String outputId, String query, int maxMatches) {
                return Optional.empty();
            }

            @Override
            public void deleteBySession(SessionKey sessionKey) {
                // No state retained.
            }
        };
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(failingStore, 512, 50);
        String original = "BEGIN-" + "z".repeat(2000) + "-END";

        ToolResult projected = projector.project(
                context("t1", "u1", "s1"), tool("bash", ToolFlags.defaults()), ToolResult.text(original));

        assertTrue(projected.text().startsWith("BEGIN-"));
        assertTrue(projected.text().endsWith("-END"));
        assertTrue(projected.text().contains("[tool output truncated:"));
        assertTrue(utf8Length(projected.text()) <= 512);
        Map<String, Object> truncation = JsonMaps.getObject(asMap(projected.details()), "truncation");
        assertEquals("BYTE_LIMIT", JsonMaps.getString(truncation, "reason"));
    }

    /** Verifies payloads exceeding the in-memory store byte budget fall back cleanly without evicting cache. */
    @Test
    void singleEntryLargerThanStoreBudgetFallsBackWithoutEvictingExisting() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore(10, 1024L, FIXED_CLOCK);
        SessionKey session = SessionKey.of("s1");
        StoredToolOutputRef existing = store.save(session, "r1", "c1", "bash", "keep-me");
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 256, 50);

        ToolResult projected = projector.project(
                context("default", "default", "s1"),
                tool("bash", ToolFlags.defaults()),
                ToolResult.text("x".repeat(2048)));

        assertTrue(projected.text().contains("[tool output truncated:"));
        assertEquals(1, store.size());
        assertEquals("keep-me", store.readLines(session, existing.outputId(), 1, 5).orElseThrow().content());
    }

    /** Verifies LRU count eviction promotes authorized reads and ignores unauthorized probes. */
    @Test
    void lruCountEvictionRespectsAuthorizedAccessOnly() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore(2, 10_000L, FIXED_CLOCK);
        SessionKey owner = new SessionKey("t1", "u1", "s1");
        SessionKey other = new SessionKey("t2", "u1", "s1");

        StoredToolOutputRef first = store.save(owner, "r1", "c1", "bash", "first");
        StoredToolOutputRef second = store.save(owner, "r1", "c2", "bash", "second");
        // Unauthorized probe must NOT promote first.
        assertTrue(store.readLines(other, first.outputId(), 1, 10).isEmpty());
        // Authorized read promotes first so second becomes the eldest.
        assertTrue(store.readLines(owner, first.outputId(), 1, 10).isPresent());
        StoredToolOutputRef third = store.save(owner, "r1", "c3", "bash", "third");

        assertEquals(2, store.size());
        assertTrue(store.readLines(owner, first.outputId(), 1, 10).isPresent());
        assertTrue(store.readLines(owner, second.outputId(), 1, 10).isEmpty());
        assertTrue(store.readLines(owner, third.outputId(), 1, 10).isPresent());
    }

    /** Verifies cumulative UTF-8 byte budget eviction and accurate byte tracking. */
    @Test
    void lruByteEvictionEnforcesCumulativeBudget() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore(10, 20L, FIXED_CLOCK);
        SessionKey owner = SessionKey.of("s1");

        StoredToolOutputRef ref1 = store.save(owner, "r1", "c1", "bash", "1234567890");
        StoredToolOutputRef ref2 = store.save(owner, "r1", "c2", "bash", "abcdefghij");
        assertEquals(20L, store.totalBytes());

        StoredToolOutputRef ref3 = store.save(owner, "r1", "c3", "bash", "ABCDEFGHIJ");
        assertEquals(2, store.size());
        assertEquals(20L, store.totalBytes());
        assertTrue(store.readLines(owner, ref1.outputId(), 1, 1).isEmpty());
        assertTrue(store.readLines(owner, ref2.outputId(), 1, 1).isPresent());
        assertTrue(store.readLines(owner, ref3.outputId(), 1, 1).isPresent());
    }

    /** Verifies strict tenant, user, and session isolation on store and ReadToolOutputTool. */
    @Test
    void crossTenantUserAndSessionAccessAreDenied() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        SessionKey owner = new SessionKey("tenantA", "userA", "session1");
        StoredToolOutputRef ref = store.save(owner, "r1", "c1", "bash", "secret-token-123");
        ReadToolOutputTool readTool = new ReadToolOutputTool(store);
        Map<String, Object> args = JsonMaps.of("outputId", ref.outputId());

        List<ToolCallContext> unauthorized = List.of(
                context("tenantB", "userA", "session1"),
                context("tenantA", "userB", "session1"),
                context("tenantA", "userA", "session2"));

        for (ToolCallContext attacker : unauthorized) {
            assertTrue(store.readLines(attacker.sessionKey(), ref.outputId(), 1, 10).isEmpty());
            assertTrue(store.search(attacker.sessionKey(), ref.outputId(), "secret", 10).isEmpty());
            ToolResult result = readTool.execute(attacker, args, CancellationToken.none(), ToolUpdateSink.noop())
                    .toCompletableFuture()
                    .join();
            assertTrue(result.isError());
            assertTrue(result.text().contains("not found or inaccessible"));
        }

        ToolResult ownerResult = readTool.execute(
                context("tenantA", "userA", "session1"),
                args,
                CancellationToken.none(),
                ToolUpdateSink.noop())
                .toCompletableFuture()
                .join();
        assertFalse(ownerResult.isError());
        assertTrue(ownerResult.text().contains("secret-token-123"));
    }

    /** Verifies paged line reads, truncation flags, out-of-range slices, and empty output. */
    @Test
    void readLinesSupportsPagingEmptyAndOutOfRange() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        SessionKey session = SessionKey.of("s1");
        String text = IntStream.rangeClosed(1, 5)
                .mapToObj(index -> "line-" + index)
                .collect(Collectors.joining("\n"));
        StoredToolOutputRef ref = store.save(session, "r1", "c1", "bash", text);

        ToolOutputSlice page1 = store.readLines(session, ref.outputId(), 1, 2).orElseThrow();
        assertEquals("line-1\nline-2", page1.content());
        assertEquals(1, page1.startLine());
        assertEquals(2, page1.endLine());
        assertEquals(5, page1.totalLines());
        assertTrue(page1.truncated());

        ToolOutputSlice page3 = store.readLines(session, ref.outputId(), 5, 10).orElseThrow();
        assertEquals("line-5", page3.content());
        assertEquals(5, page3.startLine());
        assertEquals(5, page3.endLine());
        assertFalse(page3.truncated());

        ToolOutputSlice beyond = store.readLines(session, ref.outputId(), 10, 5).orElseThrow();
        assertEquals("", beyond.content());
        assertEquals(0, beyond.startLine());
        assertEquals(0, beyond.endLine());
        assertEquals(5, beyond.totalLines());
        assertFalse(beyond.truncated());

        StoredToolOutputRef emptyRef = store.save(session, "r1", "c2", "bash", "");
        assertEquals(0, emptyRef.totalLines());
        assertEquals(0L, emptyRef.totalBytes());
        ToolOutputSlice emptySlice = store.readLines(session, emptyRef.outputId(), 1, 5).orElseThrow();
        assertEquals(0, emptySlice.endLine());
        assertEquals("", emptySlice.content());
    }

    /** Verifies case-insensitive literal substring search treats regex metacharacters literally. */
    @Test
    void literalSearchHandlesRegexCharactersAndMatchCap() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        SessionKey session = SessionKey.of("s1");
        String text = String.join(
                "\n",
                "ok line",
                "ERROR: (a+)+$ [tag] one",
                "info line",
                "error: (a+)+$ [TAG] two",
                "Error: (a+)+$ [tag] three");
        StoredToolOutputRef ref = store.save(session, "r1", "c1", "bash", text);

        ToolOutputSlice slice = store.search(session, ref.outputId(), "(a+)+$ [tag]", 2).orElseThrow();
        assertEquals(3, slice.matchCount());
        assertTrue(slice.truncated());
        assertEquals(2, slice.startLine());
        assertEquals(4, slice.endLine());
        assertEquals("2: ERROR: (a+)+$ [tag] one\n4: error: (a+)+$ [TAG] two", slice.content());

        ToolOutputSlice noMatch = store.search(session, ref.outputId(), "missing", 10).orElseThrow();
        assertEquals(0, noMatch.matchCount());
        assertEquals(0, noMatch.startLine());
        assertEquals(0, noMatch.endLine());
        assertFalse(noMatch.truncated());
        assertEquals("", noMatch.content());

        assertThrows(IllegalArgumentException.class, () -> store.search(session, ref.outputId(), "", 5));
    }

    /** Verifies attachment blocks remain untouched and excluded from offload sizing. */
    @Test
    void attachmentsArePreservedAndExcludedFromOffloadThreshold() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 512, 50);
        ImageContent image = new ImageContent("A".repeat(10_000), "image/png");
        DocumentContent document = new DocumentContent("B".repeat(10_000), "application/pdf", "doc.pdf");

        ToolResult smallText = ToolResult.of(List.of(TextContent.of("short"), image, document), null, false);
        assertSame(smallText, projector.project(context("t1", "u1", "s1"), tool("vision", ToolFlags.defaults()), smallText));
        assertEquals(0, store.size());

        String bigText = "HEAD-" + "m".repeat(2000) + "-TAIL";
        ToolResult largeText = ToolResult.of(List.of(TextContent.of(bigText), image, document), null, false);
        ToolResult projected = projector.project(context("t1", "u1", "s1"), tool("vision", ToolFlags.defaults()), largeText);

        assertEquals(1, store.size());
        assertEquals(3, projected.content().size());
        TextContent preview = assertInstanceOf(TextContent.class, projected.content().get(0));
        assertTrue(preview.text().contains("[full output offloaded: outputId="));
        assertFalse(preview.text().contains(image.base64Data()));
        assertEquals(image, projected.content().get(1));
        assertEquals(document, projected.content().get(2));
    }

    /** Verifies exact UTF-8 byte and line accounting with CJK characters and emoji surrogate pairs. */
    @Test
    void cjkAndSurrogatePairByteAndLineAccuracy() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        OffloadingToolOutputProjector projector = new OffloadingToolOutputProjector(store, 512, 100);
        String line1 = "中文头部😀".repeat(40);
        String line2 = "中间内容汉字".repeat(40);
        String line3 = "中文尾部🚀".repeat(40);
        String original = line1 + "\n" + line2 + "\n" + line3;
        int expectedBytes = utf8Length(original);

        ToolCallContext ctx = context("t1", "u1", "s1");
        ToolResult projected = projector.project(ctx, tool("cjk", ToolFlags.defaults()), ToolResult.text(original));

        // Verify round-trip encoding produces no replacement characters from broken code points.
        byte[] encoded = projected.text().getBytes(StandardCharsets.UTF_8);
        String decoded = new String(encoded, StandardCharsets.UTF_8);
        assertEquals(projected.text(), decoded);
        assertFalse(decoded.contains("\uFFFD"));
        assertTrue(encoded.length <= 512);

        Map<String, Object> offload = JsonMaps.getObject(asMap(projected.details()), "offload");
        assertEquals(expectedBytes, JsonMaps.getInt(offload, "totalBytes"));
        assertEquals(3, JsonMaps.getInt(offload, "totalLines"));

        String outputId = JsonMaps.getString(offload, "outputId");
        ToolOutputSlice stored = store.readLines(ctx.sessionKey(), outputId, 2, 1).orElseThrow();
        assertEquals(line2, stored.content());
        assertEquals(expectedBytes, stored.totalBytes());
        assertEquals(3, stored.totalLines());
    }

    /** Verifies ReadToolOutputTool flags, hard caps, search mode, and invalid argument errors. */
    @Test
    void readToolOutputToolFlagsCapsAndValidation() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        ReadToolOutputTool readTool = new ReadToolOutputTool(store);
        assertEquals(ReadToolOutputTool.TOOL_NAME, readTool.definition().name());
        assertTrue(readTool.flags().readOnly());
        assertTrue(readTool.flags().concurrencySafe());
        assertFalse(readTool.flags().prunable());
        assertEquals(ReplayPolicy.SAFE, readTool.flags().replayPolicy());

        ToolCallContext ctx = context("t1", "u1", "s1");
        String manyLines = IntStream.rangeClosed(1, 650)
                .mapToObj(index -> "entry-" + index)
                .collect(Collectors.joining("\n"));
        StoredToolOutputRef ref = store.save(ctx.sessionKey(), ctx.runId(), "c1", "bash", manyLines);

        ToolResult capped = readTool.execute(
                ctx,
                JsonMaps.of(
                        "outputId", ref.outputId(),
                        "startLine", 1,
                        "maxLines", 9999),
                CancellationToken.none(),
                ToolUpdateSink.noop())
                .toCompletableFuture()
                .join();
        assertFalse(capped.isError());
        Map<String, Object> readDetails = asMap(capped.details());
        assertEquals(1, JsonMaps.getInt(readDetails, "startLine"));
        assertEquals(ReadToolOutputTool.MAX_LINES_LIMIT, JsonMaps.getInt(readDetails, "endLine"));
        assertEquals(Boolean.TRUE, JsonMaps.getBoolean(readDetails, "truncated"));

        ToolResult searchCapped = readTool.execute(
                ctx,
                JsonMaps.of(
                        "outputId", ref.outputId(),
                        "query", "ENTRY-",
                        "maxMatches", 9999),
                CancellationToken.none(),
                ToolUpdateSink.noop())
                .toCompletableFuture()
                .join();
        assertFalse(searchCapped.isError());
        Map<String, Object> searchDetails = asMap(searchCapped.details());
        assertEquals(650, JsonMaps.getInt(searchDetails, "matchCount"));
        assertEquals(Boolean.TRUE, JsonMaps.getBoolean(searchDetails, "truncated"));
        assertEquals(ReadToolOutputTool.MAX_MATCHES_LIMIT, JsonMaps.getInt(searchDetails, "endLine"));

        assertTrue(readTool.execute(ctx, Map.of(), CancellationToken.none(), ToolUpdateSink.noop())
                .toCompletableFuture()
                .join()
                .isError());
        assertTrue(readTool.execute(
                ctx,
                JsonMaps.of("outputId", ref.outputId(), "startLine", 0),
                CancellationToken.none(),
                ToolUpdateSink.noop())
                .toCompletableFuture()
                .join()
                .isError());
        assertTrue(readTool.execute(
                ctx,
                JsonMaps.of("outputId", ref.outputId(), "query", ""),
                CancellationToken.none(),
                ToolUpdateSink.noop())
                .toCompletableFuture()
                .join()
                .isError());
    }

    /** Verifies deleteBySession removes only the targeted session and reclaims its bytes. */
    @Test
    void deleteBySessionRemovesOnlyTargetPartition() {
        InMemoryToolOutputStore store = new InMemoryToolOutputStore();
        SessionKey sessionA = new SessionKey("t1", "u1", "sA");
        SessionKey sessionB = new SessionKey("t1", "u1", "sB");

        StoredToolOutputRef a1 = store.save(sessionA, "r1", "c1", "bash", "aaaa");
        StoredToolOutputRef a2 = store.save(sessionA, "r1", "c2", "bash", "bbbb");
        StoredToolOutputRef b1 = store.save(sessionB, "r2", "c3", "bash", "ccccc");

        store.deleteBySession(sessionA);

        assertEquals(1, store.size());
        assertEquals(5L, store.totalBytes());
        assertTrue(store.readLines(sessionA, a1.outputId(), 1, 5).isEmpty());
        assertTrue(store.readLines(sessionA, a2.outputId(), 1, 5).isEmpty());
        assertTrue(store.readLines(sessionB, b1.outputId(), 1, 5).isPresent());
    }

    /** Builds an explicit tenant-scoped call context. */
    private static ToolCallContext context(String tenantId, String userId, String sessionId) {
        SessionKey sessionKey = new SessionKey(tenantId, userId, sessionId);
        return new ToolCallContext(
                sessionKey, RunKey.of(sessionKey, "run-1"), "call-1", "exec-call-1", 0, null, null);
    }

    /** Builds a minimal test tool with the supplied name and flags. */
    private static AgentTool tool(String name, ToolFlags flags) {
        return Tools.define(
                name,
                "test tool",
                JsonMaps.of("type", "object"),
                flags,
                (context, arguments, cancellation, updates) -> CompletableFuture.completedFuture(
                        ToolResult.text("unused")));
    }

    /** Casts tool result details expected to be a JSON object map. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }

    /** Computes exact UTF-8 byte length. */
    private static int utf8Length(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }
}
