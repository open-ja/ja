/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.local;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.file.DirectoryListing;
import io.github.kongweiguang.ja.sandbox.file.FileContent;
import io.github.kongweiguang.ja.sandbox.file.FileInfo;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Package-private unit tests covering {@link LocalSandboxProvider} partition symlink guards and
 * {@link LocalSandboxFiles} exclusive writes, post-move stat resilience, and bounded listing.
 *
 * @author kongweiguang
 */
class LocalSandboxInternalsTest {
    @TempDir
    Path tempDir;

    @Test
    void rejectsMismatchedCanonicalSessionPartition() throws IOException {
        Path root = Files.createDirectories(tempDir.resolve("root"));
        Path otherPartition = Files.createDirectories(root.resolve("other-partition"));

        assertThrows(
                SandboxException.class,
                () -> LocalSandboxProvider.verifySessionPartitionCanonical(
                        root, otherPartition, "expected-partition"));
    }

    @Test
    void rejectsSymlinkedSessionPartitionInSandboxedMode() throws IOException {
        Path root = Files.createDirectories(tempDir.resolve("sandbox-root"));
        SessionKey sessionA = new SessionKey("tenant-a", "user-1", "sess-a");
        SessionKey sessionB = new SessionKey("tenant-b", "user-1", "sess-b");
        String partitionA = LocalSandboxProvider.partitionKey(sessionA);
        String partitionB = LocalSandboxProvider.partitionKey(sessionB);
        Path dirB = Files.createDirectories(root.resolve(partitionB));
        Path linkA = root.resolve(partitionA);
        try {
            Files.createSymbolicLink(linkA, dirB);
        } catch (UnsupportedOperationException | IOException error) {
            Assumptions.assumeTrue(
                    false, "Filesystem/OS does not permit creating symlinks: " + error.getMessage());
            return;
        }

        LocalSandboxProvider provider = LocalSandboxProvider.sandboxed(root);
        ToolCallContext ctxA = context(sessionA);
        assertThrows(SandboxException.class, () -> provider.acquire(ctxA, CancellationToken.none()));
    }

    @Test
    void writesExclusivelyHandlesEmptyOverwriteLimitAndLeavesNoTempFiles() throws IOException {
        Path root = Files.createDirectories(tempDir.resolve("write-root"));
        SandboxPolicy policy = SandboxPolicy.builder().maxWriteBytes(16L).build();
        LocalSandboxFiles files = new LocalSandboxFiles(LocalPathPolicy.sandboxed(root), policy);

        FileInfo created = files.write("data.txt", FileContent.ofUtf8("hello"), CancellationToken.none());
        assertEquals("data.txt", created.path());
        assertEquals(5L, created.sizeBytes());

        FileInfo overwritten = files.write("data.txt", FileContent.ofUtf8("world!"), CancellationToken.none());
        assertEquals(6L, overwritten.sizeBytes());
        assertEquals("world!", files.read("data.txt", CancellationToken.none()).asUtf8String());

        FileInfo empty = files.write("empty.txt", FileContent.ofUtf8(""), CancellationToken.none());
        assertEquals(0L, empty.sizeBytes());
        assertEquals("", files.read("empty.txt", CancellationToken.none()).asUtf8String());

        assertThrows(
                SandboxException.class,
                () -> files.write("too-big.txt", FileContent.ofUtf8("0123456789abcdefX"), CancellationToken.none()));

        try (Stream<Path> entries = Files.list(root)) {
            assertTrue(entries.noneMatch(path -> path.getFileName().toString().startsWith(".ja-tmp-")));
        }
    }

    @Test
    void returnsDeterministicMetadataWhenPostMoveStatFails() throws IOException {
        Path root = Files.createDirectories(tempDir.resolve("stat-fail-root"));
        LocalSandboxFiles files = new LocalSandboxFiles(
                LocalPathPolicy.sandboxed(root),
                SandboxPolicy.defaults(),
                target -> {
                    throw new IOException("simulated post-move stat hiccup");
                });

        FileInfo info = files.write("sub/note.txt", FileContent.ofUtf8("committed"), CancellationToken.none());
        assertEquals("sub/note.txt", info.path());
        assertEquals(9L, info.sizeBytes());
        assertEquals("committed", Files.readString(root.resolve("sub/note.txt")));
    }

    /** Verifies POSIX-only ambiguous characters deterministically, including on Windows test hosts. */
    @Test
    void validatesRepresentableSegmentsAgainstTheSelectedHostModel() {
        for (String invalid : List.of("a\\b.txt", "a:b.txt", "bad\0name.txt")) {
            assertThrows(
                    SandboxException.class,
                    () -> LocalPathPolicy.validateRepresentableSegment(invalid, true));
        }
        assertDoesNotThrow(() -> LocalPathPolicy.validateRepresentableSegment("a\\b.txt", false));
        assertDoesNotThrow(() -> LocalPathPolicy.validateRepresentableSegment("C:", false));
        assertDoesNotThrow(() -> LocalPathPolicy.validateRepresentableSegment("a_b\nc\n", true));
    }

    /** Confirms a literal POSIX backslash entry fails listing while logical sibling operations stay exact. */
    @Test
    void rejectsUnrepresentablePosixListingAndKeepsLogicalSiblingOperationsExact() throws IOException {
        Assumptions.assumeTrue(File.separatorChar == '/', "Literal backslash filenames require POSIX");
        Path root = Files.createDirectories(tempDir.resolve("alias-root"));
        Path literalEntry = root.resolve("a\\b.txt");
        Path logicalEntry = root.resolve("a").resolve("b.txt");
        Files.createDirectories(logicalEntry.getParent());
        Files.writeString(literalEntry, "literal-entry");
        Files.writeString(logicalEntry, "logical-entry");
        LocalSandboxFiles files = new LocalSandboxFiles(
                LocalPathPolicy.sandboxed(root), SandboxPolicy.defaults());

        assertThrows(SandboxException.class, () -> files.list("", CancellationToken.none()));
        assertEquals("logical-entry", files.read("a/b.txt", CancellationToken.none()).asUtf8String());
        assertEquals("a/b.txt", files.stat("a/b.txt", CancellationToken.none()).orElseThrow().path());
        assertEquals(
                "a/b.txt",
                files.write("a/b.txt", FileContent.ofUtf8("updated-entry"), CancellationToken.none()).path());
        assertEquals("updated-entry", Files.readString(logicalEntry));
        assertEquals("literal-entry", Files.readString(literalEntry));
        assertTrue(files.delete("a/b.txt", CancellationToken.none()));
        assertFalse(Files.exists(logicalEntry));
        assertEquals("literal-entry", Files.readString(literalEntry));

        Files.delete(literalEntry);
        Files.writeString(root.resolve("a:b.txt"), "colon-entry");
        assertThrows(SandboxException.class, () -> files.list("", CancellationToken.none()));
    }

    /** Exercises whitespace-only POSIX names through post-move metadata, replacement, stat, and listing. */
    @Test
    void preservesWhitespaceOnlyPosixFilenameAcrossWriteReplacementAndListing() throws IOException {
        Assumptions.assumeTrue(File.separatorChar == '/', "Whitespace-only filename test requires POSIX");
        Path root = Files.createDirectories(tempDir.resolve("whitespace-root"));
        LocalSandboxFiles files = new LocalSandboxFiles(
                LocalPathPolicy.sandboxed(root), SandboxPolicy.defaults());
        String name = "   ";

        FileInfo created = files.write(name, FileContent.ofUtf8("before"), CancellationToken.none());
        assertEquals(name, created.path());
        assertEquals(name, files.stat(name, CancellationToken.none()).orElseThrow().path());
        assertEquals(List.of(name), files.list("", CancellationToken.none()).stream()
                .map(FileInfo::path)
                .toList());

        FileInfo replaced = files.write(name, FileContent.ofUtf8("after"), CancellationToken.none());
        assertEquals(name, replaced.path());
        assertEquals("after", Files.readString(root.resolve(name)));
        assertEquals(name, files.stat(name, CancellationToken.none()).orElseThrow().path());
        assertEquals(List.of(name), files.list("", CancellationToken.none()).stream()
                .map(FileInfo::path)
                .toList());
    }

    /** Keeps newline characters representable because the logical format reserves only path separators. */
    @Test
    void preservesTrailingNewlineFilenameAcrossLocalFileOperations() throws IOException {
        Assumptions.assumeTrue(File.separatorChar == '/', "Control-character filenames require POSIX");
        Path root = Files.createDirectories(tempDir.resolve("newline-root"));
        LocalSandboxFiles files = new LocalSandboxFiles(
                LocalPathPolicy.sandboxed(root), SandboxPolicy.defaults());
        String name = "a_b\nc\n";

        FileInfo created = files.write(name, FileContent.ofUtf8("before"), CancellationToken.none());
        assertEquals(name, created.path());
        assertEquals(List.of(name), files.list("", CancellationToken.none()).stream()
                .map(FileInfo::path)
                .toList());
        assertEquals("before", files.read(name, CancellationToken.none()).asUtf8String());
        assertEquals(name, files.write(name, FileContent.ofUtf8("after"), CancellationToken.none()).path());
        assertEquals("after", files.read(name, CancellationToken.none()).asUtf8String());
        assertTrue(files.delete(name, CancellationToken.none()));
    }

    @Test
    void boundsDirectoryListingAndReturnsLexicographicallyFirstEntries() throws IOException {
        Path root = Files.createDirectories(tempDir.resolve("list-root"));
        Path dir = Files.createDirectories(root.resolve("many"));
        for (int i = 49; i >= 0; i--) {
            String name = String.format("file-%02d.txt", i);
            Files.writeString(dir.resolve(name), "x");
        }
        SandboxPolicy policy = SandboxPolicy.builder().maxListEntries(5).build();
        LocalSandboxFiles files = new LocalSandboxFiles(LocalPathPolicy.sandboxed(root), policy);

        List<FileInfo> listed = files.list("many", CancellationToken.none());
        assertEquals(5, listed.size());
        assertEquals(
                List.of(
                        "many/file-00.txt",
                        "many/file-01.txt",
                        "many/file-02.txt",
                        "many/file-03.txt",
                        "many/file-04.txt"),
                listed.stream().map(FileInfo::path).toList());
    }

    @Test
    void stopsScanningAtMaxScannedEntriesAndReportsTruncation() throws IOException {
        Path root = Files.createDirectories(tempDir.resolve("scan-cap-root"));
        Path dir = Files.createDirectories(root.resolve("big"));
        for (int i = 0; i < 20; i++) {
            Files.writeString(dir.resolve(String.format("entry-%02d.txt", i)), "x");
        }
        SandboxPolicy cappedPolicy = SandboxPolicy.builder()
                .maxListEntries(10)
                .maxScannedEntries(7)
                .build();
        LocalSandboxFiles files = new LocalSandboxFiles(LocalPathPolicy.sandboxed(root), cappedPolicy);

        DirectoryListing truncated = files.listWithMetadata("big", CancellationToken.none());
        assertTrue(truncated.truncated());
        assertEquals(7, truncated.scannedEntries());
        assertEquals(7, truncated.entries().size());
        assertEquals(7, files.list("big", CancellationToken.none()).size());

        SandboxPolicy exactPolicy = SandboxPolicy.builder()
                .maxListEntries(10)
                .maxScannedEntries(20)
                .build();
        LocalSandboxFiles exactFiles = new LocalSandboxFiles(LocalPathPolicy.sandboxed(root), exactPolicy);
        DirectoryListing complete = exactFiles.listWithMetadata("big", CancellationToken.none());
        assertTrue(!complete.truncated());
        assertEquals(20, complete.scannedEntries());
        assertEquals(10, complete.entries().size());

        assertEquals(SandboxPolicy.DEFAULT_MAX_SCANNED_ENTRIES, SandboxPolicy.defaults().maxScannedEntries());
        assertThrows(IllegalArgumentException.class, () -> SandboxPolicy.builder().maxScannedEntries(0).build());
        assertTrue(!SandboxPolicy.defaults().fingerprint()
                .equals(SandboxPolicy.defaults().toBuilder().maxScannedEntries(50).build().fingerprint()));
        SandboxPolicy legacy = new SandboxPolicy(
                1024L, 1024L, 10, false, java.time.Duration.ofSeconds(5L), 4096);
        assertEquals(SandboxPolicy.DEFAULT_MAX_SCANNED_ENTRIES, legacy.maxScannedEntries());
    }

    private static ToolCallContext context(SessionKey sessionKey) {
        return new ToolCallContext(
                sessionKey,
                RunKey.of(sessionKey, "run-internal"),
                "call-internal",
                "exec-internal",
                0,
                CancellationToken.none(),
                ToolUpdateSink.noop());
    }
}
