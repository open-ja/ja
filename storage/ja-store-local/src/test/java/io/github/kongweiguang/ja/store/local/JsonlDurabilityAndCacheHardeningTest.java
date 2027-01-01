/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Regression and hardening tests for {@link JsonlAgentStore} post-append durability handling,
 * in-memory cache eviction on failure, racy-mtime cross-process validation,
 * {@link JsonlAgentStore.LockMode#IN_PROCESS}, and {@link LocalStorageBundle} overloads.
 *
 * @author kongweiguang
 */
class JsonlDurabilityAndCacheHardeningTest {
    private static final Instant T0 = JsonlTestFixtures.T0;
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    @Test
    void bufferedFlushInProcessLifecycleRecoversOnFreshRestart(@TempDir Path dir) {
        Path root = dir.resolve("sessions");
        JsonlAgentStore store = new JsonlAgentStore(
                root,
                FIXED_CLOCK,
                JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH,
                JsonlAgentStore.LockMode.IN_PROCESS);

        SessionKey key = new SessionKey("t1", "u1", "inproc-life");
        SessionSnapshot created = store.create(key, "initial", Map.of("k", "v"));
        assertEquals(0L, created.version());

        byte[] payload = "in-process-attachment".getBytes(StandardCharsets.UTF_8);
        StoredAttachment attachment = JsonlTestFixtures.attachment(
                "att-1", MediaModality.TEXT_DOCUMENT, "text/plain", "note.txt", payload);
        RunKey runKey = RunKey.of(key, "run-1");
        ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, T0.plusSeconds(300));
        SessionEntry startEntry = JsonlTestFixtures.userEntry("e-1", key, null, 1L, "hello", T0);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.CALL_MODEL, 0L, fence,
                "e-1", null, JsonlTestFixtures.profileSnapshot(key), RunAccounting.ZERO,
                null, null, null, null, 0, null, null, null, T0, T0, null);
        CommitResult started = store.start(new StartRunCommand(
                key, created.version(), null,
                new EntryBatch(List.of(startEntry), List.of(attachment)),
                initialRun,
                JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.CALL_MODEL, "e-1", null),
                "op-start", "fp-start", fence,
                List.of(JsonlTestFixtures.milestone("run_started", "e-1"))));

        RunCheckpoint nextCp = JsonlTestFixtures.checkpoint(
                runKey, started.run().revision() + 1L, ExecutionPhase.CALL_MODEL, "e-1", null);
        CommitResult advanced = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), "e-1", fence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, nextCp,
                List.of(JsonlTestFixtures.milestone("phase_advanced", "e-1")), List.of()));

        RenewResult renewed = store.renew(runKey, fence, T0.plusSeconds(600));
        assertTrue(renewed.isOwned());
        assertEquals(advanced.run().revision(), store.findRun(runKey).orElseThrow().revision());
        assertEquals(1, store.listSessions("t1", "u1", 10, 0).size());
        assertArrayEquals(payload, store.findAttachment(key, "att-1").orElseThrow().content());

        JsonlAgentStore reopened = new JsonlAgentStore(root, FIXED_CLOCK);
        assertEquals(1, reopened.listSessions("t1", "u1", 10, 0).size());
        StoredRun recoveredRun = reopened.findRun(runKey).orElseThrow();
        assertEquals(advanced.run().revision(), recoveredRun.revision());
        assertEquals(T0.plusSeconds(600), recoveredRun.fence().leaseUntil());
        assertArrayEquals(payload, reopened.findAttachment(key, "att-1").orElseThrow().content());
    }

    @Test
    void localStorageBundleOpenOverloadsPersistAcrossReopen(@TempDir Path dir) {
        Path bufferedRoot = dir.resolve("bundle-buffered");
        SessionKey bufferedKey = new SessionKey("t1", "u1", "buffered-session");
        try (LocalStorageBundle bundle = LocalStorageBundle.open(
                bufferedRoot, FIXED_CLOCK, JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH)) {
            bundle.agentStore().create(bufferedKey, "buffered-title", Map.of());
        }
        try (LocalStorageBundle reopened = LocalStorageBundle.open(bufferedRoot, FIXED_CLOCK)) {
            assertEquals("buffered-title", reopened.agentStore().find(bufferedKey).orElseThrow().title());
        }

        Path inProcRoot = dir.resolve("bundle-inproc");
        SessionKey inProcKey = new SessionKey("t1", "u1", "inproc-session");
        try (LocalStorageBundle bundle = LocalStorageBundle.open(
                inProcRoot,
                FIXED_CLOCK,
                JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH,
                JsonlAgentStore.LockMode.IN_PROCESS)) {
            bundle.agentStore().create(inProcKey, "inproc-title", Map.of());
        }
        try (LocalStorageBundle reopened = LocalStorageBundle.open(inProcRoot, FIXED_CLOCK)) {
            assertEquals("inproc-title", reopened.agentStore().find(inProcKey).orElseThrow().title());
        }
    }

    @Test
    void postAppendDurabilityFailurePreservesLiveAttachmentsAndCleansBackups(@TempDir Path dir)
            throws IOException {
        Path root = dir.resolve("post-append-fail");
        AtomicBoolean failAfterWrite = new AtomicBoolean(false);
        JsonlAgentStore store = new JsonlAgentStore(
                root,
                FIXED_CLOCK,
                JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH,
                JsonlAgentStore.LockMode.CROSS_PROCESS,
                (path, channel) -> {
                    if (failAfterWrite.get()) {
                        throw new IOException("simulated post-append durability failure");
                    }
                });

        SessionKey key = new SessionKey("t1", "u1", "att-durability");
        SessionSnapshot created = store.create(key, "att-session", Map.of());
        byte[] v1 = "version-one".getBytes(StandardCharsets.UTF_8);
        StoredAttachment att1V1 = JsonlTestFixtures.attachment(
                "att-1", MediaModality.TEXT_DOCUMENT, "text/plain", "a.txt", v1);
        RunKey runKey = RunKey.of(key, "run-1");
        ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, T0.plusSeconds(300));
        SessionEntry startEntry = JsonlTestFixtures.userEntry("e-1", key, null, 1L, "start", T0);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.CALL_MODEL, 0L, fence,
                "e-1", null, JsonlTestFixtures.profileSnapshot(key), RunAccounting.ZERO,
                null, null, null, null, 0, null, null, null, T0, T0, null);
        CommitResult started = store.start(new StartRunCommand(
                key, created.version(), null,
                new EntryBatch(List.of(startEntry), List.of(att1V1)),
                initialRun,
                JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.CALL_MODEL, "e-1", null),
                "op-1", "fp-1", fence,
                List.of(JsonlTestFixtures.milestone("run_started", "e-1"))));

        byte[] staleBytes = "stale-orphan-payload".getBytes(StandardCharsets.UTF_8);
        byte[] newPayload = "brand-new-attachment".getBytes(StandardCharsets.UTF_8);
        Path attachmentDir = attachmentDirFor(root, key);
        Files.write(attachmentDir.resolve(LocalPathHasher.sha256Hex("att-2") + ".bin"), staleBytes);
        StoredAttachment att2 = JsonlTestFixtures.attachment(
                "att-2", MediaModality.TEXT_DOCUMENT, "text/plain", "b.txt", newPayload);
        SessionEntry reply = SessionEntry.message(
                "e-2",
                key.sessionId(),
                "e-1",
                2L,
                new AssistantMessage(
                        List.of(TextContent.of("ok")),
                        "anthropic",
                        "test",
                        "mock-model",
                        "resp-1",
                        Usage.ZERO,
                        StopReason.STOP,
                        null,
                        T0.plusSeconds(1),
                        Duration.ofMillis(10)),
                T0.plusSeconds(1));
        RunCheckpoint cp2 = JsonlTestFixtures.checkpoint(
                runKey, started.run().revision() + 1L, ExecutionPhase.CALL_MODEL, "e-2", null);

        failAfterWrite.set(true);
        SessionStorageException failure = assertThrows(
                SessionStorageException.class,
                () -> store.commit(new RunCommit.CommitModelResponse(
                        runKey,
                        started.run().revision(),
                        "e-1",
                        fence,
                        new EntryBatch(List.of(reply), List.of(att2)),
                        RunState.RUNNING,
                        ExecutionPhase.CALL_MODEL,
                        cp2,
                        RunAccounting.ZERO,
                        List.of(JsonlTestFixtures.milestone("model_committed", "e-2")))));
        assertTrue(LocalAtomicFiles.causedByPostRenameFailure(failure));

        try (Stream<Path> files = Files.list(attachmentDir)) {
            List<String> names = files.map(path -> path.getFileName().toString()).toList();
            assertTrue(names.stream().noneMatch(name -> name.endsWith(".bak")),
                    "expected .bak files to be cleaned up, found: " + names);
            assertEquals(2L, names.stream().filter(name -> name.endsWith(".bin")).count());
        }

        assertArrayEquals(v1, Files.readAllBytes(attachmentDir.resolve(
                LocalPathHasher.sha256Hex("att-1") + ".bin")));
        assertArrayEquals(newPayload, Files.readAllBytes(attachmentDir.resolve(
                LocalPathHasher.sha256Hex("att-2") + ".bin")));

        JsonlAgentStore reopened = new JsonlAgentStore(root, FIXED_CLOCK);
        assertArrayEquals(v1, reopened.findAttachment(key, "att-1").orElseThrow().content());
        assertArrayEquals(newPayload, reopened.findAttachment(key, "att-2").orElseThrow().content());
    }

    @Test
    void prePersistFailureAfterStateMutationDoesNotPoisonLogCache(@TempDir Path dir)
            throws IOException {
        Path root = dir.resolve("cache-poison");
        JsonlAgentStore store = new JsonlAgentStore(
                root,
                FIXED_CLOCK,
                JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH,
                JsonlAgentStore.LockMode.IN_PROCESS);

        SessionKey key = new SessionKey("t1", "u1", "poison-check");
        SessionSnapshot created = store.create(key, "clean", Map.of());
        // Warm cache before triggering a failure after SessionState.start() mutates memory.
        assertEquals(0L, store.find(key).orElseThrow().version());

        // Block attachment directory creation with a regular file so writeAttachments fails pre-persist.
        Files.writeString(attachmentDirFor(root, key), "not-a-directory", StandardCharsets.UTF_8);

        byte[] payload = "blocked-payload".getBytes(StandardCharsets.UTF_8);
        StoredAttachment attachment = JsonlTestFixtures.attachment(
                "att-blocked", MediaModality.TEXT_DOCUMENT, "text/plain", "x.txt", payload);
        RunKey runKey = RunKey.of(key, "run-phantom");
        ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, T0.plusSeconds(300));
        SessionEntry startEntry = JsonlTestFixtures.userEntry("e-1", key, null, 1L, "hello", T0);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.CALL_MODEL, 0L, fence,
                "e-1", null, JsonlTestFixtures.profileSnapshot(key), RunAccounting.ZERO,
                null, null, null, null, 0, null, null, null, T0, T0, null);

        assertThrows(
                SessionStorageException.class,
                () -> store.start(new StartRunCommand(
                        key, created.version(), null,
                        new EntryBatch(List.of(startEntry), List.of(attachment)),
                        initialRun,
                        JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.CALL_MODEL, "e-1", null),
                        "op-phantom", "fp-phantom", fence,
                        List.of(JsonlTestFixtures.milestone("run_started", "e-1")))));

        assertEquals(0L, store.find(key).orElseThrow().version());
        assertTrue(store.findRun(runKey).isEmpty());
    }

    @Test
    void equalLengthCrossProcessRewriteWithinRacyMtimeWindowRefreshesCache(@TempDir Path dir)
            throws IOException {
        Path root = dir.resolve("racy-mtime");
        JsonlAgentStore store = new JsonlAgentStore(
                root,
                FIXED_CLOCK,
                JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH,
                JsonlAgentStore.LockMode.CROSS_PROCESS);

        SessionKey key = new SessionKey("t1", "u1", "racy-session");
        SessionSnapshot created = store.create(key, "init-00", Map.of());
        SessionSnapshot updated = store.updateMetadata(key, created.version(), "alpha-1", Map.of());
        assertEquals("alpha-1", store.find(key).orElseThrow().title());

        Path sessionFile = sessionFileFor(root, key);
        BasicFileAttributes beforeAttrs = Files.readAttributes(sessionFile, BasicFileAttributes.class);
        String original = Files.readString(sessionFile, StandardCharsets.UTF_8);
        String rewritten = original.replace("\"alpha-1\"", "\"bravo-2\"");
        byte[] originalBytes = original.getBytes(StandardCharsets.UTF_8);
        byte[] rewrittenBytes = rewritten.getBytes(StandardCharsets.UTF_8);
        assertEquals(originalBytes.length, rewrittenBytes.length);

        try (FileChannel channel = FileChannel.open(
                sessionFile, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(rewrittenBytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }
        Files.setLastModifiedTime(sessionFile, beforeAttrs.lastModifiedTime());

        BasicFileAttributes afterAttrs = Files.readAttributes(sessionFile, BasicFileAttributes.class);
        assertEquals(beforeAttrs.size(), afterAttrs.size());
        assertEquals(beforeAttrs.lastModifiedTime(), afterAttrs.lastModifiedTime());
        assertTrue(Objects.equals(beforeAttrs.fileKey(), afterAttrs.fileKey()));

        assertEquals(updated.version(), store.find(key).orElseThrow().version());
        assertEquals("bravo-2", store.find(key).orElseThrow().title());
    }

    /** Deleting or retention-purging a session cascades into blobs/ and tool-outputs/. */
    @Test
    void localStorageBundleCascadesDeleteAndPurgeToBlobsAndToolOutputs(@TempDir Path dir) {
        try (LocalStorageBundle bundle = LocalStorageBundle.open(dir.resolve("bundle"), FIXED_CLOCK)) {
            SessionKey key = new SessionKey("t1", "u1", "cascade-s1");
            bundle.agentStore().create(key, "cascade", Map.of());
            byte[] payload = "hello-blob".getBytes(StandardCharsets.UTF_8);
            String sha = LocalPathHasher.sha256Hex(payload);
            var ref = new io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef(
                    "att-1",
                    io.github.kongweiguang.ja.ai.model.MediaModality.TEXT_DOCUMENT,
                    "text/plain",
                    "hello.txt",
                    payload.length,
                    sha);
            String storageKey = bundle.attachmentBlobStore().put(key, ref, payload);
            var outRef = bundle.toolOutputStore().save(key, "r1", "tc1", "big_tool", "line1\nline2");

            assertTrue(bundle.attachmentBlobStore().get(key, storageKey).isPresent());
            assertTrue(bundle.toolOutputStore().readLines(key, outRef.outputId(), 1, 10).isPresent());

            bundle.agentStore().delete(key);

            assertTrue(bundle.attachmentBlobStore().get(key, storageKey).isEmpty());
            assertTrue(bundle.toolOutputStore().readLines(key, outRef.outputId(), 1, 10).isEmpty());
        }
    }

    private static Path sessionFileFor(Path root, SessionKey key) {
        String identity = key.tenantId() + "\u0000" + key.userId() + "\u0000" + key.sessionId();
        return root.resolve(LocalPathHasher.sha256Hex(identity) + ".jsonl");
    }

    private static Path attachmentDirFor(Path root, SessionKey key) {
        String identity = key.tenantId() + "\u0000" + key.userId() + "\u0000" + key.sessionId();
        return root.resolve(LocalPathHasher.sha256Hex(identity) + ".attachments");
    }
}
