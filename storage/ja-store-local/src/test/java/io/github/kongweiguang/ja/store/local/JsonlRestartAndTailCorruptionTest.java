/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies JSONL-specific durability guarantees: full reload after re-instantiation, truncated
 * trailing line self-healing, mid-file corruption rejection, and concurrent file-channel locking.
 *
 * @author kongweiguang
 */
class JsonlRestartAndTailCorruptionTest {
    private static final Instant T0 = JsonlTestFixtures.T0;

    /** Verifies sessions, compaction boundaries, runs, checkpoints, intents, suspensions, and journal reload intact. */
    @Test
    void fullStateSurvivesStoreReinstantiation(@TempDir Path directory) {
        Path root = directory.resolve("store");
        JsonlAgentStore store = new JsonlAgentStore(root);
        SessionKey key = new SessionKey("tenant-a", "user-1", "reload-session");
        RunKey runKey = RunKey.of(key, "run-reload");
        store.create(key, "initial title", Map.of("k", "v"));

        ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, Instant.now().plusSeconds(300));
        SessionEntry u1 = JsonlTestFixtures.userEntry("u1", key, null, 1L, "hello", T0);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence, "u1", null,
                JsonlTestFixtures.profileSnapshot(key), RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        CommitResult started = store.start(new StartRunCommand(
                key, 0L, null, EntryBatch.single(u1), initialRun,
                JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, "u1", null),
                "op-reload", "fp-reload", fence, List.of(JsonlTestFixtures.milestone("run_started", "u1"))));

        CommitResult callModel = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), "u1", fence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING,
                JsonlTestFixtures.checkpoint(runKey, 1L, ExecutionPhase.CALL_MODEL, "u1", null),
                List.of(),
                List.of()));
        CommitResult prepTools = store.commit(new RunCommit.AdvancePhase(
                runKey, callModel.run().revision(), "u1", fence,
                ExecutionPhase.PREPARE_TOOLS, RunState.RUNNING,
                JsonlTestFixtures.checkpoint(runKey, 2L, ExecutionPhase.PREPARE_TOOLS, "u1", null),
                List.of(),
                List.of()));
        SessionEntry comp = SessionEntry.compaction(
                "c1", key.sessionId(), "u1", 2L, new CompactionPayload("u1", "sum", 100L, 20L, null), T0.plusSeconds(1));
        CommitResult compacted = store.commit(new RunCommit.CommitCompaction(
                runKey, prepTools.run().revision(), "u1", fence, EntryBatch.single(comp),
                JsonlTestFixtures.checkpoint(runKey, 3L, ExecutionPhase.PREPARE_TOOLS, "c1", "b-r"),
                RunAccounting.ZERO, List.of(JsonlTestFixtures.milestone("compacted", "c1"))));

        ToolIntent intent = JsonlTestFixtures.preparedIntent(runKey, "b-r", 0, "tc-r", "refund", "ek-r-0");
        SuspensionBatch batch = JsonlTestFixtures.openApprovalBatch(
                runKey, "b-r", "item-r", "tc-r", "refund", T0.plusSeconds(600));
        store.commit(new RunCommit.PrepareToolBatch(
                runKey, compacted.run().revision(), "c1", fence, EntryBatch.of(List.of()),
                List.of(intent), batch, RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS,
                JsonlTestFixtures.checkpoint(runKey, 4L, ExecutionPhase.PREPARE_TOOLS, "c1", "b-r"),
                List.of(JsonlTestFixtures.milestone("suspension_opened", null))));

        JsonlAgentStore reopened = new JsonlAgentStore(root);
        SessionReadView view = reopened.readActive(key);
        assertEquals("c1", view.session().tipEntryId());
        assertEquals("sum", view.boundary().summary());
        assertEquals(List.of("u1"), view.activeEntries().stream().map(SessionEntry::id).toList());
        assertEquals(RunState.SUSPENDED, reopened.findRun(runKey).orElseThrow().state());
        assertEquals("b-r", reopened.findCheckpoint(runKey).orElseThrow().batchId());
        assertEquals(ToolIntentState.PREPARED, reopened.findIntents(runKey, "b-r").getFirst().state());
        assertEquals(SuspensionState.OPEN, reopened.findOpen(runKey).orElseThrow().state());
        assertEquals(3L, reopened.highWatermark(runKey));
        List<JournalEvent> events = reopened.readAfter(runKey, 0L, 10);
        assertEquals(List.of("run_started", "compacted", "suspension_opened"),
                events.stream().map(JournalEvent::eventType).toList());

        // Operation idempotency binding survives restart.
        CommitResult replay = reopened.start(new StartRunCommand(
                key, 0L, null, EntryBatch.single(u1), initialRun,
                JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, "u1", null),
                "op-reload", "fp-reload", fence, List.of()));
        assertTrue(replay.idempotentReplay());
        assertEquals("run-reload", replay.run().runId());

        // Submit decision on reopened store and confirm durability on a third instance.
        SuspensionSubmitResult decided = reopened.submit(
                runKey, "b-r",
                new SuspensionSubmission("item-r", 0L, "sub-r", "alice", new ApprovalAnswer(true, "ok")),
                T0.plusSeconds(5));
        assertTrue(decided.becameReady());

        JsonlAgentStore reopenedAgain = new JsonlAgentStore(root);
        assertEquals(SuspensionState.READY, reopenedAgain.findBatch(runKey, "b-r").orElseThrow().state());
    }

    /** Verifies a torn trailing JSONL line is tolerated on read and healed by the next atomic write. */
    @Test
    void truncatedTrailingLineSelfHealsOnNextWrite(@TempDir Path directory) throws IOException {
        Path root = directory.resolve("store");
        JsonlAgentStore store = new JsonlAgentStore(root);
        SessionKey key = new SessionKey("tenant-a", "user-1", "tail-heal");
        SessionSnapshot created = store.create(key, "before-crash", Map.of());

        Path logFile = singleSessionFile(root);
        Files.writeString(
                logFile,
                "{\"kind\":\"snapshot\",\"snapshot\":{\"broken",
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);

        JsonlAgentStore reopened = new JsonlAgentStore(root);
        assertEquals(created, reopened.find(key).orElseThrow());

        SessionSnapshot updated = reopened.updateMetadata(key, 0L, "after-heal", Map.of("healed", "true"));
        assertEquals(1L, updated.version());
        assertEquals("after-heal", updated.title());

        // After healing, the file contains only valid JSON lines with no truncated fragment.
        List<String> lines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        assertFalse(lines.isEmpty());
        for (String line : lines) {
            assertFalse(line.contains("{\"broken"), "torn trailing line should have been removed: " + line);
        }

        JsonlAgentStore verified = new JsonlAgentStore(root);
        assertEquals("after-heal", verified.find(key).orElseThrow().title());
        assertEquals(1L, verified.find(key).orElseThrow().version());
    }

    /** Verifies corrupt headers, mid-file corruption, and unknown record kinds always fail fast. */
    @Test
    void midFileAndHeaderCorruptionFailFast(@TempDir Path directory) throws IOException {
        // Mid-file corruption
        Path midRoot = directory.resolve("mid");
        JsonlAgentStore midStore = new JsonlAgentStore(midRoot);
        SessionKey midKey = new SessionKey("tenant-a", "user-1", "mid-corrupt");
        midStore.create(midKey, "v0", Map.of());
        midStore.updateMetadata(midKey, 0L, "v1", Map.of());

        Path midFile = singleSessionFile(midRoot);
        List<String> midLines = new ArrayList<>(Files.readAllLines(midFile, StandardCharsets.UTF_8));
        assertTrue(midLines.size() >= 2);
        midLines.add(1, "{\"kind\":\"corrupted-mid");
        Files.write(midFile, midLines, StandardCharsets.UTF_8);
        assertThrows(SessionStorageException.class, () -> new JsonlAgentStore(midRoot).find(midKey));

        // Corrupt header
        Path hdrRoot = directory.resolve("hdr");
        JsonlAgentStore hdrStore = new JsonlAgentStore(hdrRoot);
        SessionKey hdrKey = new SessionKey("tenant-a", "user-1", "hdr-corrupt");
        hdrStore.create(hdrKey, "v0", Map.of());
        Path hdrFile = singleSessionFile(hdrRoot);
        Files.writeString(hdrFile, "{not-valid-header\n", StandardCharsets.UTF_8);
        assertThrows(SessionStorageException.class, () -> new JsonlAgentStore(hdrRoot).find(hdrKey));

        // Unknown record kind at tail (valid JSON, invalid domain record kind) must still fail fast.
        Path kindRoot = directory.resolve("kind");
        JsonlAgentStore kindStore = new JsonlAgentStore(kindRoot);
        SessionKey kindKey = new SessionKey("tenant-a", "user-1", "unknown-kind");
        kindStore.create(kindKey, "v0", Map.of());
        Path kindFile = singleSessionFile(kindRoot);
        Files.writeString(
                kindFile,
                "{\"kind\":\"unknown-record-kind\"}\n",
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);
        assertThrows(SessionStorageException.class, () -> new JsonlAgentStore(kindRoot).find(kindKey));
    }

    /** Verifies concurrent FileChannel-locked writers across separate store instances never corrupt the log. */
    @Test
    void concurrentStoreInstancesSerializeSafelyWithFileLocks(@TempDir Path directory) throws Exception {
        Path root = directory.resolve("locked");
        SessionKey key = new SessionKey("tenant-a", "user-1", "locked-session");
        new JsonlAgentStore(root).create(key, "initial", Map.of());

        int writers = 12;
        CountDownLatch ready = new CountDownLatch(writers);
        CountDownLatch go = new CountDownLatch(1);
        List<SessionSnapshot> results = new ArrayList<>();

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<SessionSnapshot>> futures = new ArrayList<>();
            for (int index = 0; index < writers; index++) {
                int idx = index;
                futures.add(pool.submit(() -> {
                    JsonlAgentStore instance = new JsonlAgentStore(root);
                    ready.countDown();
                    await(go);
                    while (true) {
                        SessionSnapshot current = instance.find(key).orElseThrow();
                        try {
                            return instance.updateMetadata(
                                    key, current.version(), "title-" + idx, Map.of("writer", Integer.toString(idx)));
                        } catch (SessionConflictException ignored) {
                            // Retry CAS under contention until every writer commits once.
                        }
                    }
                }));
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            go.countDown();
            for (Future<SessionSnapshot> future : futures) {
                results.add(future.get(30, TimeUnit.SECONDS));
            }
        }

        assertEquals(writers, results.size());
        SessionSnapshot finalSnapshot = new JsonlAgentStore(root).find(key).orElseThrow();
        assertEquals(writers, finalSnapshot.version());
    }

    /** Verifies ordinary PrepareToolBatch, TurnSnapshot fields, and cancelOpen survive full JSONL restart. */
    @Test
    void ordinaryPrepareToolBatchTurnSnapshotAndCancelOpenSurviveRestart(@TempDir Path directory) {
        Path root = directory.resolve("ordinary-restart");
        JsonlAgentStore store = new JsonlAgentStore(root);
        SessionKey key = new SessionKey("tenant-a", "user-1", "ord-restart");
        RunKey runKey = RunKey.of(key, "run-ord");
        store.create(key, "ord", Map.of());
        Instant liveNow = Instant.now();
        ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, liveNow.plusSeconds(300));
        SessionEntry u1 = JsonlTestFixtures.userEntry("u1", key, null, 1L, "run tool", T0);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence, "u1", null,
                JsonlTestFixtures.profileSnapshot(key), RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        CommitResult started = store.start(new StartRunCommand(
                key, 0L, null, EntryBatch.single(u1), initialRun,
                JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, "u1", null),
                "op-ord", "fp-ord", fence, List.of(JsonlTestFixtures.milestone("run_started", "u1"))));
        CommitResult toModel = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), "u1", fence, ExecutionPhase.CALL_MODEL, RunState.RUNNING,
                JsonlTestFixtures.checkpoint(runKey, 1L, ExecutionPhase.CALL_MODEL, "u1", null),
                List.of(),
                List.of()));
        CommitResult toPrep = store.commit(new RunCommit.AdvancePhase(
                runKey, toModel.run().revision(), "u1", fence, ExecutionPhase.PREPARE_TOOLS, RunState.RUNNING,
                JsonlTestFixtures.checkpoint(runKey, 2L, ExecutionPhase.PREPARE_TOOLS, "u1", "b-ord"),
                List.of(),
                List.of()));

        ToolIntent intent = JsonlTestFixtures.preparedIntent(runKey, "b-ord", 0, "tc-o", "read_item", "ek-o-0");
        TurnSnapshot turn = new TurnSnapshot(
                0, "att-ord", null, "req-fp-1", false, 0, Set.of("read_item"), true, Set.of("def_item"));
        RunCheckpoint cpExec = new RunCheckpoint(
                runKey,
                toPrep.run().revision() + 1L,
                ExecutionPhase.EXECUTE_TOOLS,
                0,
                "u1",
                null,
                "b-ord",
                JsonlTestFixtures.profileSnapshot(key),
                turn,
                RunAccounting.ZERO,
                OutputProgress.none(),
                PendingQueues.empty(),
                List.of());
        store.commit(new RunCommit.PrepareToolBatch(
                runKey,
                toPrep.run().revision(),
                "u1",
                fence,
                EntryBatch.of(List.of()),
                List.of(intent),
                null,
                RunState.RUNNING,
                ExecutionPhase.EXECUTE_TOOLS,
                cpExec,
                List.of(JsonlTestFixtures.milestone("tool_batch_prepared", null))));

        JsonlAgentStore reopened = new JsonlAgentStore(root);
        assertEquals(ExecutionPhase.EXECUTE_TOOLS, reopened.findRun(runKey).orElseThrow().phase());
        assertEquals(1, reopened.findIntents(runKey, "b-ord").size());
        assertEquals(ToolIntentState.PREPARED, reopened.findIntents(runKey, "b-ord").getFirst().state());
        RunCheckpoint reloadedCp = reopened.findCheckpoint(runKey).orElseThrow();
        assertEquals(Set.of("read_item"), reloadedCp.turn().executableTools());
        assertTrue(reloadedCp.turn().returnDirectRequested());

        // Also verify cancelOpen persists across restart and makes the SUSPENDED run claimable.
        SessionKey suspKey = new SessionKey("tenant-a", "user-1", "cancel-restart");
        RunKey suspRun = RunKey.of(suspKey, "run-susp-cancel");
        reopened.create(suspKey, "susp", Map.of());
        SessionEntry su1 = JsonlTestFixtures.userEntry("su1", suspKey, null, 1L, "ask", T0);
        StoredRun suspInitial = new StoredRun(
                suspRun, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence, "su1", null,
                JsonlTestFixtures.profileSnapshot(suspKey), RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        CommitResult sStarted = reopened.start(new StartRunCommand(
                suspKey, 0L, null, EntryBatch.single(su1), suspInitial,
                JsonlTestFixtures.checkpoint(suspRun, 0L, ExecutionPhase.PREPARE_TURN, "su1", null),
                "op-sc", "fp-sc", fence, List.of()));
        CommitResult sModel = reopened.commit(new RunCommit.AdvancePhase(
                suspRun, sStarted.run().revision(), "su1", fence, ExecutionPhase.CALL_MODEL, RunState.RUNNING,
                JsonlTestFixtures.checkpoint(suspRun, 1L, ExecutionPhase.CALL_MODEL, "su1", null),
                List.of(),
                List.of()));
        ToolIntent sIntent = JsonlTestFixtures.preparedIntent(suspRun, "b-sc", 0, "tc-sc", "refund", "ek-sc-0");
        SuspensionBatch sBatch = JsonlTestFixtures.openApprovalBatch(
                suspRun, "b-sc", "item-sc", "tc-sc", "refund", liveNow.plusSeconds(600));
        reopened.commit(new RunCommit.PrepareToolBatch(
                suspRun, sModel.run().revision(), "su1", fence, EntryBatch.of(List.of()),
                List.of(sIntent), sBatch, RunState.SUSPENDED, ExecutionPhase.PREPARE_TOOLS,
                JsonlTestFixtures.checkpoint(suspRun, 2L, ExecutionPhase.PREPARE_TOOLS, "su1", "b-sc"),
                List.of()));

        SuspensionBatch cancelled = reopened.cancelOpen(suspRun, "ops", "user cancelled", liveNow).orElseThrow();
        assertEquals(SuspensionState.CANCELLED, cancelled.state());
        assertEquals(ItemState.CANCELLED, cancelled.items().getFirst().state());

        JsonlAgentStore afterCancelRestart = new JsonlAgentStore(root);
        SuspensionBatch reloadedBatch = afterCancelRestart.findBatch(suspRun, "b-sc").orElseThrow();
        assertEquals(SuspensionState.CANCELLED, reloadedBatch.state());
        assertEquals(ItemState.CANCELLED, reloadedBatch.items().getFirst().state());
        assertTrue(afterCancelRestart.findOpen(suspRun).isEmpty());
        assertTrue(afterCancelRestart.claim(
                suspRun, "owner-2", liveNow.plusSeconds(1), liveNow.plusSeconds(300)).isPresent());
    }

    /**
     * Verifies consumed commands embed atomically in a single {@code run-commit} LF line, fixed
     * striped lock files prevent per-session lock leaks, and {@code summarizeRunStates} aggregates
     * accurately.
     */
    @Test
    void runCommitEmbedsConsumedCommandsUsesStripedLocksLfAndSummarizesRunStates(@TempDir Path directory)
            throws IOException {
        Path root = directory.resolve("hardened-local");
        JsonlAgentStore store = new JsonlAgentStore(root);
        SessionKey key = new SessionKey("tenant-a", "user-1", "cmd-atomic");
        RunKey runKey = RunKey.of(key, "run-cmd");
        store.create(key, "cmd", Map.of());
        Instant liveNow = Instant.now();
        ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, liveNow.plusSeconds(300));
        SessionEntry u1 = JsonlTestFixtures.userEntry("u1", key, null, 1L, "start", T0);
        RunAccounting costedAccounting = new RunAccounting(
                1, 0, Usage.ZERO, Usage.ZERO, false, 1, Duration.ofMillis(50),
                new MoneyAmount(new BigDecimal("2.50"), "usd"));
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence, "u1", null,
                JsonlTestFixtures.profileSnapshot(key), costedAccounting, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        CommitResult started = store.start(new StartRunCommand(
                key, 0L, null, EntryBatch.single(u1), initialRun,
                JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, "u1", null),
                "op-cmd-start", "fp-cmd-start", fence, List.of()));

        store.enqueueCommand(new RunCommand(
                "cmd-1", runKey, RunCommandKind.STEER, "op-steer-1",
                UserMessage.text("steer now"), "user", null, T0, null));
        RunCheckpoint cpModel = new RunCheckpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, "u1", null, null,
                JsonlTestFixtures.profileSnapshot(key), TurnSnapshot.initial(0), costedAccounting,
                OutputProgress.none(), PendingQueues.empty(), List.of());
        store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), "u1", fence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpModel, List.of(), List.of("cmd-1")));

        Path logFile = singleSessionFile(root);
        String raw = Files.readString(logFile, StandardCharsets.UTF_8);
        assertFalse(raw.contains("\r\n"), "JSONL lines must use LF line endings");
        assertFalse(raw.contains("\"run-command-consumed\""),
                "AdvancePhase consumed commands must embed inside run-commit");
        assertTrue(raw.contains("\"consumedCommandIds\":[\"cmd-1\"]"));

        JsonlAgentStore reopened = new JsonlAgentStore(root);
        assertTrue(reopened.pollPendingCommands(runKey, null, 10).isEmpty());

        RunStateSummary summary = reopened.summarizeRunStates();
        assertEquals(1, summary.activeRuns());
        assertEquals(0, summary.waitingRuns());
        assertEquals(0, summary.unknownOutcomeRuns());
        assertEquals(0, new BigDecimal("2.50").compareTo(summary.estimatedCostByCurrency().get("USD")));

        // Verify fixed striped lock pool lives under .locks/ and no per-session *.jsonl.lock files exist.
        try (Stream<Path> rootEntries = Files.list(root)) {
            List<Path> leakedLocks = rootEntries
                    .filter(p -> p.getFileName().toString().endsWith(".lock"))
                    .toList();
            assertTrue(leakedLocks.isEmpty(), "Unexpected root lock files: " + leakedLocks);
        }
        assertTrue(Files.isDirectory(root.resolve(".locks")));
        try (Stream<Path> lockEntries = Files.list(root.resolve(".locks"))) {
            List<String> lockNames = lockEntries.map(p -> p.getFileName().toString()).toList();
            assertTrue(lockNames.stream().anyMatch(name -> name.matches("stripe-\\d{2}\\.lock")));
        }
    }

    /** Verifies a glued trailing JSONL line is detected as corrupt and healed on the next write. */
    @Test
    void gluedTrailingLineSelfHealsOnNextWrite(@TempDir Path directory) throws IOException {
        Path root = directory.resolve("glued");
        JsonlAgentStore store = new JsonlAgentStore(root);
        SessionKey key = new SessionKey("tenant-a", "user-1", "tail-glued");
        store.create(key, "before-glue", Map.of());
        SessionSnapshot v1 = store.updateMetadata(key, 0L, "v1", Map.of());

        Path logFile = singleSessionFile(root);
        List<String> lines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        assertTrue(lines.size() >= 2);
        lines.set(lines.size() - 1, lines.getLast() + "{\"kind\":\"snapshot\",\"extra\":true}");
        Files.writeString(logFile, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);

        JsonlAgentStore reopened = new JsonlAgentStore(root);
        SessionSnapshot recovered = reopened.find(key).orElseThrow();
        assertEquals("before-glue", recovered.title());
        assertEquals(0L, recovered.version());
        assertTrue(v1.version() == 1L);

        SessionSnapshot healed = reopened.updateMetadata(key, 0L, "after-glue-heal", Map.of());
        assertEquals(1L, healed.version());
        assertEquals("after-glue-heal", new JsonlAgentStore(root).find(key).orElseThrow().title());
        List<String> healedLines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        for (String line : healedLines) {
            assertFalse(line.contains("\"extra\":true"), "glued tail should have been removed: " + line);
        }
    }

    /** Verifies local file stores tolerate interrupted threads while preserving the interrupt flag. */
    @Test
    void interruptedThreadsCompleteLocalPersistenceAndPreserveInterruptFlag(@TempDir Path directory) {
        for (JsonlAgentStore.LockMode lockMode : JsonlAgentStore.LockMode.values()) {
            Path root = directory.resolve("interrupt-" + lockMode.name());
            JsonlAgentStore store = new JsonlAgentStore(
                    root,
                    java.time.Clock.systemUTC(),
                    JsonlAgentStore.DurabilityMode.STRICT_FSYNC,
                    lockMode);
            LocalFileAttachmentBlobStore blobStore = new LocalFileAttachmentBlobStore(root.resolve("blobs"));
            LocalFileToolOutputStore toolOutputStore = new LocalFileToolOutputStore(root.resolve("outputs"));
            SessionKey key = new SessionKey("tenant-a", "user-1", "int-" + lockMode.name());
            RunKey runKey = RunKey.of(key, "run-int");
            ExecutionFence fence = JsonlTestFixtures.fence("owner-1", 1L, Instant.now().plusSeconds(60));
            SessionEntry entry = JsonlTestFixtures.userEntry("e1", key, null, 1L, "hi", T0);
            StoredRun initialRun = new StoredRun(
                    runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence, "e1", null,
                    JsonlTestFixtures.profileSnapshot(key), RunAccounting.ZERO, null, null, null, null, 0,
                    null, null, null, T0, T0, null);
            byte[] payload = "blob-bytes".getBytes(StandardCharsets.UTF_8);
            io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef ref =
                    new io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef(
                            "att-int",
                            io.github.kongweiguang.ja.ai.model.MediaModality.TEXT_DOCUMENT,
                            "text/plain",
                            "note.txt",
                            payload.length,
                            io.github.kongweiguang.ja.store.local.internal.LocalPathHasher.sha256Hex(payload));

            Thread.currentThread().interrupt();
            try {
                store.create(key, "int-title", Map.of());
                CommitResult started = store.start(new StartRunCommand(
                        key, 0L, null, EntryBatch.single(entry), initialRun,
                        JsonlTestFixtures.checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, "e1", null),
                        "op-int", "fp-int", fence, List.of()));
                store.commit(new RunCommit.AdvancePhase(
                        runKey, started.run().revision(), "e1", fence,
                        ExecutionPhase.CALL_MODEL, RunState.RUNNING,
                        JsonlTestFixtures.checkpoint(runKey, 1L, ExecutionPhase.CALL_MODEL, "e1", null),
                        List.of(), List.of()));
                assertTrue(store.find(key).isPresent());
                String blobKey = blobStore.put(key, ref, payload);
                assertTrue(blobStore.get(key, blobKey).isPresent());
                assertEquals("line1\nline2", toolOutputStore.readLines(
                        key, toolOutputStore.save(key, "run-int", "tc-1", "shell", "line1\nline2").outputId(),
                        1, 10).orElseThrow().content());
                assertTrue(Thread.currentThread().isInterrupted(),
                        "Expected interrupt flag to be preserved for " + lockMode);
            } finally {
                Thread.interrupted();
            }
        }
    }

    /** Finds the single SHA-256 session JSONL file inside the store directory. */
    private static Path singleSessionFile(Path root) throws IOException {
        try (Stream<Path> files = Files.list(root)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".jsonl"))
                    .findFirst()
                    .orElseThrow();
        }
    }

    /** Awaits a latch while preserving thread interruption state. */
    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted", error);
        }
    }
}
