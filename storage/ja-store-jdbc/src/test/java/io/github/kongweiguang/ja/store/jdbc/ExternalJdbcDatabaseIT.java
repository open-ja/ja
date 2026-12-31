/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.store.DueSuspensionCursor;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.LeaseStatus;
import io.github.kongweiguang.ja.agent.store.RenewResult;
import io.github.kongweiguang.ja.agent.store.RunStateSummary;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.DueSuspension;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Exercises the clean-slate 5-table Ja 1.0 JDBC store against real PostgreSQL 16 and MySQL 8.4
 * instances configured through Maven properties or environment variables (DB03, DB04).
 *
 * <p>Requires explicit {@code -Dja.jdbc.it.allowReset=true} on disposable test databases. Each test
 * drops only Ja-owned tables in reverse FK order, installs and verifies the 1.0 schema, and runs
 * against the live database connection.
 *
 * @author kongweiguang
 */
class ExternalJdbcDatabaseIT {
    private static final Instant BASE_TIME = JdbcV1TestFixtures.BASE_TIME;

    private DataSource dataSource;
    private InMemoryAttachmentBlobStore blobStore;
    private JdbcAgentStore store;
    private JdbcDialect expectedDialect;
    private JdbcDialect actualDialect;

    /** Skips offline runs and validates reset permission and dialect before resetting tables. */
    @BeforeEach
    void prepareDatabase() throws SQLException {
        ExternalJdbcDatabaseSettings settings = ExternalJdbcDatabaseSettings.read();
        Assumptions.assumeTrue(
                settings.isConfigured(),
                "Skipping external DB IT: set -Dja.jdbc.it.url or JA_JDBC_IT_URL");
        settings.requireResetAllowed();
        dataSource = new DriverManagerDataSource(
                settings.url(), settings.username(), settings.password());
        expectedDialect = settings.expectedDialect();
        try (Connection connection = dataSource.getConnection()) {
            actualDialect = JdbcDialect.detect(connection);
            if (expectedDialect != null) {
                assertEquals(
                        expectedDialect,
                        actualDialect,
                        "Configured JDBC dialect does not match the connected database");
            }
        }
        ExternalJdbcDatabaseSupport.dropJaTables(dataSource);
        JdbcAgentSchema.install(dataSource);
        assertTrue(JdbcAgentSchema.verify(dataSource));
        blobStore = new InMemoryAttachmentBlobStore();
        store = new JdbcAgentStore(dataSource, blobStore);
    }

    /** 1. Confirms idempotent 5-table schema installation and metadata verification. */
    @Test
    void schemaInstallAndVerifyIsIdempotentAndMatchesExpectedDialect() {
        if (expectedDialect != null) {
            assertEquals(expectedDialect, actualDialect);
        }
        JdbcAgentSchema.install(dataSource);
        assertTrue(JdbcAgentSchema.verify(dataSource));
    }

    /** 2. Verifies multi-tenant isolation, branching, binary round-trip, and exact NO PAD identity. */
    @Test
    void multiTenantSessionTreeAttachmentAndExactIdentitySemantics() throws SQLException {
        SessionKey primary = new SessionKey("tenant-pad", "user-a", "tree-a");
        SessionKey sibling = new SessionKey("tenant-pad", "user-a", "tree-b");
        SessionKey otherTenant = new SessionKey("tenant-other", "user-a", "tree-a");
        store.create(primary, "primary", Map.of());
        store.create(sibling, "sibling", Map.of());
        store.create(otherTenant, "other tenant", Map.of());

        byte[] bytes = JdbcV1TestFixtures.bytes(131_071, 19);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("binary-image", bytes);
        ImageContent image = new ImageContent(Base64.getEncoder().encodeToString(bytes), "image/png");
        UserMessage msg = new UserMessage(List.of(TextContent.of("binary payload"), image), BASE_TIME);
        Map<String, Object> payload = MessageCodec.toJson(msg, ignored -> attachment.reference());
        SessionEntry attachmentEntry = new SessionEntry(
                "binary-entry", primary.sessionId(), null, 1L, EntryType.MESSAGE, payload, BASE_TIME);
        RunKey runKey = new RunKey(primary, "run-bin");
        ExecutionFence fence = new ExecutionFence("owner", 1L, Instant.now().plusSeconds(60));
        CommitResult started = store.start(new StartRunCommand(
                primary,
                0L,
                null,
                new EntryBatch(List.of(attachmentEntry), List.of(attachment)),
                JdbcV1TestFixtures.run(
                        runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, fence,
                        attachmentEntry.id(), null, 0, BASE_TIME),
                JdbcV1TestFixtures.checkpoint(
                        runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, attachmentEntry.id(), null, null),
                "op-bin",
                "fp-bin",
                fence,
                List.of()));

        StoredAttachment loaded = store.findAttachment(primary, "binary-image").orElseThrow();
        assertArrayEquals(bytes, loaded.content());
        assertEquals(attachment.reference().sha256(), loaded.reference().sha256());

        SessionEntry second = JdbcTestSupport.entry(primary.sessionId(), "entry-2", attachmentEntry.id(), 2L);
        SessionEntry third = JdbcTestSupport.entry(primary.sessionId(), "entry-3", second.id(), 3L);
        store.commit(new RunCommit.FinishRun(
                runKey,
                started.run().revision(),
                started.session().tipEntryId(),
                fence,
                EntryBatch.of(List.of(second, third)),
                JdbcV1TestFixtures.run(
                        runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN, 0L, null,
                        attachmentEntry.id(), null, 0, BASE_TIME),
                null,
                null,
                null,
                List.of()));

        SessionSnapshot branched = store.branch(primary, 3L, attachmentEntry.id());
        assertEquals(attachmentEntry.id(), branched.tipEntryId());
        SessionTree tree = store.readTree(primary);
        assertEquals(3, tree.allEntries().size());
        assertTrue(store.find(otherTenant).isPresent());

        store.delete(primary);
        assertTrue(store.find(primary).isEmpty());
        assertTrue(store.find(sibling).isPresent());
        assertTrue(store.find(otherTenant).isPresent());
        assertEquals(0, JdbcTestSupport.count(dataSource, JdbcAgentSchema.SESSION_ATTACHMENT_TABLE));
        assertEquals(2, JdbcTestSupport.count(dataSource, JdbcAgentSchema.SESSION_INDEX_TABLE));

        ExternalJdbcDatabaseSupport.assertSqlIdentityValuesAreDistinct(
                dataSource, actualDialect, "tenant-pad", "tenant-pad ");
        if (actualDialect == JdbcDialect.MYSQL) {
            ExternalJdbcDatabaseSupport.assertMysqlNoPadCollation(dataSource);
        }
    }

    /** Creates a store pinned to a deterministic UTC instant for lease and expiry tests. */
    private JdbcAgentStore storeAt(Instant instant) {
        return new JdbcAgentStore(
                dataSource, new JacksonJsonCodec(), Clock.fixed(instant, ZoneOffset.UTC), blobStore);
    }

    /** 3. Races concurrent CAS updates and expired-lease claims on real DB row locks. */
    @Test
    void concurrentCasAndClaimRaceProduceSingleWinner() throws Exception {
        SessionKey key = SessionKey.of("concurrent-cas");
        Instant t0 = Instant.parse("2026-12-01T00:00:00Z");
        JdbcAgentStore clocked = storeAt(t0);
        clocked.create(key, "contention", Map.of());
        ExecutionFence expired = new ExecutionFence("owner-0", 1L, t0.minusSeconds(5));
        int writers = 8;
        CountDownLatch startReady = new CountDownLatch(writers);
        CountDownLatch startGo = new CountDownLatch(1);
        List<Future<Boolean>> startOutcomes = new ArrayList<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int index = 0; index < writers; index++) {
                int writer = index;
                startOutcomes.add(executor.submit(() -> {
                    startReady.countDown();
                    startGo.await();
                    try {
                        clocked.start(JdbcV1TestFixtures.startCommand(
                                key, 0L, null, "run-c-" + writer,
                                "op-c-" + writer, "fp-c-" + writer, expired, t0));
                        return true;
                    } catch (SessionBusyException | SessionConflictException expected) {
                        return false;
                    }
                }));
            }
            assertTrue(startReady.await(20, TimeUnit.SECONDS));
            startGo.countDown();
            int winners = 0;
            for (Future<Boolean> outcome : startOutcomes) {
                if (outcome.get(30, TimeUnit.SECONDS)) {
                    winners++;
                }
            }
            assertEquals(1, winners);
        }

        RunKey winningRun = clocked.listRuns(key).getFirst().key();
        CountDownLatch claimReady = new CountDownLatch(writers);
        CountDownLatch claimGo = new CountDownLatch(1);
        List<Future<Optional<ExecutionFence>>> claimOutcomes = new ArrayList<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int index = 0; index < writers; index++) {
                String owner = "claimer-" + index;
                claimOutcomes.add(executor.submit(() -> {
                    claimReady.countDown();
                    claimGo.await();
                    return clocked.claim(winningRun, owner, t0, t0.plusSeconds(120));
                }));
            }
            assertTrue(claimReady.await(20, TimeUnit.SECONDS));
            claimGo.countDown();
            List<ExecutionFence> claimed = new ArrayList<>();
            for (Future<Optional<ExecutionFence>> future : claimOutcomes) {
                future.get(30, TimeUnit.SECONDS).ifPresent(claimed::add);
            }
            assertEquals(1, claimed.size());
            assertEquals(2L, claimed.getFirst().generation());
        }
    }

    /** 4. Confirms active heartbeat prevents lease stealing and late owner writes are rejected. */
    @Test
    void heartbeatRenewalBlocksStealAndLateOwnerRejected() {
        SessionKey key = SessionKey.of("heartbeat-fence");
        Instant t0 = Instant.parse("2026-12-01T00:00:00Z");
        JdbcAgentStore clocked = storeAt(t0);
        clocked.create(key, "heartbeat", Map.of());
        ExecutionFence owner1 = new ExecutionFence("owner-1", 1L, t0.plusSeconds(15));
        CommitResult started = clocked.start(JdbcV1TestFixtures.startCommand(
                key, 0L, null, "run-hb", "op-hb", "fp-hb", owner1, t0));
        RunKey runKey = started.run().key();

        RenewResult renewed = clocked.renew(runKey, owner1, t0.plusSeconds(300));
        assertTrue(renewed.isOwned());
        assertEquals(LeaseStatus.RENEWED, renewed.status());
        assertTrue(clocked.claim(runKey, "owner-2", t0.plusSeconds(60), t0.plusSeconds(600)).isEmpty());

        ExecutionFence owner2 = clocked.claim(
                        runKey, "owner-2", t0.plusSeconds(301), t0.plusSeconds(600))
                .orElseThrow();
        assertEquals(2L, owner2.generation());
        assertEquals(LeaseStatus.FENCE_LOST, clocked.renew(runKey, owner1, t0.plusSeconds(900)).status());

        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
        assertThrows(
                SessionConflictException.class,
                () -> clocked.commit(new RunCommit.AdvancePhase(
                        runKey,
                        started.run().revision(),
                        started.session().tipEntryId(),
                        owner1,
                        ExecutionPhase.CALL_MODEL,
                        RunState.RUNNING,
                        cp,
                        List.of(),
                        List.of())));
    }

    /** 5. Confirms ResolveUnknownOutcome succeeds after reopening the store with no live lease. */
    @Test
    void resolveUnknownOutcomeSucceedsAfterRestartWithoutLiveLease() {
        SessionKey key = SessionKey.of("resolve-unknown");
        store.create(key, "unknown", Map.of());
        ExecutionFence fence = new ExecutionFence("owner-1", 1L, Instant.now().plusSeconds(60));
        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                key, 0L, null, "run-unk", "op-unk", "fp-unk", fence, BASE_TIME));
        RunKey runKey = started.run().key();
        RunCheckpoint cpRunning = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
        CommitResult running = store.commit(new RunCommit.AdvancePhase(
                runKey, 0L, started.session().tipEntryId(), fence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpRunning, List.of(), List.of()));
        ToolIntent intent = JdbcV1TestFixtures.intent(
                runKey, "b-unk", 0, "tc-unk", "refund_order", "exec-unk-1",
                ToolIntentState.OUTCOME_UNKNOWN, 1, 1L, null, BASE_TIME);
        SuspensionItem item = new SuspensionItem(
                "item-unk", 0, intent.intentId(),
                new ApprovalRequest("tc-unk", "refund_order", JsonMaps.empty(), "review"),
                Instant.now().plusSeconds(300), ItemState.PENDING, null, null, null, null);
        SuspensionBatch batch = new SuspensionBatch(
                "b-unk", runKey, 0L, SuspensionState.OPEN, List.of(item), BASE_TIME, null);
        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 2L, ExecutionPhase.PREPARE_TOOLS, 0, running.session().tipEntryId(), null, "b-unk");
        CommitResult suspended = store.commit(new RunCommit.PrepareToolBatch(
                runKey, running.run().revision(), running.session().tipEntryId(), fence,
                EntryBatch.of(List.of()), List.of(intent), batch, RunState.SUSPENDED, (cp).phase(), cp, List.of()));
        assertEquals(RunState.SUSPENDED, suspended.run().state());

        store.submit(
                runKey,
                "b-unk",
                new SuspensionSubmission(
                        "item-unk", 0L, "op-unk-app", "alice", new ApprovalAnswer(true, "ok")),
                Instant.now());
        ExecutionFence resumedFence = store.claim(
                        runKey, "owner-2", Instant.now(), Instant.now().plusSeconds(60))
                .orElseThrow();
        CommitResult unknownState = store.commit(new RunCommit.AdvancePhase(
                runKey,
                suspended.run().revision(),
                suspended.session().tipEntryId(),
                resumedFence,
                ExecutionPhase.EXECUTE_TOOLS,
                RunState.OUTCOME_UNKNOWN,
                cp,
                List.of(),
                List.of()));
        assertNull(unknownState.run().fence());

        // Reopen store to simulate JVM restart; human disposition runs without any live lease.
        JdbcAgentStore reopened = new JdbcAgentStore(dataSource, blobStore);
        var confirmed = JdbcV1TestFixtures.toolResult("confirmed", false);
        ToolIntent resolvedIntent = new ToolIntent(
                runKey, "b-unk", 0, "tc-unk", "refund_order",
                JsonMaps.builder().put("orderId", "ord-0").build(),
                "fp-refund_order", intent.replayPolicy(), "exec-unk-1",
                ToolIntentState.SUCCEEDED, 1, 2L, confirmed, "operator", "reconciled", Instant.now(), ToolOrigin.local(), null);
        OutcomeResolutionRequest request = new OutcomeResolutionRequest(
                runKey, "b-unk", 0, unknownState.run().revision(),
                OutcomeDisposition.CONFIRM_SUCCEEDED, "operator", "reconciled",
                "op-unk-resolve", confirmed);
        CommitResult resolved = reopened.commit(new RunCommit.ResolveUnknownOutcome(
                runKey,
                unknownState.run().revision(),
                unknownState.session().tipEntryId(),
                new ExecutionFence("operator", 0L, Instant.now()),
                request,
                resolvedIntent,
                RunState.RUNNING,
                ExecutionPhase.EXECUTE_TOOLS,
                cp,
                List.of(new JournalEventDraft("tool.outcome_resolved", null, JsonMaps.empty()))));
        assertEquals(RunState.RUNNING, resolved.run().state());
        assertEquals(
                ToolIntentState.SUCCEEDED,
                reopened.findIntents(runKey, "b-unk").getFirst().state());
    }

    /** 6. Verifies SuspensionStore submission, idempotency, and DueSuspension keyset pagination. */
    @Test
    void suspensionWorkflowAndDueSuspensionKeysetPagination() {
        Instant t0 = Instant.parse("2026-12-01T00:00:00Z");
        JdbcAgentStore clocked = storeAt(t0);
        ExecutionFence fence = new ExecutionFence("owner", 1L, t0.plusSeconds(60));
        for (String suffix : List.of("a", "b")) {
            SessionKey key = SessionKey.of("susp-" + suffix);
            clocked.create(key, suffix, Map.of());
            CommitResult started = clocked.start(JdbcV1TestFixtures.startCommand(
                    key, 0L, null, "run-" + suffix, "op-" + suffix, "fp-" + suffix, fence, t0));
            RunKey runKey = started.run().key();
            RunCheckpoint cpRunning = JdbcV1TestFixtures.checkpoint(
                    runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
            CommitResult running = clocked.commit(new RunCommit.AdvancePhase(
                    runKey, 0L, started.session().tipEntryId(), fence,
                    ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpRunning, List.of(), List.of()));
            SuspensionItem item = new SuspensionItem(
                    "item-" + suffix, 0, null,
                    new InputRequest("Prompt " + suffix, null, JsonMaps.empty()),
                    t0.minusSeconds(1), ItemState.PENDING, null, null, null, null);
            SuspensionBatch batch = new SuspensionBatch(
                    "batch-" + suffix, runKey, 0L, SuspensionState.OPEN, List.of(item), t0, null);
            RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                    runKey, 2L, ExecutionPhase.PREPARE_TOOLS, 0, running.session().tipEntryId(), null,
                    "batch-" + suffix);
            clocked.commit(new RunCommit.PrepareToolBatch(
                    runKey, running.run().revision(), running.session().tipEntryId(), fence,
                    EntryBatch.of(List.of()), List.of(), batch, RunState.SUSPENDED, (cp).phase(), cp, List.of()));
        }

        List<DueSuspension> page1 = clocked.findDue(t0, 1, null);
        assertEquals(List.of("item-a"), page1.stream().map(DueSuspension::itemId).toList());
        List<DueSuspension> page2 = clocked.findDue(t0, 5, DueSuspensionCursor.of(page1.getLast()));
        assertEquals(List.of("item-b"), page2.stream().map(DueSuspension::itemId).toList());

        DueSuspension first = page1.getFirst();
        SuspensionSubmitResult expired = clocked.submit(
                first.runKey(),
                first.batchId(),
                new SuspensionSubmission(
                        first.itemId(), 0L, "op-exp-a", "system:expiry",
                        new io.github.kongweiguang.ja.agent.suspension.InputSubmission(JsonMaps.empty())),
                t0);
        assertTrue(expired.becameReady());
        assertEquals(ItemState.EXPIRED, expired.item().state());
        assertTrue(clocked.findRecoverable(t0, 10, null).stream()
                .anyMatch(run -> run.runId().equals(first.runKey().runId())));
    }

    /** 7. Verifies readActive stops at compaction boundary and listAllSessions includes all states. */
    @Test
    void readActiveStopsAtCompactionAndListAllSessionsPaginatesAllStates() {
        SessionKey compactedKey = new SessionKey("t-list", "u-1", "s-comp");
        SessionKey idleKey = new SessionKey("t-list", "u-2", "s-idle");
        store.create(compactedKey, "compacted", Map.of());
        store.create(idleKey, "idle", Map.of());
        ExecutionFence fence = new ExecutionFence("owner", 1L, Instant.now().plusSeconds(60));
        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                compactedKey, 0L, null, "r-comp", "op-comp", "fp-comp", fence, BASE_TIME));
        RunKey runKey = started.run().key();
        SessionEntry compaction = SessionEntry.compaction(
                "e-comp", compactedKey.sessionId(), started.session().tipEntryId(), 2L,
                new CompactionPayload("e-comp", "compacted summary", 40L, 10L, null), BASE_TIME);
        SessionEntry after = JdbcTestSupport.entry(compactedKey.sessionId(), "e-after", compaction.id(), 3L);
        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.FINALIZE_TURN, 0, after.id(), null, null);
        store.commit(new RunCommit.CommitCompaction(
                runKey, 0L, started.session().tipEntryId(), fence,
                EntryBatch.of(List.of(compaction, after)), cp, RunAccounting.ZERO, List.of()));

        SessionReadView view = store.readActive(compactedKey);
        assertNotNull(view.boundary());
        assertEquals("compacted summary", view.boundary().summary());
        assertEquals(List.of("e-after"), view.activeEntries().stream().map(SessionEntry::id).toList());

        // Both active and idle sessions appear in listAllSessions.
        assertEquals(2, store.listAllSessions(10, 0).size());
        assertEquals(1, store.listAllSessions(1, 0).size());
        assertEquals(1, store.listAllSessions(1, 1).size());
        assertThrows(SessionBusyException.class, () -> store.archive(compactedKey, Instant.now()));
    }

    /** 8. Verifies milestone journal monotonic cursors, replay, snapshot, and delta rejection. */
    @Test
    void milestoneJournalAssignsMonotonicCursorsAndRejectsTokenDeltas() {
        SessionKey key = SessionKey.of("journal-it");
        store.create(key, "journal", Map.of());
        ExecutionFence fence = new ExecutionFence("owner", 1L, Instant.now().plusSeconds(60));
        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                key, 0L, null, "run-j", "op-j", "fp-j", fence, BASE_TIME));
        RunKey runKey = started.run().key();

        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
        CommitResult committed = store.commit(new RunCommit.AdvancePhase(
                runKey,
                0L,
                started.session().tipEntryId(),
                fence,
                ExecutionPhase.CALL_MODEL,
                RunState.RUNNING,
                cp,
                List.of(
                        new JournalEventDraft("turn.started", started.session().tipEntryId(), JsonMaps.empty()),
                        new JournalEventDraft("model.called", started.session().tipEntryId(), JsonMaps.empty())),
                List.of()));
        assertEquals(3L, committed.journalHighWatermark());
        assertEquals(3L, store.highWatermark(runKey));
        List<JournalEvent> tail = store.readAfter(runKey, 1L, 10);
        assertEquals(List.of(2L, 3L), tail.stream().map(JournalEvent::cursor).toList());
        assertEquals(RunState.RUNNING, store.snapshot(runKey).orElseThrow().state());

        assertThrows(
                JaException.class,
                () -> store.commit(new RunCommit.AdvancePhase(
                        runKey,
                        committed.run().revision(),
                        committed.session().tipEntryId(),
                        fence,
                        ExecutionPhase.CALL_MODEL,
                        RunState.RUNNING,
                        cp,
                        List.of(new JournalEventDraft("assistant.token_delta", null, JsonMaps.empty())),
                        List.of())));
    }

    /** 9. Verifies ja_session_index row locking serializes claims across connections. */
    @Test
    void skipLockedClaimReturnsEmptyImmediatelyWhileSessionOrRunRowLocked() throws Exception {
        Assumptions.assumeTrue(actualDialect.supportsSkipLocked(), "Requires SKIP LOCKED dialect");
        SessionKey key = new SessionKey("t-skip", "u-skip", "s-skip");
        Instant t0 = Instant.parse("2026-12-01T00:00:00Z");
        JdbcAgentStore clocked = storeAt(t0);
        clocked.create(key, "skip-locked", Map.of());
        ExecutionFence expired = new ExecutionFence("dead-node", 1L, t0.minusSeconds(30));
        CommitResult started = clocked.start(JdbcV1TestFixtures.startCommand(
                key, 0L, null, "run-skip", "op-skip", "fp-skip", expired, t0));
        RunKey runKey = started.run().key();

        String lockSql = JdbcSessionWalRepository.lockIndexSql(true, true);
        try (Connection locker = dataSource.getConnection()) {
            locker.setAutoCommit(false);
            try (PreparedStatement stmt = locker.prepareStatement(
                    JdbcSessionWalRepository.lockIndexSql(true, false))) {
                stmt.setString(1, key.tenantId());
                stmt.setString(2, key.userId());
                stmt.setString(3, key.sessionId());
                try (ResultSet rows = stmt.executeQuery()) {
                    assertTrue(rows.next());
                }
            }
            try (Connection reader = dataSource.getConnection();
                    PreparedStatement skipStmt = reader.prepareStatement(lockSql)) {
                reader.setAutoCommit(false);
                skipStmt.setString(1, key.tenantId());
                skipStmt.setString(2, key.userId());
                skipStmt.setString(3, key.sessionId());
                long startMs = System.nanoTime();
                try (ResultSet rows = skipStmt.executeQuery()) {
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startMs);
                    assertFalse(rows.next());
                    assertTrue(elapsedMs < 5_000L, "Expected fast SKIP LOCKED return, took " + elapsedMs + "ms");
                }
                reader.rollback();
            }
            locker.rollback();
        }

        ExecutionFence claimed = clocked.claim(runKey, "node-b", t0, t0.plusSeconds(60))
                .orElseThrow();
        assertEquals(2L, claimed.generation());
    }

    /** 10. Verifies summarizeRunStates aggregates scalar estimated_cost columns across currencies. */
    @Test
    void summarizeRunStatesAggregatesScalarEstimatedCostsAcrossCurrencies() {
        Instant t0 = Instant.parse("2026-12-01T00:00:00Z");
        JdbcAgentStore clocked = storeAt(t0);
        ExecutionFence fence = new ExecutionFence("worker", 1L, t0.plusSeconds(60));

        insertRunWithCost(clocked, "s-cost-usd-1", "r-u1", RunState.RUNNING, fence, t0, "0.1250", "usd");
        insertRunWithCost(clocked, "s-cost-usd-2", "r-u2", RunState.COMPLETED, fence, t0, "1.3750", "USD");
        insertRunWithCost(clocked, "s-cost-cny-1", "r-c1", RunState.SUSPENDED, fence, t0, "12.50", " cny ");

        RunStateSummary summary = clocked.summarizeRunStates();
        assertEquals(1, summary.activeRuns());
        assertEquals(1, summary.waitingRuns());
        assertEquals(0, summary.unknownOutcomeRuns());
        assertEquals(Set.of("CNY", "USD"), summary.estimatedCostByCurrency().keySet());
        assertEquals(0, new BigDecimal("1.5000").compareTo(summary.estimatedCostByCurrency().get("USD")));
        assertEquals(0, new BigDecimal("12.50").compareTo(summary.estimatedCostByCurrency().get("CNY")));
        assertNull(summary.totalEstimatedCost());
    }

    private static void insertRunWithCost(
            JdbcAgentStore store,
            String sessionId,
            String runId,
            RunState state,
            ExecutionFence fence,
            Instant now,
            String amount,
            String currency) {
        SessionKey sessionKey = new SessionKey("t-cost", "u-1", sessionId);
        SessionSnapshot session = store.create(sessionKey, sessionId, Map.of());
        RunKey runKey = new RunKey(sessionKey, runId);
        SessionEntry init = JdbcTestSupport.entry(sessionKey.sessionId(), "e-" + runId, null, 1L);
        RunAccounting accounting = new RunAccounting(
                1,
                0,
                new Usage(10, 5, 0, 0, 0, 15),
                Usage.ZERO,
                false,
                1,
                Duration.ofMillis(10L),
                new MoneyAmount(new BigDecimal(amount), currency));
        StoredRun run = new StoredRun(
                runKey,
                state,
                ExecutionPhase.PREPARE_TURN,
                0L,
                state.isTerminal() ? null : fence,
                init.id(),
                null,
                JdbcV1TestFixtures.profile(sessionKey),
                accounting,
                null,
                null,
                null,
                null,
                0,
                null,
                null,
                null,
                now,
                now,
                state.isTerminal() ? now : null);
        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, init.id(), null, null);
        store.start(new StartRunCommand(
                sessionKey,
                session.version(),
                session.tipEntryId(),
                EntryBatch.single(init),
                run,
                cp,
                "op-" + runId,
                "fp-" + runId,
                fence,
                List.of()));
    }

    /**
     * Verifies PostgreSQL writable transactions apply transaction-local
     * {@code idle_in_transaction_session_timeout} and default-clock stores align with
     * PostgreSQL {@code clock_timestamp()}.
     */
    @Test
    void postgresWritableTransactionsBoundIdleTimeoutAndUseDatabaseClock() throws SQLException {
        Assumptions.assumeTrue(actualDialect == JdbcDialect.POSTGRESQL);
        String originalTimeout;
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT current_setting('idle_in_transaction_session_timeout')")) {
            assertTrue(rows.next());
            originalTimeout = rows.getString(1);
        }

        long dbNowBefore;
        long dbNowInside;
        String insideTimeout;
        String afterTimeout;
        try (Connection connection = dataSource.getConnection()) {
            dbNowBefore = JdbcTransactions.queryDatabaseEpochMillis(connection, JdbcDialect.POSTGRESQL);
            connection.setAutoCommit(false);
            try {
                dbNowInside = JdbcTransactions.initWritablePostgresSession(connection, 2_000L);
                try (Statement statement = connection.createStatement();
                        ResultSet rows = statement.executeQuery(
                                "SELECT current_setting('idle_in_transaction_session_timeout')")) {
                    assertTrue(rows.next());
                    insideTimeout = rows.getString(1);
                }
                connection.commit();
            } finally {
                connection.setAutoCommit(true);
            }
            try (Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery(
                            "SELECT current_setting('idle_in_transaction_session_timeout')")) {
                assertTrue(rows.next());
                afterTimeout = rows.getString(1);
            }
        }
        assertEquals("2s", insideTimeout);
        assertEquals(originalTimeout, afterTimeout);
        assertTrue(Math.abs(dbNowInside - dbNowBefore) < 5_000L);

        SessionKey key = new SessionKey("t-dbclock", "u-1", "s-dbclock");
        JdbcAgentStore dbClockStore = new JdbcAgentStore(
                dataSource, new JacksonJsonCodec(), null, blobStore, 2_000L);
        SessionSnapshot created = dbClockStore.create(key, "db-clock", Map.of());
        long dbNowAfter;
        try (Connection connection = dataSource.getConnection()) {
            dbNowAfter = JdbcTransactions.queryDatabaseEpochMillis(connection, JdbcDialect.POSTGRESQL);
        }
        long createdMs = created.createdAt().toEpochMilli();
        assertTrue(createdMs >= dbNowBefore - 1_000L && createdMs <= dbNowAfter + 1_000L,
                "Expected createdAt " + createdMs + " between " + dbNowBefore + " and " + dbNowAfter);
    }
}
