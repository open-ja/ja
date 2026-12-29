/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.InlineAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.RetentionBatchResult;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

/**
 * Verifies external {@link AttachmentBlobStore} integration in {@link JdbcAgentStore},
 * {@link JdbcAttachmentDao}, {@link JdbcAgentSchema}, and {@link BlobToolOutputStore}.
 *
 * @author kongweiguang
 */
class JdbcAttachmentBlobStoreTest {
    private static final Instant T0 = Instant.parse("2026-12-01T12:00:00Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    /** External write stores content_data=NULL and non-null storage_key; read round-trips bytes. */
    @Test
    void externalWriteStoresNullContentDataAndRoundTripsBytes() throws SQLException {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey key = new SessionKey("t1", "u1", "s-ext");
        store.create(key, "external", Map.of());
        byte[] bytes = JdbcV1TestFixtures.bytes(32_769, 13);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("att-ext-1", bytes);
        SessionEntry entry = attachmentEntry(key.sessionId(), "e-1", null, 1L, attachment);

        startWithEntry(store, key, 0L, null, "r-1", "op-1", entry, List.of(attachment));

        try (Connection connection = ds.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT content_data, storage_key FROM ja_attachment "
                                + "WHERE tenant_id = ? AND user_id = ? AND session_id = ? "
                                + "AND attachment_id = ?")) {
            statement.setString(1, key.tenantId());
            statement.setString(2, key.userId());
            statement.setString(3, key.sessionId());
            statement.setString(4, "att-ext-1");
            try (ResultSet row = statement.executeQuery()) {
                assertTrue(row.next());
                assertNull(row.getBytes("content_data"));
                assertNotNull(row.getString("storage_key"));
                assertFalse(row.getString("storage_key").isBlank());
            }
        }

        StoredAttachment loaded = store.findAttachment(key, "att-ext-1").orElseThrow();
        assertArrayEquals(bytes, loaded.content());
        assertEquals(attachment.reference(), loaded.reference());
        assertEquals(1, blobStore.objectCount());
    }

    /** Tampered blob bytes are rejected via SHA-256 verification on read. */
    @Test
    void tamperedExternalBlobIsRejectedOnRead() {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey key = new SessionKey("t1", "u1", "s-tamper");
        store.create(key, "tamper", Map.of());
        byte[] bytes = JdbcV1TestFixtures.bytes(1024, 5);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("att-tamper", bytes);
        SessionEntry entry = attachmentEntry(key.sessionId(), "e-1", null, 1L, attachment);

        startWithEntry(store, key, 0L, null, "r-1", "op-1", entry, List.of(attachment));
        String storageKey = blobStore.writtenKeys.getFirst();
        byte[] corrupted = bytes.clone();
        corrupted[0] ^= 0x55;
        blobStore.overwrite(key, storageKey, corrupted);

        JaException error = assertThrows(
                JaException.class, () -> store.findAttachment(key, "att-tamper"));
        assertTrue(error.getMessage().contains("SHA-256"));
    }

    /** Missing external blob fails loudly with a clear JaException instead of returning empty. */
    @Test
    void missingExternalBlobThrowsClearJaException() {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey key = new SessionKey("t1", "u1", "s-missing");
        store.create(key, "missing", Map.of());
        byte[] bytes = JdbcV1TestFixtures.bytes(512, 9);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("att-missing", bytes);
        SessionEntry entry = attachmentEntry(key.sessionId(), "e-1", null, 1L, attachment);

        startWithEntry(store, key, 0L, null, "r-1", "op-1", entry, List.of(attachment));
        blobStore.delete(key, blobStore.writtenKeys.getFirst());

        JaException error = assertThrows(
                JaException.class, () -> store.findAttachment(key, "att-missing"));
        assertTrue(error.getMessage().contains("att-missing"));
        assertTrue(error.getMessage().toLowerCase().contains("missing"));
    }

    /** DB transaction failure after blob upload triggers best-effort compensate-delete. */
    @Test
    void dbFailureCompensateDeletesNewlyWrittenOrphanBlobs() throws SQLException {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey key = new SessionKey("t1", "u1", "s-rollback");
        store.create(key, "rollback", Map.of());
        // Force ja_checkpoint insert to fail AFTER ja_attachment uploaded and inserted its blob.
        execute(ds, "ALTER TABLE ja_checkpoint ADD CONSTRAINT chk_fail_test CHECK (revision < 0)");

        byte[] bytes = JdbcV1TestFixtures.bytes(2048, 21);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("att-orphan", bytes);
        SessionEntry entry = attachmentEntry(key.sessionId(), "e-1", null, 1L, attachment);

        assertThrows(
                SessionStorageException.class,
                () -> startWithEntry(store, key, 0L, null, "r-1", "op-1", entry, List.of(attachment)));

        assertEquals(0, JdbcTestSupport.count(ds, JdbcAgentSchema.ATTACHMENT_TABLE));
        assertEquals(0, blobStore.objectCount());
        assertEquals(1, blobStore.deletedKeys.size());
    }

    /** Duplicate/idempotent attachment write never deletes a previously committed blob on failure. */
    @Test
    void duplicateAttachmentNeverDeletesPreviouslyCommittedBlobOnFailure() throws SQLException {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey key = new SessionKey("t1", "u1", "s-dup");
        store.create(key, "dup", Map.of());
        byte[] bytes1 = JdbcV1TestFixtures.bytes(512, 3);
        StoredAttachment existing = JdbcV1TestFixtures.imageAttachment("att-existing", bytes1);
        SessionEntry entry1 = attachmentEntry(key.sessionId(), "e-1", null, 1L, existing);
        CommitResult started = startWithEntry(
                store, key, 0L, null, "r-1", "op-1", entry1, List.of(existing));
        String existingKey = blobStore.writtenKeys.getFirst();

        // Advance to RUNNING and force ja_journal/ja_checkpoint failure on finish with both
        // the already-committed attachment and a brand new attachment.
        ExecutionFence fence = new ExecutionFence("owner-1", 1L, T0.plusSeconds(60));
        RunKey runKey = started.run().key();
        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.PREPARE_TURN, 0, entry1.id(), null, null);
        CommitResult running = store.commit(new RunCommit.AdvancePhase(
                runKey, 0L, entry1.id(), fence,
                ExecutionPhase.PREPARE_TURN, RunState.RUNNING, cp, List.of()));

        execute(ds, "ALTER TABLE ja_checkpoint ADD CONSTRAINT chk_fail_dup CHECK (turn_index < 1)");

        byte[] bytes2 = JdbcV1TestFixtures.bytes(256, 8);
        StoredAttachment newlyAdded = JdbcV1TestFixtures.imageAttachment("att-new", bytes2);
        UserMessage msg = new UserMessage(List.of(
                new ImageContent(Base64.getEncoder().encodeToString(bytes1), "image/png"),
                new ImageContent(Base64.getEncoder().encodeToString(bytes2), "image/png")),
                T0);
        int[] index = {0};
        List<AttachmentRef> refs = List.of(existing.reference(), newlyAdded.reference());
        JsonObject payload = MessageCodec.toJson(msg, ignored -> refs.get(index[0]++));
        SessionEntry entry2 = new SessionEntry(
                "e-2", key.sessionId(), entry1.id(), 2L, EntryType.MESSAGE, payload, T0);
        RunCheckpoint nextCp = JdbcV1TestFixtures.checkpoint(
                runKey, 2L, ExecutionPhase.CALL_MODEL, 1, entry2.id(), null, null);

        assertThrows(
                SessionStorageException.class,
                () -> store.commit(new RunCommit.CommitModelResponse(
                        runKey,
                        running.run().revision(),
                        entry1.id(),
                        fence,
                        new EntryBatch(List.of(entry2), List.of(existing, newlyAdded)),
                        RunState.RUNNING,
                        ExecutionPhase.CALL_MODEL,
                        nextCp,
                        running.run().accounting(),
                        List.of())));

        assertTrue(blobStore.contains(key, existingKey));
        assertEquals(1, blobStore.objectCount());
        assertEquals(1, blobStore.deletedKeys.size());
        assertFalse(blobStore.deletedKeys.contains(existingKey));
        assertArrayEquals(bytes1, store.findAttachment(key, "att-existing").orElseThrow().content());
    }

    /** purge(sessionKey) deletes blobs only after commit; busy purge preserves blobs. */
    @Test
    void purgeDeletesSessionBlobsOnlyAfterCommit() throws SQLException {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey key = new SessionKey("t1", "u1", "s-purge");
        store.create(key, "purge", Map.of());
        byte[] bytes = JdbcV1TestFixtures.bytes(1024, 11);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("att-p", bytes);
        SessionEntry entry = attachmentEntry(key.sessionId(), "e-1", null, 1L, attachment);
        CommitResult started = startWithEntry(
                store, key, 0L, null, "r-1", "op-1", entry, List.of(attachment));

        assertThrows(SessionBusyException.class, () -> store.purge(key));
        assertTrue(blobStore.deletedSessions.isEmpty());
        assertEquals(1, blobStore.objectCount());

        finishRun(store, started, new ExecutionFence("owner-1", 1L, T0.plusSeconds(60)));
        store.purge(key);

        assertEquals(0, JdbcTestSupport.count(ds, JdbcAgentSchema.ATTACHMENT_TABLE));
        assertEquals(List.of(key), blobStore.deletedSessions);
        assertEquals(0, blobStore.objectCount());
    }

    /** Retention purge deletes external blobs only for sessions that were actually purged. */
    @Test
    void purgeArchivedSessionsBeforeDeletesBlobsOnlyForPurgedSessions() {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore store = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);

        SessionKey oldKey = new SessionKey("t1", "u1", "s-old");
        store.create(oldKey, "old", Map.of());
        StoredAttachment oldAtt = JdbcV1TestFixtures.imageAttachment(
                "att-old", JdbcV1TestFixtures.bytes(256, 1));
        CommitResult oldStarted = startWithEntry(
                store,
                oldKey,
                0L,
                null,
                "r-old",
                "op-old",
                attachmentEntry(oldKey.sessionId(), "e-old", null, 1L, oldAtt),
                List.of(oldAtt));
        finishRun(store, oldStarted, new ExecutionFence("owner-1", 1L, T0.plusSeconds(60)));
        store.archive(oldKey, T0.minusSeconds(3600));

        SessionKey recentKey = new SessionKey("t1", "u1", "s-recent");
        store.create(recentKey, "recent", Map.of());
        StoredAttachment recentAtt = JdbcV1TestFixtures.imageAttachment(
                "att-recent", JdbcV1TestFixtures.bytes(256, 2));
        CommitResult recentStarted = startWithEntry(
                store,
                recentKey,
                0L,
                null,
                "r-rec",
                "op-rec",
                attachmentEntry(recentKey.sessionId(), "e-rec", null, 1L, recentAtt),
                List.of(recentAtt));
        finishRun(store, recentStarted, new ExecutionFence("owner-1", 1L, T0.plusSeconds(60)));
        store.archive(recentKey, T0.minusSeconds(60));

        RetentionBatchResult result = store.purgeArchivedSessionsBefore(T0.minusSeconds(600), 10);
        assertEquals(1, result.purged());
        assertEquals(List.of(oldKey), blobStore.deletedSessions);
        assertEquals(1, blobStore.objectCount());
        assertTrue(store.findAttachment(recentKey, "att-recent").isPresent());
    }

    /** Legacy inline rows remain readable even when an external blob store is configured. */
    @Test
    void externalStoreReadsLegacyInlineAttachmentRows() {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        JdbcAgentStore inlineStore = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK);

        SessionKey key = new SessionKey("t1", "u1", "s-legacy-inline");
        inlineStore.create(key, "legacy", Map.of());
        byte[] bytes = JdbcV1TestFixtures.bytes(777, 17);
        StoredAttachment attachment = JdbcV1TestFixtures.imageAttachment("att-inline", bytes);
        SessionEntry entry = attachmentEntry(key.sessionId(), "e-1", null, 1L, attachment);
        startWithEntry(inlineStore, key, 0L, null, "r-1", "op-1", entry, List.of(attachment));

        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        JdbcAgentStore externalStore = new JdbcAgentStore(
                ds, new JacksonJsonCodec(), FIXED_CLOCK, blobStore);
        StoredAttachment loaded = externalStore.findAttachment(key, "att-inline").orElseThrow();
        assertArrayEquals(bytes, loaded.content());
        assertEquals(0, blobStore.getCalls);
    }

    /** Idempotent schema migration upgrades legacy NOT NULL content_data without storage_key. */
    @Test
    void migrateAttachmentBlobColumnsIsIdempotentAndPassesVerify() throws SQLException {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        String legacySql = JdbcAgentSchema.ddlScript(JdbcDialect.H2)
                .replace("    content_data BLOB,\n", "    content_data BLOB NOT NULL,\n")
                .replace("    storage_key VARCHAR(512),\n", "");
        assertTrue(legacySql.contains("content_data BLOB NOT NULL,"));
        assertFalse(legacySql.contains("storage_key"));
        execute(ds, legacySql);

        assertThrows(SessionStorageException.class, () -> JdbcAgentSchema.verify(ds));

        JdbcAgentSchema.migrateAttachmentBlobColumns(ds);
        JdbcAgentSchema.migrateAttachmentBlobColumns(ds);
        assertTrue(JdbcAgentSchema.verify(ds));

        // Ensure null blob store parameter defaults cleanly to inline mode.
        JdbcAgentStore defaultStore = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, null);
        assertTrue(defaultStore.findAttachment(new SessionKey("t", "u", "missing"), "x").isEmpty());
        assertTrue(InlineAttachmentBlobStore.instance().isInline());
        assertThrows(
                JaException.class,
                () -> readWithInlineAfterExternalWrite(ds));
    }

    /** BlobToolOutputStore supports save/readLines/search/deleteBySession and isolates tenants. */
    @Test
    void blobToolOutputStoreSupportsPagingSearchIsolationAndScopedDelete() {
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        BlobToolOutputStore outputStore = new BlobToolOutputStore(blobStore, 8, FIXED_CLOCK);
        SessionKey owner = new SessionKey("t1", "u1", "s-out");
        SessionKey otherTenant = new SessionKey("t2", "u1", "s-out");

        // Save a sibling media attachment sharing the same blob store and session key.
        byte[] mediaBytes = "img-data".getBytes(StandardCharsets.UTF_8);
        AttachmentRef mediaRef = JdbcV1TestFixtures.imageAttachment("media-1", mediaBytes).reference();
        String mediaKey = blobStore.put(owner, mediaRef, mediaBytes);

        String content = "alpha line\nBeta match\ngamma\nBETA second\nomega";
        StoredToolOutputRef ref = outputStore.save(owner, "run-1", "call-1", "shell", content);
        assertEquals(5, ref.totalLines());
        assertEquals(content.getBytes(StandardCharsets.UTF_8).length, ref.totalBytes());

        ToolOutputSlice page = outputStore.readLines(owner, ref.outputId(), 2, 2).orElseThrow();
        assertEquals("Beta match\ngamma", page.content());
        assertEquals(2, page.startLine());
        assertEquals(3, page.endLine());
        assertTrue(page.truncated());

        ToolOutputSlice hits = outputStore.search(owner, ref.outputId(), "beta", 1).orElseThrow();
        assertEquals("2: Beta match", hits.content());
        assertEquals(2, hits.matchCount());
        assertTrue(hits.truncated());

        assertTrue(outputStore.readLines(otherTenant, ref.outputId(), 1, 5).isEmpty());
        assertTrue(outputStore.search(otherTenant, ref.outputId(), "beta", 5).isEmpty());

        outputStore.deleteBySession(owner);
        assertTrue(outputStore.readLines(owner, ref.outputId(), 1, 5).isEmpty());
        assertTrue(blobStore.deletedSessions.isEmpty());
        assertTrue(blobStore.contains(owner, mediaKey));
    }

    private static void readWithInlineAfterExternalWrite(JdbcDataSource ds) {
        InMemoryBlobStore external = new InMemoryBlobStore();
        JdbcAgentStore writer = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK, external);
        SessionKey key = new SessionKey("t1", "u1", "s-ext-only");
        writer.create(key, "ext-only", Map.of());
        StoredAttachment att = JdbcV1TestFixtures.imageAttachment(
                "att-ext-only", JdbcV1TestFixtures.bytes(128, 4));
        startWithEntry(
                writer,
                key,
                0L,
                null,
                "r-eo",
                "op-eo",
                attachmentEntry(key.sessionId(), "e-eo", null, 1L, att),
                List.of(att));

        JdbcAgentStore inlineReader = new JdbcAgentStore(ds, new JacksonJsonCodec(), FIXED_CLOCK);
        inlineReader.findAttachment(key, "att-ext-only");
    }

    private static CommitResult startWithEntry(
            JdbcAgentStore store,
            SessionKey key,
            long expectedVersion,
            String expectedTip,
            String runId,
            String opKey,
            SessionEntry entry,
            List<StoredAttachment> attachments) {
        RunKey runKey = new RunKey(key, runId);
        ExecutionFence fence = new ExecutionFence("owner-1", 1L, T0.plusSeconds(60));
        return store.start(new StartRunCommand(
                key,
                expectedVersion,
                expectedTip,
                new EntryBatch(List.of(entry), attachments),
                JdbcV1TestFixtures.run(
                        runKey, RunState.ACCEPTED, ExecutionPhase.PREPARE_TURN, 0L, fence,
                        entry.id(), null, 0, T0),
                JdbcV1TestFixtures.checkpoint(
                        runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, entry.id(), null, null),
                opKey,
                "fp-" + opKey,
                fence,
                List.of()));
    }

    private static void finishRun(
            JdbcAgentStore store, CommitResult started, ExecutionFence fence) {
        RunKey runKey = started.run().key();
        RunCheckpoint cp = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.PREPARE_TURN, 0, started.session().tipEntryId(), null, null);
        CommitResult running = store.commit(new RunCommit.AdvancePhase(
                runKey, 0L, started.session().tipEntryId(), fence,
                ExecutionPhase.PREPARE_TURN, RunState.RUNNING, cp, List.of()));
        StoredRun done = JdbcV1TestFixtures.run(
                runKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN,
                running.run().revision(), null, running.run().firstEntryId(), null, 0, T0);
        store.commit(new RunCommit.FinishRun(
                runKey, running.run().revision(), running.session().tipEntryId(),
                fence, EntryBatch.of(List.of()), done, null, null, null, List.of()));
    }

    private static SessionEntry attachmentEntry(
            String sessionId, String entryId, String parentId, long revision, StoredAttachment att) {
        ImageContent image = new ImageContent(
                Base64.getEncoder().encodeToString(att.content()), "image/png");
        UserMessage msg = new UserMessage(List.of(TextContent.of("see image"), image), T0);
        JsonObject payload = MessageCodec.toJson(msg, ignored -> att.reference());
        return new SessionEntry(entryId, sessionId, parentId, revision, EntryType.MESSAGE, payload, T0);
    }

    private static void execute(JdbcDataSource ds, String sql) throws SQLException {
        try (Connection connection = ds.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /** Thread-safe in-memory {@link AttachmentBlobStore} test double with operation tracking. */
    private static final class InMemoryBlobStore implements AttachmentBlobStore {
        private final Map<BlobId, byte[]> objects = new ConcurrentHashMap<>();
        private final List<String> writtenKeys = new CopyOnWriteArrayList<>();
        private final List<String> deletedKeys = new CopyOnWriteArrayList<>();
        private final List<SessionKey> deletedSessions = new CopyOnWriteArrayList<>();
        private int getCalls;

        @Override
        public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
            String key = sessionKey.tenantId() + "/" + sessionKey.userId() + "/"
                    + sessionKey.sessionId() + "/" + ref.attachmentId();
            objects.put(new BlobId(sessionKey, key), content.clone());
            writtenKeys.add(key);
            return key;
        }

        @Override
        public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
            getCalls++;
            byte[] found = objects.get(new BlobId(sessionKey, storageKey));
            return found == null ? Optional.empty() : Optional.of(found.clone());
        }

        @Override
        public void delete(SessionKey sessionKey, String storageKey) {
            objects.remove(new BlobId(sessionKey, storageKey));
            deletedKeys.add(storageKey);
        }

        @Override
        public void deleteSession(SessionKey sessionKey) {
            deletedSessions.add(sessionKey);
            objects.entrySet().removeIf(entry -> Objects.equals(entry.getKey().sessionKey(), sessionKey));
        }

        private void overwrite(SessionKey sessionKey, String storageKey, byte[] replacement) {
            objects.put(new BlobId(sessionKey, storageKey), replacement.clone());
        }

        private boolean contains(SessionKey sessionKey, String storageKey) {
            return objects.containsKey(new BlobId(sessionKey, storageKey));
        }

        private int objectCount() {
            return objects.size();
        }
    }

    /** Partitioned blob identity matching strict tenant isolation. */
    private record BlobId(SessionKey sessionKey, String storageKey) {
    }
}
