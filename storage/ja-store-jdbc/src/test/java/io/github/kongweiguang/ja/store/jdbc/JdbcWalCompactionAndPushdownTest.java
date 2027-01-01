/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

/**
 * Verifies automatic physical WAL compaction bounds {@code ja_session_wal} row growth during
 * repeated {@code renew()} heartbeats while preserving full session state, operations, and journals.
 *
 * @author kongweiguang
 */
class JdbcWalCompactionAndPushdownTest {
    private static final Instant T0 = Instant.parse("2026-12-01T00:00:00Z");

    /** 100 lease renewals fold WAL rows cleanly and keep find/list/replay exact. */
    @Test
    void repeatedRenewHeartbeatsCompactWalRowsAndPreserveState() throws Exception {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        JdbcAgentStore store = new JdbcAgentStore(
                ds, new JacksonJsonCodec(), Clock.fixed(T0, ZoneOffset.UTC));
        SessionKey key = new SessionKey("t-compact", "u-1", "s-compact");
        store.create(key, "Compaction Test", Map.of("env", "prod"));
        RunKey runKey = new RunKey(key, "r-compact");
        ExecutionFence fence = new ExecutionFence("owner-a", 1L, T0.plusSeconds(60));
        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                key, 0L, null, runKey.runId(), "op-start", "fp-start", fence, T0));

        for (int i = 1; i <= 100; i++) {
            var renewed = store.renew(runKey, fence, T0.plusSeconds(60L + i));
            assertTrue(renewed.isOwned());
            fence = renewed.fence();
        }

        long walCount = countWalRows(ds, key);
        assertTrue(walCount < 64L, "Expected automatic WAL compaction to bound rows < 64, got " + walCount);

        var found = store.find(key).orElseThrow();
        assertEquals("Compaction Test", found.title());
        assertEquals("prod", found.metadata().get("env"));
        assertEquals(started.session().version(), found.version());
        assertEquals(started.session().tipEntryId(), found.tipEntryId());
        assertEquals(runKey.runId(), found.activeRunId());
        assertEquals(1, store.listSessions("t-compact", "u-1", 10, 0).size());
        assertTrue(store.findOperation(key, "op-start").isPresent());
        assertEquals(T0.plusSeconds(160L), store.findRun(runKey).orElseThrow().fence().leaseUntil());
        assertFalse(store.readActive(key).activeEntries().isEmpty());
    }

    private static long countWalRows(JdbcDataSource ds, SessionKey key) throws Exception {
        try (Connection connection = ds.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT COUNT(*) FROM ja_session_wal WHERE tenant_id = '" + key.tenantId()
                                + "' AND user_id = '" + key.userId()
                                + "' AND session_id = '" + key.sessionId() + "'")) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }
}
