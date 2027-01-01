/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.AgentSession;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.memory.SessionStoreJson;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.provider.MockModelProvider;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.ai.stream.ModelEventSink;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

/**
 * H2-backed integration tests verifying cross-node {@code steer} / {@code followUp} routing and
 * atomic {@code consumed_at_ms} updates during {@link RunCommit.AdvancePhase}.
 *
 * @author kongweiguang
 */
class JdbcCrossNodeRunCommandTest {
    private static final Instant T0 = Instant.parse("2026-12-29T10:00:00Z");

    /** Two runtimes sharing one H2 store exchange {@code steer} and {@code followUp} with single consumption. */
    @Test
    void dualRuntimeSharesH2StoreForCrossNodeSteerAndFollowUp() throws Exception {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        JdbcAgentStore storeA = new JdbcAgentStore(ds);
        JdbcAgentStore storeB = new JdbcAgentStore(ds);

        CountDownLatch toolEntered = new CountDownLatch(1);
        CountDownLatch releaseTool = new CountDownLatch(1);
        AgentTool stepTool = blockingStepTool(toolEntered, releaseTool);
        RecordingProvider providerA = new RecordingProvider()
                .enqueueToolCall("tc-jdbc-1", "step_once", JsonMaps.empty())
                .enqueueText("after-jdbc-steer")
                .enqueueText("after-jdbc-followup");
        ModelRef model = ModelRef.mock("m-jdbc-cross-node");

        try (AgentRuntime runtimeA = AgentRuntime.builder()
                .model(model)
                .providerRegistry(new ProviderRegistry().register(providerA))
                .tool(stepTool)
                .store(storeA)
                .autoRecovery(false)
                .build();
                AgentRuntime runtimeB = AgentRuntime.builder()
                        .model(model)
                        .providerRegistry(new ProviderRegistry().register(new RecordingProvider()))
                        .store(storeB)
                        .autoRecovery(false)
                        .build()) {
            AgentSession sessionA = runtimeA.openSession();
            AgentRun<String> run = sessionA.prompt("start jdbc cross-node test");
            try {
                assertTrue(toolEntered.await(5, TimeUnit.SECONDS), "Tool did not start");

                AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
                sessionB.steer(run.runId(), UserMessage.text("jdbc-remote-steer"));
                sessionB.followUp(run.runId(), UserMessage.text("jdbc-remote-followup"));

                assertEquals(2, countCommandsByConsumedState(ds, run.runId(), false));
                assertEquals(0, countCommandsByConsumedState(ds, run.runId(), true));
            } finally {
                releaseTool.countDown();
            }

            AgentResult<String> result = run.result().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(RunState.COMPLETED, result.state());
            List<CompletionRequest> requests = providerA.requests();
            assertEquals(3, requests.size());
            assertTrue(containsUserText(requests.get(1), "jdbc-remote-steer"));
            assertFalse(containsUserText(requests.get(1), "jdbc-remote-followup"));
            assertTrue(containsUserText(requests.get(2), "jdbc-remote-followup"));

            assertTrue(storeA.pollPendingCommands(run.runKey(), null, 10).isEmpty());
            assertEquals(0, countCommandsByConsumedState(ds, run.runId(), false));
            assertEquals(2, countCommandsByConsumedState(ds, run.runId(), true));

            AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
            assertThrows(
                    SessionConflictException.class,
                    () -> sessionB.steer(run.runId(), UserMessage.text("late-jdbc-steer")));
        } finally {
            releaseTool.countDown();
        }
    }

    /** {@link RunCommit.AdvancePhase} atomically stamps {@code consumed_at_ms} and rolls back on conflict. */
    @Test
    void advancePhaseAtomicallyStampsConsumedAtMsAndRollsBackOnConflict() throws Exception {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        JdbcAgentStore store = new JdbcAgentStore(
                ds, new JacksonJsonCodec(), Clock.fixed(T0, ZoneOffset.UTC));
        SessionKey sessionKey = new SessionKey("t-jdbc-cmd", "u-1", "s-jdbc-cmd");
        store.create(sessionKey, "jdbc-cmd", Map.of());
        RunKey runKey = new RunKey(sessionKey, "r-jdbc-cmd");
        ExecutionFence activeFence = new ExecutionFence("owner-a", 1L, T0.plusSeconds(120));
        ExecutionFence staleFence = new ExecutionFence("owner-a", 0L, T0.plusSeconds(120));

        CommitResult started = store.start(JdbcV1TestFixtures.startCommand(
                sessionKey, 0L, null, runKey.runId(), "op-start", "fp-start", activeFence, T0));
        store.enqueueCommand(new RunCommand(
                "cmd-jdbc-1", runKey, RunCommandKind.STEER, "op-cmd-jdbc-1",
                UserMessage.text("jdbc-atomic-steer"), "node-b", null, T0, null));

        RunCheckpoint nextCp = JdbcV1TestFixtures.checkpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, started.session().tipEntryId(), null, null);
        assertThrows(
                SessionConflictException.class,
                () -> store.commit(new RunCommit.AdvancePhase(
                        runKey, started.run().revision(), started.session().tipEntryId(), staleFence,
                        ExecutionPhase.CALL_MODEL, RunState.RUNNING, nextCp, List.of(), List.of("cmd-jdbc-1"))));
        assertNull(readConsumedAtMs(ds, "cmd-jdbc-1"));

        CommitResult committed = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), started.session().tipEntryId(), activeFence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, nextCp, List.of(), List.of("cmd-jdbc-1")));
        Long consumedAtMs = readConsumedAtMs(ds, "cmd-jdbc-1");
        assertNotNull(consumedAtMs);
        assertEquals(committed.run().updatedAt().toEpochMilli(), consumedAtMs);
        assertTrue(store.pollPendingCommands(runKey, null, 10).isEmpty());
    }

    /** Rejects STEER/FOLLOW_UP on invalid states without leaving orphan rows and blocks premature COMPLETED. */
    @Test
    void rejectsInvalidCommandsWithoutOrphansAndBlocksCompleteWithPendingInput() throws Exception {
        JdbcDataSource ds = JdbcTestSupport.dataSource("");
        JdbcAgentSchema.install(ds);
        JdbcAgentStore store = new JdbcAgentStore(
                ds, new JacksonJsonCodec(), Clock.fixed(T0, ZoneOffset.UTC));
        ExecutionFence fence = new ExecutionFence("owner-a", 1L, T0.plusSeconds(120));

        // 1. FinishRun(COMPLETED) rejects while pending STEER/FOLLOW_UP exists.
        SessionKey pendingKey = new SessionKey("t-guard", "u-1", "s-pending");
        store.create(pendingKey, "pending-guard", Map.of());
        RunKey pendingRunKey = new RunKey(pendingKey, "r-pending");
        CommitResult pendingStarted = store.start(JdbcV1TestFixtures.startCommand(
                pendingKey, 0L, null, pendingRunKey.runId(), "op-p0", "fp-p0", fence, T0));
        RunCheckpoint cpRunning = JdbcV1TestFixtures.checkpoint(
                pendingRunKey, 1L, ExecutionPhase.CALL_MODEL, 0, pendingStarted.session().tipEntryId(), null, null);
        CommitResult running = store.commit(new RunCommit.AdvancePhase(
                pendingRunKey, pendingStarted.run().revision(), pendingStarted.session().tipEntryId(), fence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpRunning, List.of(), List.of()));
        store.enqueueCommand(new RunCommand(
                "cmd-p-1", pendingRunKey, RunCommandKind.STEER, "op-cmd-p-1",
                UserMessage.text("pending-steer"), "node-b", null, T0, null));
        StoredRun doneReq = JdbcV1TestFixtures.run(
                pendingRunKey, RunState.COMPLETED, ExecutionPhase.FINALIZE_RUN,
                running.run().revision(), null, running.run().firstEntryId(), null, 0, T0);
        SessionConflictException finishConflict = assertThrows(
                SessionConflictException.class,
                () -> store.commit(new RunCommit.FinishRun(
                        pendingRunKey, running.run().revision(), running.session().tipEntryId(),
                        fence, EntryBatch.of(List.of()), doneReq, null, null, null, List.of())));
        assertTrue(finishConflict.getMessage().startsWith(
                "Cannot complete run while pending STEER/FOLLOW_UP commands exist: "));
        assertEquals(RunState.RUNNING, store.findRun(pendingRunKey).orElseThrow().state());

        // 2. After marking command consumed, COMPLETED succeeds; subsequent commands leave no orphan rows.
        store.markCommandsConsumed(pendingRunKey, fence, List.of("cmd-p-1"), T0.plusSeconds(1));
        store.commit(new RunCommit.FinishRun(
                pendingRunKey, running.run().revision(), running.session().tipEntryId(),
                fence, EntryBatch.of(List.of()), doneReq, null, null, null, List.of()));
        assertThrows(
                SessionConflictException.class,
                () -> store.enqueueCommand(new RunCommand(
                        "cmd-orphan-term", pendingRunKey, RunCommandKind.STEER, "op-orphan-term",
                        UserMessage.text("late"), "node-b", null, T0, null)));
        assertEquals(0, countCommandsByConsumedState(ds, pendingRunKey.runId(), false));
        assertEquals(1, countCommandsByConsumedState(ds, pendingRunKey.runId(), true));

        // 3. Cancel-requested run rejects STEER/FOLLOW_UP without inserting orphan rows.
        SessionKey cancelKey = new SessionKey("t-guard", "u-1", "s-cancel");
        store.create(cancelKey, "cancel-guard", Map.of());
        RunKey cancelRunKey = new RunKey(cancelKey, "r-cancel");
        CommitResult cStarted = store.start(JdbcV1TestFixtures.startCommand(
                cancelKey, 0L, null, cancelRunKey.runId(), "op-c0", "fp-c0", fence, T0));
        RunCheckpoint cpCancel = JdbcV1TestFixtures.checkpoint(
                cancelRunKey, 1L, ExecutionPhase.CALL_MODEL, 0, cStarted.session().tipEntryId(), null, null);
        store.commit(new RunCommit.AdvancePhase(
                cancelRunKey, cStarted.run().revision(), cStarted.session().tipEntryId(), fence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, cpCancel, List.of(), List.of()));
        store.requestCancel(new CancelRequest(cancelRunKey, "op-req-c", "ops", "stop"));
        assertThrows(
                SessionConflictException.class,
                () -> store.enqueueCommand(new RunCommand(
                        "cmd-orphan-cancel", cancelRunKey, RunCommandKind.FOLLOW_UP, "op-orphan-cancel",
                        UserMessage.text("too-late"), "node-b", null, T0, null)));
        assertEquals(0, countCommandsByConsumedState(ds, cancelRunKey.runId(), false));
    }

    private static int countCommandsByConsumedState(DataSource ds, String runId, boolean consumed)
            throws SQLException {
        List<RunCommand> commands = readCommandsForRun(ds, runId);
        int count = 0;
        for (RunCommand command : commands) {
            boolean isConsumed = command.consumedAt() != null;
            if (isConsumed == consumed) {
                count++;
            }
        }
        return count;
    }

    private static Long readConsumedAtMs(DataSource ds, String commandId) throws SQLException {
        for (RunCommand command : readAllCommands(ds)) {
            if (commandId.equals(command.commandId())) {
                return command.consumedAt() == null ? null : command.consumedAt().toEpochMilli();
            }
        }
        assertTrue(false, "Missing command in WAL: " + commandId);
        return null;
    }

    private static List<RunCommand> readCommandsForRun(DataSource ds, String runId)
            throws SQLException {
        List<RunCommand> matching = new ArrayList<>();
        for (RunCommand command : readAllCommands(ds)) {
            if (runId.equals(command.runKey().runId())) {
                matching.add(command);
            }
        }
        return matching;
    }

    private static List<RunCommand> readAllCommands(DataSource ds) throws SQLException {
        List<RunCommand> commands = new ArrayList<>();
        Map<String, Instant> consumedAtById = new HashMap<>();
        String walSql = "SELECT line_json FROM ja_session_wal ORDER BY tenant_id, user_id, session_id, seq ASC";
        try (Connection connection = ds.getConnection();
                PreparedStatement stmt = connection.prepareStatement(walSql);
                ResultSet rows = stmt.executeQuery()) {
            while (rows.next()) {
                Map<String, Object> json = SessionStoreJson.parseLine(JdbcValues.readLargeText(rows, "line_json"));
                String kind = SessionStoreJson.requiredString(json, "kind");
                if ("state-checkpoint".equals(kind)) {
                    // Automatic physical WAL compaction replaces earlier rows with one canonical snapshot.
                    commands.clear();
                    consumedAtById.clear();
                    Object rawCommands = json.get("commands");
                    if (rawCommands instanceof List<?> list) {
                        for (Object item : list) {
                            if (item instanceof Map<?, ?> map) {
                                @SuppressWarnings("unchecked")
                                Map<String, Object> cmdMap = (Map<String, Object>) map;
                                RunCommand cmd = SessionStoreJson.decodeRunCommand(cmdMap);
                                commands.add(cmd);
                                if (cmd.consumedAt() != null) {
                                    consumedAtById.put(cmd.commandId(), cmd.consumedAt());
                                }
                            }
                        }
                    }
                } else if ("run-command".equals(kind)) {
                    commands.add(SessionStoreJson.decodeRunCommand(json));
                } else if ("run-command-consumed".equals(kind)) {
                    Instant at = Instant.ofEpochMilli(SessionStoreJson.requiredLong(json, "consumedAtMs"));
                    for (String id : SessionStoreJson.requiredStringList(json, "commandIds")) {
                        consumedAtById.put(id, at);
                    }
                } else if ("run-commit".equals(kind)) {
                    List<String> ids = SessionStoreJson.optionalStringList(json, "consumedCommandIds");
                    if (!ids.isEmpty()) {
                        Instant at = Instant.ofEpochMilli(SessionStoreJson.requiredLong(json, "consumedAtMs"));
                        for (String id : ids) {
                            consumedAtById.put(id, at);
                        }
                    }
                }
            }
        }
        List<RunCommand> resolved = new ArrayList<>(commands.size());
        for (RunCommand cmd : commands) {
            Instant consumedAt = consumedAtById.get(cmd.commandId());
            resolved.add(consumedAt == null
                    ? cmd
                    : new RunCommand(
                            cmd.commandId(), cmd.runKey(), cmd.kind(), cmd.operationKey(),
                            cmd.payload(), cmd.actor(), cmd.reason(), cmd.createdAt(), consumedAt));
        }
        return resolved;
    }

    private static AgentTool blockingStepTool(CountDownLatch entered, CountDownLatch release) {
        return new AgentTool() {
            @Override
            public ToolDefinition definition() {
                return new ToolDefinition(
                        "step_once", "Blocks until released", JsonMaps.builder().put("type", "object").build());
            }

            @Override
            public ToolFlags flags() {
                return ToolFlags.builder().readOnly(true).replayPolicy(ReplayPolicy.SAFE).build();
            }

            @Override
            public CompletionStage<ToolResult> execute(
                    ToolCallContext context,
                    Map<String, Object> arguments,
                    CancellationToken cancellation,
                    ToolUpdateSink updates) {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        return CompletableFuture.failedFuture(new AssertionError("Timed out releasing tool"));
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return CompletableFuture.failedFuture(interrupted);
                }
                return CompletableFuture.completedFuture(ToolResult.text("step done"));
            }
        };
    }

    private static boolean containsUserText(CompletionRequest request, String needle) {
        for (Message message : request.messages()) {
            if (message instanceof UserMessage user
                    && user.content().stream()
                            .filter(TextContent.class::isInstance)
                            .map(TextContent.class::cast)
                            .anyMatch(block -> block.text().contains(needle))) {
                return true;
            }
        }
        return false;
    }

    /** Minimal request-recording provider wrapping {@link MockModelProvider}. */
    private static final class RecordingProvider implements ModelProvider {
        private final Queue<MockModelProvider> scripts = new ConcurrentLinkedQueue<>();
        private final List<CompletionRequest> requests = new CopyOnWriteArrayList<>();

        RecordingProvider enqueueText(String text) {
            scripts.add(new MockModelProvider().enqueueText(text));
            return this;
        }

        RecordingProvider enqueueToolCall(String id, String name, Map<String, Object> arguments) {
            scripts.add(new MockModelProvider().enqueueToolCall(id, name, arguments));
            return this;
        }

        List<CompletionRequest> requests() {
            return List.copyOf(requests);
        }

        @Override
        public String api() {
            return ModelApi.MOCK;
        }

        @Override
        public EventStream<AssistantMessageEvent, AssistantMessage> stream(
                CompletionRequest request, CancellationToken cancellation, ModelEventSink sink) {
            requests.add(request);
            MockModelProvider next = scripts.poll();
            if (next == null) {
                return new MockModelProvider().stream(request, cancellation, sink);
            }
            return next.stream(request, cancellation, sink);
        }
    }
}
