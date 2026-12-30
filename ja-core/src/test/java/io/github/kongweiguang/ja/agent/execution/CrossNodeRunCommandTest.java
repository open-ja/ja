/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.AgentSession;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.support.ScriptedMockProvider;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.ai.stream.ModelEventSink;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Verifies cross-node {@code steer} / {@code followUp} routing via durable run commands, queue
 * capacity validation against the store, atomic consumption during {@link RunCommit.AdvancePhase},
 * and failover recovery without duplicate delivery.
 *
 * @author kongweiguang
 */
class CrossNodeRunCommandTest {
    private static final Instant T0 = Instant.parse("2026-12-29T10:00:00Z");

    /** Node B steers and follows up a run owned by node A; node A consumes each command once in order. */
    @Test
    void crossNodeSteerAndFollowUpAreConsumedOnceInOrder() throws Exception {
        InMemoryAgentStore sharedStore = new InMemoryAgentStore();
        CountDownLatch toolEntered = new CountDownLatch(1);
        CountDownLatch releaseTool = new CountDownLatch(1);
        AgentTool stepTool = blockingStepTool(toolEntered, releaseTool);

        CopyOnWriteArrayList<CompletionRequest> requests = new CopyOnWriteArrayList<>();
        ScriptedMockProvider scripted = new ScriptedMockProvider()
                .enqueueToolCall("tc-1", "step_once", JsonObject.empty())
                .enqueueText("after-remote-steer")
                .enqueueText("after-remote-session-steer")
                .enqueueText("after-remote-followup");
        ModelProvider recordingProvider = recordingProvider(scripted, requests);
        ModelRef model = ModelRef.mock("m-cross-node-cmd");

        try (AgentRuntime runtimeA = AgentRuntime.builder()
                .model(model)
                .providerRegistry(new ProviderRegistry().register(recordingProvider))
                .tool(stepTool)
                .store(sharedStore)
                .autoRecovery(false)
                .build();
                AgentRuntime runtimeB = AgentRuntime.builder()
                        .model(model)
                        .providerRegistry(new ProviderRegistry().register(new ScriptedMockProvider()))
                        .store(sharedStore)
                        .autoRecovery(false)
                        .build()) {
            AgentSession sessionA = runtimeA.openSession();
            AgentRun<String> run = sessionA.prompt("start cross-node command test");
            try {
                assertTrue(toolEntered.await(5, TimeUnit.SECONDS), "Tool did not start");

                AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
                sessionB.steer(run.runId(), UserMessage.text("remote-steer"));
                sessionB.steer(UserMessage.text("remote-session-steer"));
                sessionB.followUp(run.runId(), UserMessage.text("remote-follow-up"));

                assertEquals(
                        2,
                        sharedStore.pollPendingCommands(run.runKey(), RunCommandKind.STEER, 10).size());
                assertEquals(
                        1,
                        sharedStore.pollPendingCommands(run.runKey(), RunCommandKind.FOLLOW_UP, 10).size());
            } finally {
                releaseTool.countDown();
            }

            AgentResult<String> result = run.result().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals(4, requests.size());
            assertTrue(containsUserText(requests.get(1), "remote-steer"));
            assertFalse(containsUserText(requests.get(1), "remote-session-steer"));
            assertFalse(containsUserText(requests.get(1), "remote-follow-up"));
            assertTrue(containsUserText(requests.get(2), "remote-session-steer"));
            assertFalse(containsUserText(requests.get(2), "remote-follow-up"));
            assertTrue(containsUserText(requests.get(3), "remote-follow-up"));
            assertTrue(sharedStore.pollPendingCommands(run.runKey(), null, 10).isEmpty());

            AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
            assertThrows(
                    SessionConflictException.class,
                    () -> sessionB.steer(run.runId(), UserMessage.text("late-remote-steer")));
            assertThrows(
                    SessionConflictException.class,
                    () -> sessionB.followUp(run.runId(), UserMessage.text("late-remote-followup")));
        } finally {
            releaseTool.countDown();
        }
    }

    /** Remote steering enforces {@link PendingQueuePolicy} against durable unconsumed commands. */
    @Test
    void crossNodeSteerCapacityLimitEnforcedAgainstDurableStore() throws Exception {
        InMemoryAgentStore sharedStore = new InMemoryAgentStore();
        PendingQueuePolicy singleItemPolicy = new PendingQueuePolicy(1, 1024L * 1024L);
        CountDownLatch toolEntered = new CountDownLatch(1);
        CountDownLatch releaseTool = new CountDownLatch(1);
        AgentTool stepTool = blockingStepTool(toolEntered, releaseTool);
        ScriptedMockProvider scripted = new ScriptedMockProvider()
                .enqueueToolCall("tc-cap", "step_once", JsonObject.empty())
                .enqueueText("after-only-steer");
        ModelRef model = ModelRef.mock("m-cross-node-cap");

        try (AgentRuntime runtimeA = AgentRuntime.builder()
                .model(model)
                .providerRegistry(new ProviderRegistry().register(scripted))
                .tool(stepTool)
                .store(sharedStore)
                .pendingQueuePolicy(singleItemPolicy)
                .autoRecovery(false)
                .build();
                AgentRuntime runtimeB = AgentRuntime.builder()
                        .model(model)
                        .providerRegistry(new ProviderRegistry().register(new ScriptedMockProvider()))
                        .store(sharedStore)
                        .pendingQueuePolicy(singleItemPolicy)
                        .autoRecovery(false)
                        .build()) {
            AgentSession sessionA = runtimeA.openSession();
            AgentRun<String> run = sessionA.prompt("start capacity test");
            try {
                assertTrue(toolEntered.await(5, TimeUnit.SECONDS), "Tool did not start");
                AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
                sessionB.steer(run.runId(), UserMessage.text("first-steer"));
                JaException rejected = assertThrows(
                        JaException.class,
                        () -> sessionB.steer(run.runId(), UserMessage.text("second-steer")));
                assertEquals(JaErrorCode.EXECUTION_REJECTED, rejected.errorCode());
            } finally {
                releaseTool.countDown();
            }

            AgentResult<String> result = run.result().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(RunState.COMPLETED, result.state());
            assertTrue(sharedStore.pollPendingCommands(run.runKey(), null, 10).isEmpty());
        } finally {
            releaseTool.countDown();
        }
    }

    /** Crash after {@code AdvancePhase} leaves the steered command consumed and delivered exactly once after failover. */
    @Test
    void failoverRecoveryConsumesPendingDurableSteerExactlyOnce() throws Exception {
        AtomicReference<Instant> nowRef = new AtomicReference<>(T0);
        Clock clock = mutableClock(nowRef);
        InMemoryAgentStore backing = new InMemoryAgentStore(clock);
        AtomicBoolean crashAfterAdvance = new AtomicBoolean(true);
        CountDownLatch crashInjected = new CountDownLatch(1);
        AgentStore crashStore = (AgentStore) Proxy.newProxyInstance(
                AgentStore.class.getClassLoader(),
                new Class<?>[] {AgentStore.class},
                (proxy, method, args) -> {
                    if ("commit".equals(method.getName())
                            && args != null
                            && args.length == 1
                            && args[0] instanceof RunCommit.AdvancePhase advance
                            && advance.targetPhase() == ExecutionPhase.CALL_MODEL
                            && !advance.checkpoint().queues().steering().isEmpty()
                            && crashAfterAdvance.compareAndSet(true, false)) {
                        try {
                            method.invoke(backing, args);
                        } catch (InvocationTargetException wrapped) {
                            throw wrapped.getCause();
                        }
                        crashInjected.countDown();
                        throw new SessionConflictException(
                                advance.runKey().sessionId(), "simulated crash on node A");
                    }
                    try {
                        return method.invoke(backing, args);
                    } catch (InvocationTargetException wrapped) {
                        throw wrapped.getCause();
                    }
                });

        CountDownLatch toolEntered = new CountDownLatch(1);
        CountDownLatch releaseTool = new CountDownLatch(1);
        AgentTool stepTool = blockingStepTool(toolEntered, releaseTool);
        CopyOnWriteArrayList<CompletionRequest> allRequests = new CopyOnWriteArrayList<>();
        ScriptedMockProvider nodeAScript = new ScriptedMockProvider()
                .enqueueToolCall("tc-fo", "step_once", JsonObject.empty())
                .enqueueText("node-a-must-not-run");
        ScriptedMockProvider nodeBScript = new ScriptedMockProvider()
                .enqueueText("recovered-on-node-b");
        ModelRef model = ModelRef.mock("m-cross-node-failover");

        try (AgentRuntime runtimeA = AgentRuntime.builder()
                .model(model)
                .providerRegistry(new ProviderRegistry().register(recordingProvider(nodeAScript, allRequests)))
                .tool(stepTool)
                .store(crashStore)
                .clock(clock)
                .executingClaimLease(Duration.ofSeconds(30))
                .autoRecovery(false)
                .build();
                AgentRuntime runtimeB = AgentRuntime.builder()
                        .model(model)
                        .providerRegistry(new ProviderRegistry().register(recordingProvider(nodeBScript, allRequests)))
                        .tool(stepTool)
                        .store(backing)
                        .clock(clock)
                        .executingClaimLease(Duration.ofSeconds(30))
                        .autoRecovery(false)
                        .build()) {
            AgentSession sessionA = runtimeA.openSession();
            AgentRun<String> run = sessionA.prompt("start failover test");
            try {
                assertTrue(toolEntered.await(5, TimeUnit.SECONDS), "Tool did not start");
                AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
                sessionB.steer(run.runId(), UserMessage.text("failover-steer"));
            } finally {
                releaseTool.countDown();
            }

            assertTrue(crashInjected.await(5, TimeUnit.SECONDS), "Simulated crash did not trigger");
            assertTrue(
                    backing.pollPendingCommands(run.runKey(), RunCommandKind.STEER, 10).isEmpty(),
                    "AdvancePhase must atomically consume the steered command");
            RunCheckpoint checkpoint = backing.findCheckpoint(run.runKey()).orElseThrow();
            assertEquals(1, checkpoint.queues().steering().size());
            assertTrue(containsUserText(checkpoint.queues().steering().getFirst(), "failover-steer"));

            AgentSession sessionB = runtimeB.findSession(run.runKey().sessionKey()).orElseThrow();
            AgentRun<?> recovered = sessionB.findRun(run.runId()).orElseThrow();
            nowRef.set(T0.plusSeconds(60));
            int claimed = runtimeB.recoverOnce();
            assertEquals(1, claimed);

            AgentResult<?> result = recovered.result().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(RunState.COMPLETED, result.state());
            long steerDeliveries = allRequests.stream()
                    .filter(req -> containsUserText(req, "failover-steer"))
                    .count();
            assertEquals(1L, steerDeliveries);
            assertTrue(backing.pollPendingCommands(run.runKey(), null, 10).isEmpty());
        } finally {
            releaseTool.countDown();
        }
    }

    /** Direct store check ensuring stale-fence {@link RunCommit.AdvancePhase} leaves commands unconsumed. */
    @Test
    void advancePhaseRollsBackCommandConsumptionOnFenceConflict() {
        Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
        InMemoryAgentStore store = new InMemoryAgentStore(clock);
        SessionKey sessionKey = new SessionKey("t-adv", "u-1", "s-adv");
        RunKey runKey = new RunKey(sessionKey, "r-adv");
        ExecutionFence activeFence = new ExecutionFence("owner-a", 1L, T0.plusSeconds(120));
        ExecutionFence staleFence = new ExecutionFence("owner-a", 0L, T0.plusSeconds(120));

        store.create(sessionKey, "adv", Map.of());
        SessionEntry entry = SessionEntry.message(
                "e-1", sessionKey.sessionId(), null, 1L, UserMessage.text("hi"), T0);
        RunProfileSnapshot profile = RunProfileSnapshot.fromProfile(
                RunProfile.defaults("p-adv", ModelRef.mock("m-adv")), "1.0", "fp-adv", sessionKey);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.ACCEPTED, ExecutionPhase.PREPARE_TURN, 0L, activeFence,
                entry.id(), null, profile, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        RunCheckpoint initialCp = new RunCheckpoint(
                runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, entry.id(), null, null,
                profile, TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        CommitResult started = store.start(new StartRunCommand(
                sessionKey, 0L, null, EntryBatch.single(entry), initialRun, initialCp,
                "op-start", "fp-start", activeFence, List.of()));

        store.enqueueCommand(new RunCommand(
                "cmd-1", runKey, RunCommandKind.STEER, "op-cmd-1",
                UserMessage.text("steer-atomic"), "node-b", null, T0, null));

        RunCheckpoint nextCp = new RunCheckpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, entry.id(), null, null,
                profile, TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        assertThrows(
                SessionConflictException.class,
                () -> store.commit(new RunCommit.AdvancePhase(
                        runKey, started.run().revision(), entry.id(), staleFence,
                        ExecutionPhase.CALL_MODEL, RunState.RUNNING, nextCp, List.of(), List.of("cmd-1"))));
        assertEquals(1, store.pollPendingCommands(runKey, RunCommandKind.STEER, 10).size());

        store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), entry.id(), activeFence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, nextCp, List.of(), List.of("cmd-1")));
        assertTrue(store.pollPendingCommands(runKey, null, 10).isEmpty());
    }

    /** Remote run-scoped steer and followUp reject runs in {@link RunState#OUTCOME_UNKNOWN}. */
    @Test
    void remoteSteerAndFollowUpRejectOutcomeUnknownRun() {
        Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
        InMemoryAgentStore store = new InMemoryAgentStore(clock);
        SessionKey sessionKey = new SessionKey("t-unk", "u-1", "s-unk");
        RunKey runKey = new RunKey(sessionKey, "r-unk");
        ExecutionFence activeFence = new ExecutionFence("owner-a", 1L, T0.plusSeconds(120));
        ModelRef model = ModelRef.mock("m-unknown");

        store.create(sessionKey, "unk", Map.of());
        SessionEntry entry = SessionEntry.message(
                "e-1", sessionKey.sessionId(), null, 1L, UserMessage.text("hi"), T0);
        RunProfileSnapshot profile = RunProfileSnapshot.fromProfile(
                RunProfile.defaults("p-unk", model), "1.0", "fp-unk", sessionKey);
        StoredRun initialRun = new StoredRun(
                runKey, RunState.ACCEPTED, ExecutionPhase.PREPARE_TURN, 0L, activeFence,
                entry.id(), null, profile, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        RunCheckpoint initialCp = new RunCheckpoint(
                runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, entry.id(), null, null,
                profile, TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        CommitResult started = store.start(new StartRunCommand(
                sessionKey, 0L, null, EntryBatch.single(entry), initialRun, initialCp,
                "op-start-unk", "fp-start-unk", activeFence, List.of()));

        RunCheckpoint runningCp = new RunCheckpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, entry.id(), null, null,
                profile, TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        CommitResult running = store.commit(new RunCommit.AdvancePhase(
                runKey, started.run().revision(), entry.id(), activeFence,
                ExecutionPhase.CALL_MODEL, RunState.RUNNING, runningCp, List.of(), List.of()));

        RunCheckpoint unknownCp = new RunCheckpoint(
                runKey, 2L, ExecutionPhase.CALL_MODEL, 0, entry.id(), null, null,
                profile, TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        store.commit(new RunCommit.AdvancePhase(
                runKey, running.run().revision(), entry.id(), activeFence,
                ExecutionPhase.CALL_MODEL, RunState.OUTCOME_UNKNOWN, unknownCp, List.of(), List.of()));

        try (AgentRuntime remoteRuntime = AgentRuntime.builder()
                .model(model)
                .providerRegistry(new ProviderRegistry().register(new ScriptedMockProvider()))
                .store(store)
                .clock(clock)
                .autoRecovery(false)
                .build()) {
            AgentSession remoteSession = remoteRuntime.findSession(sessionKey).orElseThrow();
            assertThrows(
                    SessionConflictException.class,
                    () -> remoteSession.steer(runKey.runId(), UserMessage.text("blocked-steer")));
            assertThrows(
                    SessionConflictException.class,
                    () -> remoteSession.followUp(runKey.runId(), UserMessage.text("blocked-follow-up")));
            assertTrue(store.pollPendingCommands(runKey, null, 10).isEmpty());
        }
    }

    private static AgentTool blockingStepTool(CountDownLatch entered, CountDownLatch release) {
        return new AgentTool() {
            @Override
            public ToolDefinition definition() {
                return new ToolDefinition(
                        "step_once", "Blocks until released", JsonObject.builder().put("type", "object").build());
            }

            @Override
            public ToolFlags flags() {
                return ToolFlags.builder().readOnly(true).replayPolicy(ReplayPolicy.SAFE).build();
            }

            @Override
            public CompletionStage<ToolResult> execute(
                    ToolCallContext context,
                    JsonObject arguments,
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

    private static ModelProvider recordingProvider(
            ScriptedMockProvider delegate, CopyOnWriteArrayList<CompletionRequest> sinkList) {
        return new ModelProvider() {
            @Override
            public String api() {
                return ModelApi.MOCK;
            }

            @Override
            public EventStream<AssistantMessageEvent, AssistantMessage> stream(
                    CompletionRequest request, CancellationToken cancellation, ModelEventSink sink) {
                sinkList.add(request);
                return delegate.stream(request, cancellation, sink);
            }
        };
    }

    private static Clock mutableClock(AtomicReference<Instant> ref) {
        return new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return ref.get();
            }
        };
    }

    private static boolean containsUserText(CompletionRequest request, String needle) {
        for (Message message : request.messages()) {
            if (message instanceof UserMessage user && containsUserText(user, needle)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsUserText(UserMessage message, String needle) {
        return message.content().stream()
                .filter(TextContent.class::isInstance)
                .map(TextContent.class::cast)
                .anyMatch(block -> block.text().contains(needle));
    }
}
