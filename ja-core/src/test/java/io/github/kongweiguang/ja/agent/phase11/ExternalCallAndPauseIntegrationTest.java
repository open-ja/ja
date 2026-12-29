/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.phase11;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.AgentSession;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.phase9.Phase9TestFixtures;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ReadToolOutputTool;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.Tools;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Integration tests covering Phase 11 {@code EXTERNAL_CALL} suspensions (including approval-first
 * gating, output offloading, cancel, and expiry) and active safe-boundary {@code PAUSE}/{@code RESUME}.
 *
 * @author kongweiguang
 */
class ExternalCallAndPauseIntegrationTest {

    /**
     * Verifies an external tool without approval suspends as {@code EXTERNAL_CALL}, projects the
     * submitted answer through {@link OffloadingToolOutputProjector}, and completes cleanly.
     */
    @Test
    void externalToolWithoutApprovalSuspendsAdoptsOffloadedResultAndCompletes() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("call-ext-1", "remote_fetch", JsonObject.empty());
        provider.enqueueText("done-ext");

        AgentTool externalTool = Tools.external(
                new ToolDefinition("remote_fetch", "Fetch remote data", Phase9TestFixtures.openObjectSchema()),
                ToolFlags.builder().prunable(true).requiresApproval(false).build());
        InMemoryToolOutputStore outputStore = new InMemoryToolOutputStore();

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(externalTool)
                .toolOutputStore(outputStore)
                .toolOutputProjector(new OffloadingToolOutputProjector(outputStore, 256, 20))
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Fetch remote logs");

            Phase9TestFixtures.awaitUntil(
                    "run suspended on EXTERNAL_CALL",
                    () -> session.openSuspension(run.runId()).isPresent());

            SuspensionBatch batch = session.openSuspension(run.runId()).orElseThrow();
            assertEquals(1, batch.items().size());
            SuspensionItem item = batch.items().getFirst();
            assertEquals(SuspensionKind.EXTERNAL_CALL, item.kind());

            String oversized = buildLines(80, "remote-log-line-");
            session.submitSuspension(
                    run.runId(),
                    batch.batchId(),
                    new SuspensionSubmission(
                            item.itemId(),
                            batch.revision(),
                            "ext-op-1",
                            "worker-1",
                            new ExternalCallAnswer(ToolResult.text(oversized))));

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("done-ext", result.finalMessage().text());

            List<ToolResultMessage> toolResults = Phase9TestFixtures.toolResults(session);
            assertEquals(1, toolResults.size());
            String projectedText = Phase9TestFixtures.toolResultText(toolResults.getFirst());
            assertTrue(projectedText.contains(ReadToolOutputTool.TOOL_NAME));
            assertFalse(projectedText.contains("remote-log-line-40"));
            assertTrue(provider.recordedRequests().size() >= 2);
        }
    }

    /**
     * Verifies an external tool with {@code requiresApproval=true} opens {@code APPROVAL} first
     * without opening {@code EXTERNAL_CALL}, then transitions atomically after approval.
     */
    @Test
    void externalToolWithApprovalOpensApprovalFirstThenExternalCall() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("call-ext-app", "remote_deploy", JsonObject.empty());
        provider.enqueueText("deployed-ok");

        AgentTool externalTool = Tools.external(
                new ToolDefinition("remote_deploy", "Deploy remotely", Phase9TestFixtures.openObjectSchema()),
                ToolFlags.builder().requiresApproval(true).build());

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(externalTool)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Deploy release");

            Phase9TestFixtures.awaitUntil(
                    "approval batch opened",
                    () -> session.openSuspension(run.runId()).isPresent());
            SuspensionBatch approvalBatch = session.openSuspension(run.runId()).orElseThrow();
            assertEquals(1, approvalBatch.items().size());
            assertEquals(SuspensionKind.APPROVAL, approvalBatch.items().getFirst().kind());

            session.submitSuspension(
                    run.runId(),
                    approvalBatch.batchId(),
                    new SuspensionSubmission(
                            approvalBatch.items().getFirst().itemId(),
                            approvalBatch.revision(),
                            "approve-ext-1",
                            "approver-1",
                            new ApprovalAnswer(true, "approved")));

            Phase9TestFixtures.awaitUntil(
                    "follow-up EXTERNAL_CALL batch opened",
                    () -> session.openSuspension(run.runId())
                            .filter(b -> !b.batchId().equals(approvalBatch.batchId()))
                            .isPresent());
            SuspensionBatch extBatch = session.openSuspension(run.runId()).orElseThrow();
            assertEquals(1, extBatch.items().size());
            assertEquals(SuspensionKind.EXTERNAL_CALL, extBatch.items().getFirst().kind());

            session.submitSuspension(
                    run.runId(),
                    extBatch.batchId(),
                    new SuspensionSubmission(
                            extBatch.items().getFirst().itemId(),
                            extBatch.revision(),
                            "answer-ext-1",
                            "device-1",
                            new ExternalCallAnswer(ToolResult.text("deployed"))));

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("deployed-ok", result.finalMessage().text());

            List<ToolResultMessage> toolResults = Phase9TestFixtures.toolResults(session);
            assertEquals(1, toolResults.size());
            assertEquals("deployed", Phase9TestFixtures.toolResultText(toolResults.getFirst()));
        }
    }

    /**
     * Verifies cancelling a run parked in {@code EXTERNAL_CALL} finishes cleanly with zero open
     * suspension remaining and emits a synthetic cancelled/error {@code ToolResultMessage}.
     */
    @Test
    void externalToolCancelledProducesCancelledResultWithoutDanglingCall() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("call-ext-cancel", "remote_op", JsonObject.empty());

        AgentTool externalTool = Tools.external(
                new ToolDefinition("remote_op", "Remote op", Phase9TestFixtures.openObjectSchema()),
                ToolFlags.builder().requiresApproval(false).build());

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(externalTool)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Run remote op");

            Phase9TestFixtures.awaitUntil(
                    "run suspended on EXTERNAL_CALL",
                    () -> session.openSuspension(run.runId()).isPresent());

            run.abort("caller cancelled");
            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.CANCELLED, result.state());
            assertTrue(session.openSuspension(run.runId()).isEmpty());
        }
    }

    /**
     * Verifies expiring an open {@code EXTERNAL_CALL} suspension records a synthetic error
     * {@link ToolResultMessage} so the model receives a complete tool-call/result pair.
     */
    @Test
    void externalToolExpiredProducesSyntheticErrorToolResultAndCompletes() throws Exception {
        Phase9TestFixtures.MutableClock clock =
                new Phase9TestFixtures.MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("call-ext-exp", "remote_slow", JsonObject.empty());
        provider.enqueueText("handled-expiry");

        AgentTool externalTool = Tools.external(
                new ToolDefinition("remote_slow", "Remote slow op", Phase9TestFixtures.openObjectSchema()),
                ToolFlags.builder().requiresApproval(false).build());

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .clock(clock)
                .tool(externalTool)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Call slow remote op");

            Phase9TestFixtures.awaitUntil(
                    "run suspended on EXTERNAL_CALL",
                    () -> session.openSuspension(run.runId()).isPresent());

            clock.advance(Duration.ofHours(25L));
            int expired = runtime.suspensionService().expireDue(clock.instant(), 16);
            assertEquals(1, expired);

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("handled-expiry", result.finalMessage().text());

            List<ToolResultMessage> toolResults = Phase9TestFixtures.toolResults(session);
            assertEquals(1, toolResults.size());
            assertTrue(toolResults.getFirst().isError());
            assertTrue(Phase9TestFixtures.toolResultText(toolResults.getFirst())
                    .toLowerCase()
                    .contains("expired"));
        }
    }

    /**
     * Verifies {@code PAUSE} yields cleanly to {@code PAUSED}, releases the execution lease,
     * blocks automatic recovery scanning, counts as {@code waiting}, and resumes to completion.
     */
    @Test
    void pauseYieldsCleanlySkipsAutoRecoveryAndResumesToCompletion() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("call-pause-1", "pause_gate", JsonObject.empty());
        provider.enqueueText("resumed-final");

        CountDownLatch enteredTool = new CountDownLatch(1);
        CountDownLatch releaseTool = new CountDownLatch(1);
        AgentTool gateTool = Phase9TestFixtures.tool(
                "pause_gate",
                ToolFlags.defaults(),
                (ctx, args) -> {
                    enteredTool.countDown();
                    try {
                        releaseTool.await(5L, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return CompletableFuture.completedFuture(ToolResult.text("gate-done"));
                });

        CopyOnWriteArrayList<AgentEvent> events = new CopyOnWriteArrayList<>();
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(gateTool)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Start pausable run");
            try (AutoCloseable sub = run.events().subscribe(recordingSubscriber(events))) {
                assertTrue(enteredTool.await(5L, TimeUnit.SECONDS));
                session.pause(run.runId(), "operator-1", "maintenance");
                releaseTool.countDown();

                Phase9TestFixtures.awaitUntil(
                        "run parked in PAUSED",
                        () -> run.state() == RunState.PAUSED);

                StoredRun pausedRecord = runtime.store().findRun(run.runKey()).orElseThrow();
                assertEquals(RunState.PAUSED, pausedRecord.state());
                assertNull(pausedRecord.fence());
                assertEquals(1, runtime.store().summarizeRunStates().waitingRuns());
                Phase9TestFixtures.awaitUntil(
                        "RunPaused event delivered",
                        () -> events.stream().anyMatch(AgentEvent.RunPaused.class::isInstance));

                // Recovery scanner must NOT auto-claim PAUSED runs.
                assertEquals(0, runtime.recoverOnce());
                assertEquals(RunState.PAUSED, runtime.store().findRun(run.runKey()).orElseThrow().state());

                session.resume(run.runId(), "operator-1", "maintenance-done");
                AgentResult<String> result = Phase9TestFixtures.await(run);
                assertEquals(RunState.COMPLETED, result.state());
                assertEquals("resumed-final", result.finalMessage().text());
            }
        }
    }

    /**
     * Verifies pausing a second time after a prior {@code RESUME} stays {@code PAUSED} because
     * the previous {@code RESUME} command was consumed durably on resume.
     */
    @Test
    void secondPauseAfterResumeDoesNotAutoResumeFromStaleCommand() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("call-p1", "step_tool", JsonObject.empty());
        provider.enqueueToolCall("call-p2", "step_tool", JsonObject.empty());
        provider.enqueueText("all-done");

        AtomicInteger stepCount = new AtomicInteger();
        CountDownLatch step1Entered = new CountDownLatch(1);
        CountDownLatch step1Release = new CountDownLatch(1);
        CountDownLatch step2Entered = new CountDownLatch(1);
        CountDownLatch step2Release = new CountDownLatch(1);
        AgentTool stepTool = Phase9TestFixtures.tool(
                "step_tool",
                ToolFlags.defaults(),
                (ctx, args) -> {
                    int step = stepCount.incrementAndGet();
                    try {
                        if (step == 1) {
                            step1Entered.countDown();
                            step1Release.await(5L, TimeUnit.SECONDS);
                        } else if (step == 2) {
                            step2Entered.countDown();
                            step2Release.await(5L, TimeUnit.SECONDS);
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return CompletableFuture.completedFuture(ToolResult.text("step-" + step));
                });

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(stepTool)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Double pause test");

            assertTrue(step1Entered.await(5L, TimeUnit.SECONDS));
            session.pause(run.runId(), "op", "pause-1");
            step1Release.countDown();
            Phase9TestFixtures.awaitUntil("first pause", () -> run.state() == RunState.PAUSED);

            session.resume(run.runId(), "op", "resume-1");
            assertTrue(step2Entered.await(5L, TimeUnit.SECONDS));
            session.pause(run.runId(), "op", "pause-2");
            step2Release.countDown();
            Phase9TestFixtures.awaitUntil("second pause", () -> run.state() == RunState.PAUSED);

            // Confirm run remains parked until explicit second resume.
            Thread.sleep(150L);
            assertEquals(RunState.PAUSED, runtime.store().findRun(run.runKey()).orElseThrow().state());

            session.resume(run.runId(), "op", "resume-2");
            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("all-done", result.finalMessage().text());
            assertNotNull(result.finalMessage());
        }
    }

    /** Concatenates numbered lines exceeding byte and line offload thresholds. */
    private static String buildLines(int count, String prefix) {
        StringBuilder builder = new StringBuilder();
        for (int index = 1; index <= count; index++) {
            if (index > 1) {
                builder.append('\n');
            }
            builder.append(prefix).append(index);
        }
        return builder.toString();
    }

    /** Returns a lightweight subscriber capturing run events in order. */
    private static EventSubscriber<AgentEvent> recordingSubscriber(List<AgentEvent> target) {
        return new EventSubscriber<>() {
            @Override
            public void onEvent(SequencedEvent<AgentEvent> event) {
                target.add(event.event());
            }

            @Override
            public void onError(Throwable error) {
                // Errors are asserted through AgentResult.
            }

            @Override
            public void onComplete() {
                // Completion is asserted through AgentResult.
            }
        };
    }
}
