/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.phase11;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.AgentSession;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.phase9.Phase9TestFixtures;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.subrun.ChildRunHandle;
import io.github.kongweiguang.ja.agent.subrun.ChildRunRequest;
import io.github.kongweiguang.ja.agent.subrun.ChildRunResult;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Integration tests verifying {@code SubRunPolicy.forwardChildLiveEvents} and
 * {@code SubRunEventRelay} transient live-channel forwarding without parent journal bloat.
 *
 * @author kongweiguang
 */
class SubRunEventRelayIntegrationTest {

    /**
     * Verifies enabled forwarding delivers child progress wrapped in {@code SubRunEventForwarded}
     * ({@code isMilestone() == false}) to both the parent's live channel and
     * {@link AgentMiddleware#observeRun(RunKey)} observers while keeping the parent DB journal free
     * of forwarded events.
     */
    @Test
    void forwardsChildLiveEventsWithoutBloatingParentJournal() throws Exception {
        SubRunPolicy policy = new SubRunPolicy(2, 4, false, Set.of(), true);
        RelayCapture capture = runParentChildScenario(policy);
        List<AgentEvent.SubRunEventForwarded> forwarded = capture.liveChannel();

        assertFalse(forwarded.isEmpty());
        for (AgentEvent.SubRunEventForwarded event : forwarded) {
            assertFalse(event.isMilestone());
        }
        assertTrue(forwarded.stream().anyMatch(e -> "message.delta".equals(e.childEventType())));
        assertTrue(forwarded.stream().anyMatch(e -> "tool.execution_start".equals(e.childEventType())));
        assertTrue(forwarded.stream().anyMatch(e -> "tool.execution_end".equals(e.childEventType())));
        assertTrue(forwarded.stream().anyMatch(e -> "run.completed".equals(e.childEventType())));
        assertFalse(capture.middlewareObserved().isEmpty());
        assertTrue(capture.middlewareObserved().stream()
                .anyMatch(e -> "run.completed".equals(e.childEventType())));
    }

    /** Verifies disabling forwarding suppresses all {@code SubRunEventForwarded} live envelopes. */
    @Test
    void disabledForwardingEmitsNoSubRunEventForwarded() throws Exception {
        SubRunPolicy policy = new SubRunPolicy(2, 4, false, Set.of(), false);
        RelayCapture capture = runParentChildScenario(policy);

        assertTrue(capture.liveChannel().isEmpty());
        assertTrue(capture.middlewareObserved().isEmpty());
    }

    /** Captured forwarded envelopes observed via live channel and parent middleware observers. */
    private record RelayCapture(
            List<AgentEvent.SubRunEventForwarded> liveChannel,
            List<AgentEvent.SubRunEventForwarded> middlewareObserved) {
    }

    /** Executes one parent-child pair and returns all forwarded live envelopes seen by parent. */
    private static RelayCapture runParentChildScenario(SubRunPolicy policy)
            throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        provider.enqueueToolCall("parent-hold", "parent_hold", JsonObject.empty());
        provider.enqueueToolCall("child-tool", "child_ping", JsonObject.empty());
        provider.enqueueText("child-", "done");
        provider.enqueueText("parent-done");

        CountDownLatch parentInTool = new CountDownLatch(1);
        CountDownLatch releaseParentTool = new CountDownLatch(1);
        AgentTool parentHold = Phase9TestFixtures.tool(
                "parent_hold",
                ToolFlags.defaults(),
                (ctx, args) -> {
                    parentInTool.countDown();
                    try {
                        releaseParentTool.await(5L, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return CompletableFuture.completedFuture(ToolResult.text("parent-unblocked"));
                });
        AgentTool childPing = Phase9TestFixtures.tool(
                "child_ping",
                ToolFlags.defaults(),
                (ctx, args) -> CompletableFuture.completedFuture(ToolResult.text("pong")));

        CopyOnWriteArrayList<AgentEvent.SubRunEventForwarded> forwarded = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<AgentEvent.SubRunEventForwarded> observed = new CopyOnWriteArrayList<>();
        AgentMiddleware observerMiddleware = new AgentMiddleware() {
            @Override
            public Optional<EventSubscriber<AgentEvent>> observeRun(RunKey runKey) {
                return Optional.of(sequenced -> {
                    if (sequenced != null
                            && sequenced.event() instanceof AgentEvent.SubRunEventForwarded fwd) {
                        observed.add(fwd);
                    }
                });
            }
        };
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .subRunPolicy(policy)
                .middleware(observerMiddleware)
                .tool(parentHold)
                .tool(childPing)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> parentRun = session.prompt("Start parent run");
            assertTrue(parentInTool.await(5L, TimeUnit.SECONDS));

            try (AutoCloseable sub = runtime.liveEventChannel().subscribe(
                    parentRun.runKey(),
                    new EventSubscriber<>() {
                        @Override
                        public void onEvent(SequencedEvent<LiveRunEvent> envelope) {
                            if (envelope.event().event() instanceof AgentEvent.SubRunEventForwarded fwd) {
                                forwarded.add(fwd);
                            }
                        }

                        @Override
                        public void onError(Throwable error) {
                            // No-op in test listener.
                        }

                        @Override
                        public void onComplete() {
                            // No-op in test listener.
                        }
                    })) {
                ChildRunHandle<String> child = session.spawnChild(
                        parentRun.runId(), ChildRunRequest.of("Execute child ping"));
                ChildRunResult<String> childResult = child.result()
                        .toCompletableFuture()
                        .get(10L, TimeUnit.SECONDS);
                assertEquals(RunState.COMPLETED, childResult.terminalState());

                releaseParentTool.countDown();
                AgentResult<String> parentResult = Phase9TestFixtures.await(parentRun);
                assertEquals(RunState.COMPLETED, parentResult.state());

                List<JournalEvent> journalEvents = runtime.store()
                        .readAfter(parentRun.runKey(), 0L, 1_000);
                assertTrue(journalEvents.stream()
                        .noneMatch(e -> "sub_run.event_forwarded".equals(e.eventType())));
            }
        }
        return new RelayCapture(forwarded, observed);
    }
}
