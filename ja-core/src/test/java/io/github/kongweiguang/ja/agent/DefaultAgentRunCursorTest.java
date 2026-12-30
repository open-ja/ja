/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionTrigger;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.context.EstimateSource;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying {@link DefaultAgentRun} preserves committed {@code journalCursor} values
 * across every milestone type, maintains FIFO ordering for repeated milestones, and keys tool
 * milestones by {@code toolCallId}.
 *
 * @author kongweiguang
 */
class DefaultAgentRunCursorTest {
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final RunKey RUN_KEY = RunKey.of(new SessionKey("t1", "u1", "s-cur"), "r-cur");
    private static final RunKey CHILD_KEY =
            RunKey.of(new SessionKey("t1", "u1", "s-child"), "r-child");

    /** Preserves committed cursors for all five previously omitted milestone types. */
    @Test
    void preservesJournalCursorsForAllPreviouslyOmittedFiveMilestoneTypes() {
        List<LiveRunEvent> published = new ArrayList<>();
        DefaultAgentRun<String> run = createRun(published);

        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 10L, "context.usage_updated", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 11L, "context.compaction_ended", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 12L, "run.resumed", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 13L, "suspension.item_resolved", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 14L, "sub_run.ended", null, JsonObject.empty(), T0)));

        run.emit(new AgentEvent.ContextUsageUpdated(RUN_KEY, sampleUsage()));
        run.emit(new AgentEvent.ContextCompactionEnded(
                RUN_KEY, CompactionTrigger.THRESHOLD, CompactionOutcome.skipped("below_threshold")));
        run.emit(new AgentEvent.RunResumed(RUN_KEY, "suspension resolved", 1));
        run.emit(new AgentEvent.SuspensionItemResolved(
                RUN_KEY, "batch-1", resolvedItem("item-1", 0), 2L));
        run.emit(new AgentEvent.SubRunEnded(RUN_KEY, CHILD_KEY, RunState.COMPLETED, null));

        assertEquals(5, published.size());
        assertEquals(10L, published.get(0).journalCursor());
        assertEquals(11L, published.get(1).journalCursor());
        assertEquals(12L, published.get(2).journalCursor());
        assertEquals(13L, published.get(3).journalCursor());
        assertEquals(14L, published.get(4).journalCursor());
    }

    /** Preserves FIFO cursor ordering when multiple milestones of the same type commit together. */
    @Test
    void preservesFifoOrderWhenMultipleMilestonesOfSameTypeCommitTogether() {
        List<LiveRunEvent> published = new ArrayList<>();
        DefaultAgentRun<String> run = createRun(published);

        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 20L, "suspension.item_resolved", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 21L, "suspension.item_resolved", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 22L, "sub_run.ended", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 23L, "sub_run.ended", null, JsonObject.empty(), T0)));

        run.emit(new AgentEvent.SuspensionItemResolved(
                RUN_KEY, "batch-1", resolvedItem("item-1", 0), 2L));
        run.emit(new AgentEvent.SuspensionItemResolved(
                RUN_KEY, "batch-1", resolvedItem("item-2", 1), 3L));
        run.emit(new AgentEvent.SubRunEnded(RUN_KEY, CHILD_KEY, RunState.COMPLETED, null));
        run.emit(new AgentEvent.SubRunEnded(RUN_KEY, CHILD_KEY, RunState.CANCELLED, "CANCELLED"));
        run.emit(new AgentEvent.SubRunEnded(RUN_KEY, CHILD_KEY, RunState.COMPLETED, null));

        assertEquals(5, published.size());
        assertEquals(20L, published.get(0).journalCursor());
        assertEquals(21L, published.get(1).journalCursor());
        assertEquals(22L, published.get(2).journalCursor());
        assertEquals(23L, published.get(3).journalCursor());
        assertNull(published.get(4).journalCursor());
    }

    /** Keys parallel tool milestones by {@code toolCallId} so out-of-order emits attach exact cursors. */
    @Test
    void keysToolMilestonesByToolCallIdForOutOfOrderParallelCompletion() {
        List<LiveRunEvent> published = new ArrayList<>();
        DefaultAgentRun<String> run = createRun(published);

        run.onCommittedEvents(List.of(
                new JournalEvent(
                        RUN_KEY,
                        30L,
                        "tool.execution_end",
                        null,
                        JsonObject.builder().put("toolCallId", "tc-1").build(),
                        T0),
                new JournalEvent(
                        RUN_KEY,
                        31L,
                        "tool.execution_end",
                        null,
                        JsonObject.builder().put("toolCallId", "tc-2").build(),
                        T0),
                new JournalEvent(
                        RUN_KEY,
                        32L,
                        "tool.outcome_unknown",
                        null,
                        JsonObject.builder().put("toolCallId", "tc-3").build(),
                        T0),
                new JournalEvent(
                        RUN_KEY,
                        33L,
                        "tool.outcome_unknown",
                        null,
                        JsonObject.builder().put("toolCallId", "tc-4").build(),
                        T0),
                new JournalEvent(
                        RUN_KEY,
                        34L,
                        "tool.outcome_resolved",
                        null,
                        JsonObject.builder().put("toolCallId", "tc-3").build(),
                        T0)));

        // Emit in reverse toolCallId order to confirm exact key matching rather than FIFO fallback.
        run.emit(new AgentEvent.ToolExecutionEnd(RUN_KEY, "tc-2", "t", "ek-2", ToolResult.text("b")));
        run.emit(new AgentEvent.ToolExecutionEnd(RUN_KEY, "tc-1", "t", "ek-1", ToolResult.text("a")));
        run.emit(new AgentEvent.ToolOutcomeUnknown(RUN_KEY, "b1", 1, "tc-4", "t", "ek-4", "timeout"));
        run.emit(new AgentEvent.ToolOutcomeUnknown(RUN_KEY, "b1", 0, "tc-3", "t", "ek-3", "timeout"));
        run.emit(new AgentEvent.ToolOutcomeResolved(
                RUN_KEY, "b1", 0, "tc-3", OutcomeDisposition.CONFIRM_SUCCEEDED, "ops", "verified"));

        assertEquals(5, published.size());
        assertEquals(31L, published.get(0).journalCursor());
        assertEquals(30L, published.get(1).journalCursor());
        assertEquals(33L, published.get(2).journalCursor());
        assertEquals(32L, published.get(3).journalCursor());
        assertEquals(34L, published.get(4).journalCursor());
    }

    /** Explicit cursor emission removes only the matching queued entry without dropping siblings. */
    @Test
    void explicitCursorClearsOnlyMatchingQueuedCursorAndPreservesSiblings() {
        List<LiveRunEvent> published = new ArrayList<>();
        DefaultAgentRun<String> run = createRun(published);

        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 40L, "run.resumed", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 41L, "run.resumed", null, JsonObject.empty(), T0)));

        run.emit(new AgentEvent.RunResumed(RUN_KEY, "explicit", 1), 40L);
        run.emit(new AgentEvent.RunResumed(RUN_KEY, "queued-sibling", 2));
        run.emit(new AgentEvent.RunResumed(RUN_KEY, "exhausted", 3));

        assertEquals(3, published.size());
        assertEquals(40L, published.get(0).journalCursor());
        assertEquals(41L, published.get(1).journalCursor());
        assertNull(published.get(2).journalCursor());
    }

    /** Terminal completion attaches the committed {@code run.completed} cursor onto the live frame. */
    @Test
    void terminalCompletionAttachesCommittedTerminalCursor() {
        List<LiveRunEvent> published = new ArrayList<>();
        DefaultAgentRun<String> run = createRun(published);

        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 50L, "run.completed", null, JsonObject.empty(), T0)));

        AgentResult<String> result = new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                null,
                "done",
                Usage.ZERO,
                RunAccounting.ZERO,
                1,
                Duration.ZERO,
                null,
                null);
        run.complete(result);

        assertEquals(1, published.size());
        assertEquals(50L, published.get(0).journalCursor());
        assertEquals(0, run.pendingCommittedCursorCount());
    }

    /**
     * Verifies journal-only audit milestones ({@code tool.batch_prepared} and
     * {@code tool.batch_committed}) never leak into {@code pendingCommittedCursors}, explicit
     * non-matching cursors never blindly discard older queued entries, and terminal completion or
     * observation failure clears any residual unconsumed cursors.
     */
    @Test
    void skipsJournalOnlyMilestonesPreservesUnmatchedOlderCursorsAndClearsOnTermination() {
        List<LiveRunEvent> published = new ArrayList<>();
        DefaultAgentRun<String> run = createRun(published);

        // Journal-only audit milestones have no AgentEvent and must never be queued.
        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 60L, "tool.batch_prepared", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 61L, "tool.batch_committed", null, JsonObject.empty(), T0)));
        assertEquals(0, run.pendingCommittedCursorCount());

        // An explicit non-matching cursor must NOT blindly pollFirst() an unrelated older cursor.
        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 70L, "run.resumed", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 71L, "run.resumed", null, JsonObject.empty(), T0)));
        run.emit(new AgentEvent.RunResumed(RUN_KEY, "explicit-unrelated", 1), 99L);
        assertEquals(2, run.pendingCommittedCursorCount());
        run.emit(new AgentEvent.RunResumed(RUN_KEY, "first-queued", 2));
        run.emit(new AgentEvent.RunResumed(RUN_KEY, "second-queued", 3));
        assertEquals(99L, published.get(0).journalCursor());
        assertEquals(70L, published.get(1).journalCursor());
        assertEquals(71L, published.get(2).journalCursor());
        assertEquals(0, run.pendingCommittedCursorCount());

        // Residual unconsumed cursors are cleared when complete() or failObservation() finishes.
        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 80L, "context.usage_updated", null, JsonObject.empty(), T0),
                new JournalEvent(RUN_KEY, 81L, "run.completed", null, JsonObject.empty(), T0)));
        assertEquals(2, run.pendingCommittedCursorCount());
        run.complete(new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                null,
                "ok",
                Usage.ZERO,
                RunAccounting.ZERO,
                1,
                Duration.ZERO,
                null,
                null));
        assertEquals(0, run.pendingCommittedCursorCount());

        // Late commits after terminal state are ignored; observation failure also clears residuals.
        run.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 82L, "context.usage_updated", null, JsonObject.empty(), T0)));
        assertEquals(0, run.pendingCommittedCursorCount());

        DefaultAgentRun<String> failedRun = createRun(new ArrayList<>());
        failedRun.onCommittedEvents(List.of(
                new JournalEvent(RUN_KEY, 90L, "context.usage_updated", null, JsonObject.empty(), T0)));
        assertEquals(1, failedRun.pendingCommittedCursorCount());
        failedRun.failObservation(JaException.internalError("lost observation", null));
        assertEquals(0, failedRun.pendingCommittedCursorCount());
    }

    private static DefaultAgentRun<String> createRun(List<LiveRunEvent> published) {
        LiveEventChannel channel = new LiveEventChannel() {
            @Override
            public void publish(RunKey key, LiveRunEvent event) {
                published.add(event);
            }

            @Override
            public AutoCloseable subscribe(RunKey key, EventSubscriber<LiveRunEvent> subscriber) {
                return () -> {
                    // No-op subscription handle for unit test channel.
                };
            }
        };
        return new DefaultAgentRun<>(
                RUN_KEY,
                RunState.RUNNING,
                channel,
                7L,
                Clock.fixed(T0, ZoneOffset.UTC),
                null,
                null,
                ToolCatalog::new,
                "",
                List::of,
                null,
                null,
                null,
                null,
                ignored -> List.of(),
                ignored -> List.of(),
                null,
                null,
                null,
                List.of());
    }

    private static ContextUsage sampleUsage() {
        return new ContextUsage(
                10L,
                20L,
                0L,
                30L,
                0L,
                0L,
                60L,
                60L,
                1000L,
                800L,
                400L,
                2000L,
                200L,
                EstimateSource.HEURISTIC,
                null,
                0L);
    }

    private static SuspensionItem resolvedItem(String itemId, int ordinal) {
        return new SuspensionItem(
                itemId,
                ordinal,
                null,
                new InputRequest("Confirm", "Confirm value", JsonObject.empty()),
                null,
                ItemState.ANSWERED,
                null,
                "alice",
                "op-" + itemId,
                T0);
    }
}
