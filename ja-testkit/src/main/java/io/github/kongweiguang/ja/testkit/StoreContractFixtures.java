/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.testkit;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Assertions;

/**
 * Shared fixture builders, commit helpers, and pagination utilities reused by
 * {@link StoreContract}, {@link ExternalSuspensionStoreContract}, and
 * {@link RunCommandStoreContract}.
 *
 * @author kongweiguang
 */
final class StoreContractFixtures {
    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    static final String SYSTEM_EXPIRY_ACTOR = "system:expiry";
    static final ModelRef TEST_MODEL = ModelRef.mock("contract-model");

    private StoreContractFixtures() {
    }

    static ExecutionFence liveFence(String ownerId, long generation, long plusSeconds) {
        return new ExecutionFence(ownerId, generation, Instant.now().plusSeconds(plusSeconds));
    }

    static SessionEntry userEntry(String id, SessionKey key, String parentId, long revision, String text) {
        return userEntry(id, key, parentId, revision, text, T0.plusSeconds(revision));
    }

    static SessionEntry userEntry(
            String id, SessionKey key, String parentId, long revision, String text, Instant at) {
        return SessionEntry.message(
                id, key.sessionId(), parentId, revision,
                new UserMessage(List.of(TextContent.of(text)), at), at);
    }

    static SessionEntry toolResultEntry(
            String id, SessionKey key, String parentId, long revision,
            String toolCallId, String toolName, String text, Instant at) {
        return SessionEntry.message(
                id, key.sessionId(), parentId, revision,
                new ToolResultMessage(toolCallId, toolName, List.of(TextContent.of(text)), false, at, Duration.ZERO),
                at);
    }

    static RunProfileSnapshot profileSnapshot(SessionKey key) {
        return profileSnapshot(RunProfile.defaults("contract-profile", TEST_MODEL), "1.0", "contract-profile-fp", key);
    }

    static RunProfileSnapshot profileSnapshot(
            RunProfile profile, String version, String fingerprint, SessionKey key) {
        return RunProfileSnapshot.fromProfile(profile, version, fingerprint, key);
    }

    static RunCheckpoint checkpoint(
            RunKey runKey, long revision, ExecutionPhase phase, String tipEntryId, RunProfileSnapshot profile) {
        return checkpoint(runKey, revision, phase, tipEntryId, null, profile);
    }

    static RunCheckpoint checkpoint(
            RunKey runKey, long revision, ExecutionPhase phase,
            String tipEntryId, String batchId, RunProfileSnapshot profile) {
        return new RunCheckpoint(
                runKey, revision, phase, 0, tipEntryId, null, batchId, profile,
                TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
    }

    static StoredRun storedRun(
            RunKey runKey, RunState state, ExecutionPhase phase, long revision, ExecutionFence fence,
            String firstEntryId, String finalEntryId, RunProfileSnapshot profile, RunAccounting accounting,
            String lastErrorCode, Instant createdAt, Instant updatedAt, Instant finishedAt) {
        return new StoredRun(
                runKey, state, phase, revision, fence, firstEntryId, finalEntryId, profile, accounting,
                null, null, null, null, 0, lastErrorCode, null, null, createdAt, updatedAt, finishedAt);
    }

    static StartRunCommand buildStartCommand(
            SessionKey key, long expectedVersion, String expectedTip, SessionEntry entry,
            RunKey runKey, ExecutionFence fence, String operationKey, String requestFingerprint) {
        RunProfileSnapshot snapshot = profileSnapshot(key);
        StoredRun run = storedRun(
                runKey, RunState.ACCEPTED, ExecutionPhase.PREPARE_TURN, 0L, fence,
                entry.id(), null, snapshot, RunAccounting.ZERO, null, T0, T0, null);
        return new StartRunCommand(
                key, expectedVersion, expectedTip, EntryBatch.single(entry), run,
                checkpoint(runKey, 0L, ExecutionPhase.PREPARE_TURN, entry.id(), snapshot),
                operationKey, requestFingerprint, fence, List.of(draft("run.started", entry.id())));
    }

    static CommitResult startRun(
            AgentStore store, SessionKey key, long expectedVersion, String expectedTip,
            SessionEntry entry, RunKey runKey, ExecutionFence fence, String operationKey) {
        return store.start(buildStartCommand(
                key, expectedVersion, expectedTip, entry, runKey, fence, operationKey, "fp-" + operationKey));
    }

    static CommitResult createAndStart(
            AgentStore store, SessionKey key, String title, RunKey runKey,
            String entryId, String text, ExecutionFence fence, String operationKey) {
        store.create(key, title, Map.of());
        return startRun(store, key, 0L, null, userEntry(entryId, key, null, 1L, text), runKey, fence, operationKey);
    }

    static CommitResult advance(
            AgentStore store, CommitResult current, ExecutionFence fence,
            ExecutionPhase phase, RunState state, String batchId, List<JournalEventDraft> events) {
        RunKey rk = current.run().key();
        String tip = current.session().tipEntryId();
        return store.commit(new RunCommit.AdvancePhase(
                rk, current.run().revision(), tip, fence, phase, state,
                checkpoint(rk, current.run().revision() + 1L, phase, tip, batchId, current.run().profile()),
                events, List.of()));
    }

    static CommitResult advance(
            AgentStore store, CommitResult current, ExecutionFence fence,
            ExecutionPhase phase, RunState state) {
        return advance(store, current, fence, phase, state, null, List.of());
    }

    static CommitResult startRunning(
            AgentStore store, SessionKey key, String title, RunKey runKey,
            String entryId, String text, ExecutionFence fence, String operationKey) {
        return advance(
                store, createAndStart(store, key, title, runKey, entryId, text, fence, operationKey),
                fence, ExecutionPhase.CALL_MODEL, RunState.RUNNING);
    }

    static CommitResult prepareBatch(
            AgentStore store, CommitResult current, ExecutionFence fence,
            List<ToolIntent> intents, SuspensionBatch batch, RunState state,
            ExecutionPhase phase, String batchId, List<JournalEventDraft> events) {
        RunKey rk = current.run().key();
        String tip = current.session().tipEntryId();
        return store.commit(new RunCommit.PrepareToolBatch(
                rk, current.run().revision(), tip, fence, EntryBatch.of(List.of()), intents, batch,
                state, phase,
                checkpoint(rk, current.run().revision() + 1L, phase, tip, batchId, current.run().profile()),
                events));
    }

    static CommitResult recordRunning(
            AgentStore store, CommitResult current, ExecutionFence fence,
            String batchId, int callIndex, int attempt, List<JournalEventDraft> events) {
        return store.commit(new RunCommit.RecordToolIntentRunning(
                current.run().key(), current.run().revision(), current.session().tipEntryId(),
                fence, batchId, callIndex, attempt, events, true));
    }

    static CommitResult commitIntentResult(
            AgentStore store, CommitResult current, ExecutionFence fence,
            String batchId, int callIndex, ToolIntentState state,
            ToolResult result, List<JournalEventDraft> events, ToolResult projectedResult) {
        return store.commit(new RunCommit.CommitToolIntentResult(
                current.run().key(), current.run().revision(), current.session().tipEntryId(),
                fence, batchId, callIndex, state, result, events, projectedResult));
    }

    static CommitResult finishRun(
            AgentStore store, CommitResult current, ExecutionFence fence,
            EntryBatch finalBatch, String finalEntryId, RunState terminalState) {
        CommitResult ready = current;
        if (ready.run().state() == RunState.ACCEPTED && terminalState != RunState.CANCELLED) {
            ready = advance(store, ready, fence, ExecutionPhase.PREPARE_TURN, RunState.RUNNING);
        } else if (ready.run().state() == RunState.RUNNING && terminalState == RunState.CANCELLED) {
            ready = advance(store, ready, fence, ready.run().phase(), RunState.CANCEL_REQUESTED);
        }
        StoredRun active = ready.run();
        CancellationIntent cancellation = active.cancellation();
        StoredRun terminal = new StoredRun(
                active.key(), terminalState, ExecutionPhase.FINALIZE_RUN, active.revision() + 1L, null,
                active.firstEntryId(), finalEntryId, active.profile(), active.accounting(),
                active.outputContractId(), active.outputContractFingerprint(),
                active.parentSessionId(), active.parentRunId(), active.subrunDepth(),
                null, null, null, active.createdAt(), T0.plusSeconds(30L), T0.plusSeconds(30L), cancellation);
        return store.commit(new RunCommit.FinishRun(
                active.key(), active.revision(), ready.session().tipEntryId(), fence,
                finalBatch, terminal, null, null, null, List.of(draft("run.completed", finalEntryId))));
    }

    static ChildRunAdmission prepareChildAdmission(
            RunKey parentRun, RunProfileSnapshot parentProfile, int maxConcurrentChildren,
            SessionKey childKey, String childRunId, String operationKey, String fingerprint,
            ExecutionFence fence) {
        RunKey childRunKey = RunKey.of(childKey, childRunId);
        RunProfileSnapshot childProfile = profileSnapshot(
                RunProfile.defaults(parentProfile.profileId(), TEST_MODEL),
                parentProfile.version(), parentProfile.fingerprint(), childKey);
        InitialContextSeed seed = new InitialContextSeed(
                parentRun.sessionKey(), parentRun.runId(), 1L, "p-1",
                List.of(new UserMessage(List.of(TextContent.of("seed")), T0)), null, 1, T0);
        StoredRun initialRun = new StoredRun(
                childRunKey, RunState.ACCEPTED, ExecutionPhase.PREPARE_TURN, 0L, fence, null, null,
                childProfile, RunAccounting.ZERO, null, null,
                parentRun.sessionKey().sessionId(), parentRun.runId(), 1, null, null, null, T0, T0, null);
        return ChildRunAdmission.prepare(
                parentRun, maxConcurrentChildren, childKey, "Child", Map.of(), seed, List.of(),
                List.of(new UserMessage(List.of(TextContent.of("child task")), T0)), initialRun,
                tipEntryId -> checkpoint(childRunKey, 0L, ExecutionPhase.PREPARE_TURN, tipEntryId, childProfile),
                operationKey, fingerprint, fence, List.of(draft("run.started", null)), T0,
                ChildRunAdmission::decodeBase64);
    }

    static ToolIntent preparedIntent(
            RunKey runKey, String batchId, int callIndex, String toolCallId, String toolName,
            JsonObject args, String fingerprint, ReplayPolicy replayPolicy, String executionKey,
            long generation, ToolOrigin origin) {
        return new ToolIntent(
                runKey, batchId, callIndex, toolCallId, toolName, args, fingerprint, replayPolicy,
                executionKey, ToolIntentState.PREPARED, 0, generation, null, null, null, T0, origin, null);
    }

    static ToolIntent preparedIntent(
            RunKey runKey, String batchId, int callIndex, String toolCallId, String toolName,
            String fingerprint, ReplayPolicy replayPolicy, String executionKey, long generation) {
        return preparedIntent(
                runKey, batchId, callIndex, toolCallId, toolName, JsonObject.empty(),
                fingerprint, replayPolicy, executionKey, generation, ToolOrigin.local());
    }

    static ToolIntent copyIntent(
            ToolIntent base, ToolIntentState state, int attempt, long generation,
            ToolResult result, String actor, String reason, Instant updatedAt, ToolOrigin origin) {
        return new ToolIntent(
                base.run(), base.batchId(), base.callIndex(), base.toolCallId(), base.toolName(),
                base.arguments(), base.toolFingerprint(), base.replayPolicy(), base.executionKey(),
                state, attempt, generation, result, actor, reason, updatedAt, origin, null);
    }

    static ToolIntent copyIntent(
            ToolIntent base, ToolIntentState state, int attempt, long generation,
            ToolResult result, String actor, String reason) {
        return copyIntent(base, state, attempt, generation, result, actor, reason, T0, base.origin());
    }

    static OutcomeResolutionRequest resolution(
            RunKey runKey, String batchId, int callIndex, long expectedRevision,
            OutcomeDisposition disposition, String actor, String reason, String opKey, ToolResult result) {
        return new OutcomeResolutionRequest(
                runKey, batchId, callIndex, expectedRevision, disposition, actor, reason, opKey, result);
    }

    static ExternalCallRequest externalRequest(
            String toolCallId, String toolName, String executionKey, Instant expiresAt) {
        return new ExternalCallRequest(
                toolCallId, toolName, JsonObject.empty(), "remote", executionKey, expiresAt);
    }

    static SuspensionItem approvalItem(
            String itemId, int ordinal, String intentId, String toolCallId, Instant expiresAt) {
        return pendingItem(
                itemId, ordinal, intentId,
                new ApprovalRequest(toolCallId, "refund_order", JsonObject.empty(), "needs approval"),
                expiresAt);
    }

    static SuspensionItem pendingItem(
            String itemId, int ordinal, String intentId, SuspensionRequest request, Instant expiresAt) {
        return new SuspensionItem(
                itemId, ordinal, intentId, request, expiresAt, ItemState.PENDING, null, null, null, null);
    }

    static SuspensionBatch openBatch(String batchId, RunKey runKey, List<SuspensionItem> items) {
        return new SuspensionBatch(batchId, runKey, 0L, SuspensionState.OPEN, items, T0, null);
    }

    static JournalEventDraft draft(String eventType, String entryId) {
        return new JournalEventDraft(eventType, entryId, JsonObject.empty());
    }

    static <T, C> List<T> scanPages(
            int pageSize, Function<C, List<T>> fetcher, Function<T, C> cursorOf) {
        List<T> collected = new ArrayList<>();
        C cursor = null;
        while (true) {
            List<T> page = fetcher.apply(cursor);
            if (page.isEmpty()) {
                return collected;
            }
            Assertions.assertTrue(page.size() <= pageSize);
            collected.addAll(page);
            cursor = cursorOf.apply(page.getLast());
        }
    }
}
