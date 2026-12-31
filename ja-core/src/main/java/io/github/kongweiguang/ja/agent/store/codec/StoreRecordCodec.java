/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.codec;

import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.profile.AccessScope;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalConstraints;
import io.github.kongweiguang.ja.agent.suspension.ChildOutcomeSummary;
import io.github.kongweiguang.ja.agent.suspension.SuspensionAnswer;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import java.util.Objects;

/**
 * Lossless JSON codecs for every Ja 1.0 durable store record, backed directly by Jackson 2
 * Java 21 {@code record} binding in {@link JaDomainJackson}.
 *
 * <p>Preserves exact decimal strings for {@link MoneyAmount}, fail-closed required-field checks,
 * and optional attachment externalization hooks via Jackson {@code ContextAttributes}.
 *
 * @author kongweiguang
 */
public final class StoreRecordCodec {
    private StoreRecordCodec() {
    }

    /** Encodes a full tenant-scoped session key. */
    public static JsonObject sessionKeyToJson(SessionKey key) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(key, "key"));
    }

    /** Decodes and validates a full tenant-scoped session key. */
    public static SessionKey sessionKeyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SessionKey.class);
    }

    /** Encodes a tenant-scoped run key. */
    public static JsonObject runKeyToJson(RunKey key) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(key, "key"));
    }

    /** Decodes and validates a tenant-scoped run key. */
    public static RunKey runKeyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, RunKey.class);
    }

    /** Encodes a session header snapshot. */
    public static JsonObject sessionSnapshotToJson(SessionSnapshot snapshot) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(snapshot, "snapshot"));
    }

    /** Decodes and validates a session header snapshot. */
    public static SessionSnapshot sessionSnapshotFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SessionSnapshot.class);
    }

    /** Encodes one append-only session tree entry. */
    public static JsonObject sessionEntryToJson(SessionEntry entry) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(entry, "entry"));
    }

    /** Decodes and validates one append-only session tree entry. */
    public static SessionEntry sessionEntryFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SessionEntry.class);
    }

    /** Encodes one attachment metadata reference without its binary payload. */
    public static JsonObject attachmentRefToJson(AttachmentRef reference) {
        return MessageCodec.attachmentRefToJson(reference);
    }

    /** Decodes and validates one attachment metadata reference. */
    public static AttachmentRef attachmentRefFromJson(JsonValue value) {
        return MessageCodec.attachmentRefFromJson(MessageCodec.requireObject(value, "attachmentRef"));
    }

    /** Encodes an execution ownership fence token. */
    public static JsonObject executionFenceToJson(ExecutionFence fence) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(fence, "fence"));
    }

    /** Decodes and validates an execution ownership fence token. */
    public static ExecutionFence executionFenceFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ExecutionFence.class);
    }

    /** Encodes a monetary amount using an exact plain decimal string. */
    public static JsonObject moneyAmountToJson(MoneyAmount money) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(money, "money"));
    }

    /** Decodes and validates a monetary amount. */
    public static MoneyAmount moneyAmountFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, MoneyAmount.class);
    }

    /** Encodes a durable monotonic cancellation intent. */
    public static JsonObject cancellationIntentToJson(CancellationIntent intent) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(intent, "intent"));
    }

    /** Decodes and validates a durable monotonic cancellation intent. */
    public static CancellationIntent cancellationIntentFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, CancellationIntent.class);
    }

    /** Encodes an authoritative {@link ToolOrigin} with an explicit {@code kind} discriminator. */
    public static JsonObject toolOriginToJson(ToolOrigin origin) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(origin, "origin"));
    }

    /** Decodes and validates an authoritative {@link ToolOrigin}. */
    public static ToolOrigin toolOriginFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ToolOrigin.class);
    }

    /** Encodes a run budget policy. */
    public static JsonObject runBudgetToJson(RunBudget budget) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(budget, "budget"));
    }

    /** Decodes and validates a run budget policy. */
    public static RunBudget runBudgetFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, RunBudget.class);
    }

    /** Encodes cumulative run accounting. */
    public static JsonObject runAccountingToJson(RunAccounting accounting) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(accounting, "accounting"));
    }

    /** Decodes and validates cumulative run accounting. */
    public static RunAccounting runAccountingFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, RunAccounting.class);
    }

    /** Encodes a tool execution policy. */
    public static JsonObject toolExecutionPolicyToJson(ToolExecutionPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a tool execution policy. */
    public static ToolExecutionPolicy toolExecutionPolicyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ToolExecutionPolicy.class);
    }

    /** Encodes a loop-guard policy. */
    public static JsonObject loopGuardPolicyToJson(LoopGuardPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a loop-guard policy. */
    public static LoopGuardPolicy loopGuardPolicyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, LoopGuardPolicy.class);
    }

    /** Encodes a prompt-cache policy. */
    public static JsonObject promptCachePolicyToJson(PromptCachePolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a prompt-cache policy. */
    public static PromptCachePolicy promptCachePolicyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, PromptCachePolicy.class);
    }

    /** Encodes a sub-run policy. */
    public static JsonObject subRunPolicyToJson(SubRunPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a sub-run policy. */
    public static SubRunPolicy subRunPolicyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SubRunPolicy.class);
    }

    /** Encodes a model reference including compatibility and capability descriptors. */
    public static JsonObject modelRefToJson(ModelRef model) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(model, "model"));
    }

    /** Decodes and validates a model reference. */
    public static ModelRef modelRefFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ModelRef.class);
    }

    /** Encodes an access scope. */
    public static JsonObject accessScopeToJson(AccessScope scope) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(scope, "scope"));
    }

    /** Decodes and validates an access scope. */
    public static AccessScope accessScopeFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, AccessScope.class);
    }

    /** Encodes approval constraints. */
    public static JsonObject approvalConstraintsToJson(ApprovalConstraints constraints) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(constraints, "constraints"));
    }

    /** Decodes and validates approval constraints. */
    public static ApprovalConstraints approvalConstraintsFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ApprovalConstraints.class);
    }

    /** Encodes a context budget. */
    public static JsonObject contextBudgetToJson(ContextBudget budget) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(budget, "budget"));
    }

    /** Decodes and validates a context budget. */
    public static ContextBudget contextBudgetFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ContextBudget.class);
    }

    /** Encodes a context policy. */
    public static JsonObject contextPolicyToJson(ContextPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a context policy. */
    public static ContextPolicy contextPolicyFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ContextPolicy.class);
    }

    /** Encodes a frozen run profile snapshot captured at admission. */
    public static JsonObject runProfileSnapshotToJson(RunProfileSnapshot profile) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(profile, "profile"));
    }

    /** Decodes a v3 run profile snapshot, failing closed on missing required scopes. */
    public static RunProfileSnapshot runProfileSnapshotFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, RunProfileSnapshot.class);
    }

    /** Encodes a turn snapshot. */
    public static JsonObject turnSnapshotToJson(TurnSnapshot turn) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(turn, "turn"));
    }

    /** Decodes and validates a turn snapshot. */
    public static TurnSnapshot turnSnapshotFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, TurnSnapshot.class);
    }

    /** Encodes structured-output progress. */
    public static JsonObject outputProgressToJson(OutputProgress output) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(output, "output"));
    }

    /** Decodes and validates structured-output progress. */
    public static OutputProgress outputProgressFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, OutputProgress.class);
    }

    /** Encodes pending steering and follow-up queues inline. */
    public static JsonObject pendingQueuesToJson(PendingQueues queues) {
        return pendingQueuesToJson(queues, null);
    }

    /** Encodes pending queues, optionally externalizing inline attachments via {@code writer}. */
    public static JsonObject pendingQueuesToJson(PendingQueues queues, AttachmentWriter writer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(queues, "queues"), writer);
    }

    /** Decodes pending queues with inline attachments. */
    public static PendingQueues pendingQueuesFromJson(JsonValue value) {
        return pendingQueuesFromJson(value, null);
    }

    /** Decodes pending queues, resolving external attachments via {@code resolver} when supplied. */
    public static PendingQueues pendingQueuesFromJson(JsonValue value, AttachmentResolver resolver) {
        return JaDomainJackson.fromJsonValue(value, PendingQueues.class, resolver, false);
    }

    /** Encodes a single durable run checkpoint with inline queue payloads. */
    public static JsonObject runCheckpointToJson(RunCheckpoint checkpoint) {
        return runCheckpointToJson(checkpoint, null);
    }

    /** Encodes a durable run checkpoint, optionally externalizing queued attachments. */
    public static JsonObject runCheckpointToJson(RunCheckpoint checkpoint, AttachmentWriter writer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(checkpoint, "checkpoint"), writer);
    }

    /** Decodes a single durable run checkpoint with inline queue payloads. */
    public static RunCheckpoint runCheckpointFromJson(JsonValue value) {
        return runCheckpointFromJson(value, null);
    }

    /** Decodes a durable run checkpoint, resolving external queue attachments when supplied. */
    public static RunCheckpoint runCheckpointFromJson(JsonValue value, AttachmentResolver resolver) {
        return JaDomainJackson.fromJsonValue(value, RunCheckpoint.class, resolver, false);
    }

    /** Encodes a durable run lifecycle record. */
    public static JsonObject runToJson(StoredRun run) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(run, "run"));
    }

    /** Decodes and validates a durable run lifecycle record. */
    public static StoredRun runFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, StoredRun.class);
    }

    /** Encodes a tool result including content blocks, optional details, and timing metadata. */
    public static JsonObject toolResultToJson(ToolResult result) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(result, "result"));
    }

    /** Decodes and validates a tool result. */
    public static ToolResult toolResultFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ToolResult.class);
    }

    /** Encodes a durable tool intent ledger row. */
    public static JsonObject toolIntentToJson(ToolIntent intent) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(intent, "intent"));
    }

    /** Decodes and validates a durable tool intent ledger row, failing closed when {@code origin} is absent. */
    public static ToolIntent toolIntentFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ToolIntent.class);
    }

    /** Encodes an operator outcome-resolution request. */
    public static JsonObject outcomeResolutionRequestToJson(OutcomeResolutionRequest request) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(request, "request"));
    }

    /** Decodes and validates an operator outcome-resolution request. */
    public static OutcomeResolutionRequest outcomeResolutionRequestFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, OutcomeResolutionRequest.class);
    }

    /** Encodes any sealed {@link SuspensionRequest} subtype with an explicit {@code kind} tag. */
    public static JsonObject suspensionRequestToJson(SuspensionRequest request) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(request, "request"));
    }

    /** Decodes any sealed {@link SuspensionRequest} subtype. */
    public static SuspensionRequest suspensionRequestFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionRequest.class);
    }

    /** Encodes a child outcome summary carried inside {@link io.github.kongweiguang.ja.agent.suspension.ChildWaitResult}. */
    public static JsonObject childOutcomeSummaryToJson(ChildOutcomeSummary summary) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(summary, "summary"));
    }

    /** Decodes and validates a child outcome summary. */
    public static ChildOutcomeSummary childOutcomeSummaryFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ChildOutcomeSummary.class);
    }

    /** Encodes any sealed {@link SuspensionAnswer} subtype with an explicit {@code kind} tag. */
    public static JsonObject suspensionAnswerToJson(SuspensionAnswer answer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(answer, "answer"));
    }

    /** Decodes any sealed {@link SuspensionAnswer} subtype. */
    public static SuspensionAnswer suspensionAnswerFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionAnswer.class);
    }

    /** Encodes a single suspension item. */
    public static JsonObject suspensionItemToJson(SuspensionItem item) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(item, "item"));
    }

    /** Decodes and validates a single suspension item. */
    public static SuspensionItem suspensionItemFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionItem.class);
    }

    /** Encodes a durable suspension batch. */
    public static JsonObject suspensionBatchToJson(SuspensionBatch batch) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(batch, "batch"));
    }

    /** Decodes and validates a durable suspension batch. */
    public static SuspensionBatch suspensionBatchFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionBatch.class);
    }

    /** Encodes a persisted milestone journal event. */
    public static JsonObject journalEventToJson(JournalEvent event) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(event, "event"));
    }

    /** Decodes and validates a persisted milestone journal event. */
    public static JournalEvent journalEventFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, JournalEvent.class);
    }

    /** Encodes a milestone journal event draft. */
    public static JsonObject journalEventDraftToJson(JournalEventDraft draft) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(draft, "draft"));
    }

    /** Decodes and validates a milestone journal event draft. */
    public static JournalEventDraft journalEventDraftFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, JournalEventDraft.class);
    }
}
