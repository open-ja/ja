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
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import java.util.Map;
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
    public static Map<String, Object> sessionKeyToJson(SessionKey key) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(key, "key"));
    }

    /** Decodes and validates a full tenant-scoped session key. */
    public static SessionKey sessionKeyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SessionKey.class);
    }

    /** Encodes a tenant-scoped run key. */
    public static Map<String, Object> runKeyToJson(RunKey key) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(key, "key"));
    }

    /** Decodes and validates a tenant-scoped run key. */
    public static RunKey runKeyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, RunKey.class);
    }

    /** Encodes a session header snapshot. */
    public static Map<String, Object> sessionSnapshotToJson(SessionSnapshot snapshot) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(snapshot, "snapshot"));
    }

    /** Decodes and validates a session header snapshot. */
    public static SessionSnapshot sessionSnapshotFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SessionSnapshot.class);
    }

    /** Encodes one append-only session tree entry. */
    public static Map<String, Object> sessionEntryToJson(SessionEntry entry) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(entry, "entry"));
    }

    /** Decodes and validates one append-only session tree entry. */
    public static SessionEntry sessionEntryFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SessionEntry.class);
    }

    /** Encodes one attachment metadata reference without its binary payload. */
    public static Map<String, Object> attachmentRefToJson(AttachmentRef reference) {
        return MessageCodec.attachmentRefToJson(reference);
    }

    /** Decodes and validates one attachment metadata reference. */
    public static AttachmentRef attachmentRefFromJson(Object value) {
        return MessageCodec.attachmentRefFromJson(MessageCodec.requireObject(value, "attachmentRef"));
    }

    /** Encodes an execution ownership fence token. */
    public static Map<String, Object> executionFenceToJson(ExecutionFence fence) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(fence, "fence"));
    }

    /** Decodes and validates an execution ownership fence token. */
    public static ExecutionFence executionFenceFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ExecutionFence.class);
    }

    /** Encodes a monetary amount using an exact plain decimal string. */
    public static Map<String, Object> moneyAmountToJson(MoneyAmount money) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(money, "money"));
    }

    /** Decodes and validates a monetary amount. */
    public static MoneyAmount moneyAmountFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, MoneyAmount.class);
    }

    /** Encodes a durable monotonic cancellation intent. */
    public static Map<String, Object> cancellationIntentToJson(CancellationIntent intent) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(intent, "intent"));
    }

    /** Decodes and validates a durable monotonic cancellation intent. */
    public static CancellationIntent cancellationIntentFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, CancellationIntent.class);
    }

    /** Encodes an authoritative {@link ToolOrigin} with an explicit {@code kind} discriminator. */
    public static Map<String, Object> toolOriginToJson(ToolOrigin origin) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(origin, "origin"));
    }

    /** Decodes and validates an authoritative {@link ToolOrigin}. */
    public static ToolOrigin toolOriginFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ToolOrigin.class);
    }

    /** Encodes a run budget policy. */
    public static Map<String, Object> runBudgetToJson(RunBudget budget) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(budget, "budget"));
    }

    /** Decodes and validates a run budget policy. */
    public static RunBudget runBudgetFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, RunBudget.class);
    }

    /** Encodes cumulative run accounting. */
    public static Map<String, Object> runAccountingToJson(RunAccounting accounting) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(accounting, "accounting"));
    }

    /** Decodes and validates cumulative run accounting. */
    public static RunAccounting runAccountingFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, RunAccounting.class);
    }

    /** Encodes a tool execution policy. */
    public static Map<String, Object> toolExecutionPolicyToJson(ToolExecutionPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a tool execution policy. */
    public static ToolExecutionPolicy toolExecutionPolicyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ToolExecutionPolicy.class);
    }

    /** Encodes a loop-guard policy. */
    public static Map<String, Object> loopGuardPolicyToJson(LoopGuardPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a loop-guard policy. */
    public static LoopGuardPolicy loopGuardPolicyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, LoopGuardPolicy.class);
    }

    /** Encodes a prompt-cache policy. */
    public static Map<String, Object> promptCachePolicyToJson(PromptCachePolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a prompt-cache policy. */
    public static PromptCachePolicy promptCachePolicyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, PromptCachePolicy.class);
    }

    /** Encodes a sub-run policy. */
    public static Map<String, Object> subRunPolicyToJson(SubRunPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a sub-run policy. */
    public static SubRunPolicy subRunPolicyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SubRunPolicy.class);
    }

    /** Encodes a model reference including compatibility and capability descriptors. */
    public static Map<String, Object> modelRefToJson(ModelRef model) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(model, "model"));
    }

    /** Decodes and validates a model reference. */
    public static ModelRef modelRefFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ModelRef.class);
    }

    /** Encodes an access scope. */
    public static Map<String, Object> accessScopeToJson(AccessScope scope) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(scope, "scope"));
    }

    /** Decodes and validates an access scope. */
    public static AccessScope accessScopeFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, AccessScope.class);
    }

    /** Encodes approval constraints. */
    public static Map<String, Object> approvalConstraintsToJson(ApprovalConstraints constraints) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(constraints, "constraints"));
    }

    /** Decodes and validates approval constraints. */
    public static ApprovalConstraints approvalConstraintsFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ApprovalConstraints.class);
    }

    /** Encodes a context budget. */
    public static Map<String, Object> contextBudgetToJson(ContextBudget budget) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(budget, "budget"));
    }

    /** Decodes and validates a context budget. */
    public static ContextBudget contextBudgetFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ContextBudget.class);
    }

    /** Encodes a context policy. */
    public static Map<String, Object> contextPolicyToJson(ContextPolicy policy) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(policy, "policy"));
    }

    /** Decodes and validates a context policy. */
    public static ContextPolicy contextPolicyFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ContextPolicy.class);
    }

    /** Encodes a frozen run profile snapshot captured at admission. */
    public static Map<String, Object> runProfileSnapshotToJson(RunProfileSnapshot profile) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(profile, "profile"));
    }

    /** Decodes a v3 run profile snapshot, failing closed on missing required scopes. */
    public static RunProfileSnapshot runProfileSnapshotFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, RunProfileSnapshot.class);
    }

    /** Encodes a turn snapshot. */
    public static Map<String, Object> turnSnapshotToJson(TurnSnapshot turn) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(turn, "turn"));
    }

    /** Decodes and validates a turn snapshot. */
    public static TurnSnapshot turnSnapshotFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, TurnSnapshot.class);
    }

    /** Encodes structured-output progress. */
    public static Map<String, Object> outputProgressToJson(OutputProgress output) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(output, "output"));
    }

    /** Decodes and validates structured-output progress. */
    public static OutputProgress outputProgressFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, OutputProgress.class);
    }

    /** Encodes pending steering and follow-up queues inline. */
    public static Map<String, Object> pendingQueuesToJson(PendingQueues queues) {
        return pendingQueuesToJson(queues, null);
    }

    /** Encodes pending queues, optionally externalizing inline attachments via {@code writer}. */
    public static Map<String, Object> pendingQueuesToJson(PendingQueues queues, AttachmentWriter writer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(queues, "queues"), writer);
    }

    /** Decodes pending queues with inline attachments. */
    public static PendingQueues pendingQueuesFromJson(Object value) {
        return pendingQueuesFromJson(value, null);
    }

    /** Decodes pending queues, resolving external attachments via {@code resolver} when supplied. */
    public static PendingQueues pendingQueuesFromJson(Object value, AttachmentResolver resolver) {
        return JaDomainJackson.fromJsonValue(value, PendingQueues.class, resolver, false);
    }

    /** Encodes a single durable run checkpoint with inline queue payloads. */
    public static Map<String, Object> runCheckpointToJson(RunCheckpoint checkpoint) {
        return runCheckpointToJson(checkpoint, null);
    }

    /** Encodes a durable run checkpoint, optionally externalizing queued attachments. */
    public static Map<String, Object> runCheckpointToJson(RunCheckpoint checkpoint, AttachmentWriter writer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(checkpoint, "checkpoint"), writer);
    }

    /** Decodes a single durable run checkpoint with inline queue payloads. */
    public static RunCheckpoint runCheckpointFromJson(Object value) {
        return runCheckpointFromJson(value, null);
    }

    /** Decodes a durable run checkpoint, resolving external queue attachments when supplied. */
    public static RunCheckpoint runCheckpointFromJson(Object value, AttachmentResolver resolver) {
        return JaDomainJackson.fromJsonValue(value, RunCheckpoint.class, resolver, false);
    }

    /** Encodes a durable run lifecycle record. */
    public static Map<String, Object> runToJson(StoredRun run) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(run, "run"));
    }

    /** Decodes and validates a durable run lifecycle record. */
    public static StoredRun runFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, StoredRun.class);
    }

    /** Encodes a tool result including content blocks, optional details, and timing metadata. */
    public static Map<String, Object> toolResultToJson(ToolResult result) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(result, "result"));
    }

    /** Decodes and validates a tool result. */
    public static ToolResult toolResultFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ToolResult.class);
    }

    /** Encodes a durable tool intent ledger row. */
    public static Map<String, Object> toolIntentToJson(ToolIntent intent) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(intent, "intent"));
    }

    /** Decodes and validates a durable tool intent ledger row, failing closed when {@code origin} is absent. */
    public static ToolIntent toolIntentFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ToolIntent.class);
    }

    /** Encodes an operator outcome-resolution request. */
    public static Map<String, Object> outcomeResolutionRequestToJson(OutcomeResolutionRequest request) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(request, "request"));
    }

    /** Decodes and validates an operator outcome-resolution request. */
    public static OutcomeResolutionRequest outcomeResolutionRequestFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, OutcomeResolutionRequest.class);
    }

    /** Encodes any sealed {@link SuspensionRequest} subtype with an explicit {@code kind} tag. */
    public static Map<String, Object> suspensionRequestToJson(SuspensionRequest request) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(request, "request"));
    }

    /** Decodes any sealed {@link SuspensionRequest} subtype. */
    public static SuspensionRequest suspensionRequestFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionRequest.class);
    }

    /** Encodes a child outcome summary carried inside {@link io.github.kongweiguang.ja.agent.suspension.ChildWaitResult}. */
    public static Map<String, Object> childOutcomeSummaryToJson(ChildOutcomeSummary summary) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(summary, "summary"));
    }

    /** Decodes and validates a child outcome summary. */
    public static ChildOutcomeSummary childOutcomeSummaryFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ChildOutcomeSummary.class);
    }

    /** Encodes any sealed {@link SuspensionAnswer} subtype with an explicit {@code kind} tag. */
    public static Map<String, Object> suspensionAnswerToJson(SuspensionAnswer answer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(answer, "answer"));
    }

    /** Decodes any sealed {@link SuspensionAnswer} subtype. */
    public static SuspensionAnswer suspensionAnswerFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionAnswer.class);
    }

    /** Encodes a single suspension item. */
    public static Map<String, Object> suspensionItemToJson(SuspensionItem item) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(item, "item"));
    }

    /** Decodes and validates a single suspension item. */
    public static SuspensionItem suspensionItemFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionItem.class);
    }

    /** Encodes a durable suspension batch. */
    public static Map<String, Object> suspensionBatchToJson(SuspensionBatch batch) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(batch, "batch"));
    }

    /** Decodes and validates a durable suspension batch. */
    public static SuspensionBatch suspensionBatchFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, SuspensionBatch.class);
    }

    /** Encodes a persisted milestone journal event. */
    public static Map<String, Object> journalEventToJson(JournalEvent event) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(event, "event"));
    }

    /** Decodes and validates a persisted milestone journal event. */
    public static JournalEvent journalEventFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, JournalEvent.class);
    }

    /** Encodes a milestone journal event draft. */
    public static Map<String, Object> journalEventDraftToJson(JournalEventDraft draft) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(draft, "draft"));
    }

    /** Decodes and validates a milestone journal event draft. */
    public static JournalEventDraft journalEventDraftFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, JournalEventDraft.class);
    }
}
