/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.time.Instant;
import java.util.List;

/**
 * Shared test fixture builders for JSONL durability, recovery, and concurrency tests inside
 * {@code ja-store-local} without coupling to {@code ja-core}'s test sources.
 *
 * @author kongweiguang
 */
final class JsonlTestFixtures {
    static final Instant T0 = Instant.parse("2026-12-22T07:00:00Z");

    private JsonlTestFixtures() {
    }

    /** Creates a deterministic profile snapshot scoped to one session key. */
    static RunProfileSnapshot profileSnapshot(SessionKey key) {
        RunProfile profile = RunProfile.defaults("test-profile", ModelRef.mock("mock-model"));
        return RunProfileSnapshot.fromProfile(profile, "1.0", "fp-profile-1", key);
    }

    /** Creates a checkpoint value with standard empty turn, output, and queue state. */
    static RunCheckpoint checkpoint(
            RunKey runKey, long revision, ExecutionPhase phase, String expectedTip, String batchId) {
        return new RunCheckpoint(
                runKey,
                revision,
                phase,
                0,
                expectedTip,
                null,
                batchId,
                profileSnapshot(runKey.sessionKey()),
                TurnSnapshot.initial(0),
                RunAccounting.ZERO,
                OutputProgress.none(),
                PendingQueues.empty(),
                List.of());
    }

    /** Creates a prepared {@link ToolIntent} with an empty JSON arguments object. */
    static ToolIntent preparedIntent(
            RunKey runKey,
            String batchId,
            int callIndex,
            String toolCallId,
            String toolName,
            String executionKey) {
        return new ToolIntent(
                runKey,
                batchId,
                callIndex,
                toolCallId,
                toolName,
                JsonObject.builder().build(),
                "fp-" + toolName,
                ReplayPolicy.NEVER,
                executionKey,
                ToolIntentState.PREPARED,
                0,
                1L,
                null,
                null,
                null,
                T0, ToolOrigin.local(), null);
    }

    /** Creates an OPEN single-item approval suspension batch. */
    static SuspensionBatch openApprovalBatch(
            RunKey runKey,
            String batchId,
            String itemId,
            String toolCallId,
            String toolName,
            Instant expiresAt) {
        return new SuspensionBatch(
                batchId,
                runKey,
                0L,
                SuspensionState.OPEN,
                List.of(new SuspensionItem(
                        itemId,
                        0,
                        batchId + ":0",
                        new ApprovalRequest(
                                toolCallId, toolName, JsonObject.builder().build(), "approval needed"),
                        expiresAt,
                        ItemState.PENDING,
                        null,
                        null,
                        null,
                        null)),
                T0,
                null);
    }

    /** Creates a copy of a stored run marked with the requested terminal state. */
    static StoredRun terminalCopy(StoredRun base, RunState state, Instant completedAt) {
        return new StoredRun(
                base.key(),
                state,
                ExecutionPhase.FINALIZE_RUN,
                Math.addExact(base.revision(), 1L),
                null,
                base.firstEntryId(),
                base.finalEntryId(),
                base.profile(),
                base.accounting(),
                base.outputContractId(),
                base.outputContractFingerprint(),
                base.parentSessionId(),
                base.parentRunId(),
                base.subrunDepth(),
                base.errorCode(),
                base.errorMessage(),
                base.terminalResultJson(),
                base.createdAt(),
                completedAt,
                completedAt);
    }

    /** Creates a user message entry using the canonical message codec. */
    static SessionEntry userEntry(
            String id, SessionKey key, String parentId, long revision, String text, Instant at) {
        return SessionEntry.message(
                id,
                key.sessionId(),
                parentId,
                revision,
                new UserMessage(List.of(TextContent.of(text)), at),
                at);
    }

    /** Creates a validated {@link StoredAttachment} with computed SHA-256 digest. */
    static StoredAttachment attachment(
            String id, MediaModality modality, String mimeType, String fileName, byte[] payload) {
        AttachmentRef ref = new AttachmentRef(
                id,
                modality,
                mimeType,
                fileName,
                payload.length,
                LocalPathHasher.sha256Hex(payload));
        return new StoredAttachment(ref, payload);
    }

    /** Creates a concise {@link ExecutionFence} token. */
    static ExecutionFence fence(String ownerId, long generation, Instant leaseUntil) {
        return new ExecutionFence(ownerId, generation, leaseUntil);
    }

    /** Creates a milestone journal draft with minimal JSON metadata. */
    static JournalEventDraft milestone(String eventType, String entryId) {
        return new JournalEventDraft(
                eventType, entryId, JsonObject.builder().put("event", eventType).build());
    }
}
