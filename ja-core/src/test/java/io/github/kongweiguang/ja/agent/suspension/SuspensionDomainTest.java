/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.suspension;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.store.transition.SuspensionTransitionRules;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.Tools;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for Ja 1.0 suspension states, batch invariants, request/answer symmetry,
 * user submission guards, argument redaction, and overdue projections.
 *
 * @author kongweiguang
 */
class SuspensionDomainTest {
    private static final SessionKey SESSION_KEY = SessionKey.of("session-1");
    private static final RunKey RUN_KEY = RunKey.of(SESSION_KEY, "run-1");
    private static final RunKey CHILD_KEY = RunKey.of(SessionKey.of("child-1"), "child-run-1");
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    /** Verifies SuspensionState transition matrix including READY -> CANCELLED and terminal guards. */
    @Test
    void verifiesSuspensionStateTransitions() {
        Set<SuspensionState> terminal = EnumSet.of(SuspensionState.CONSUMED, SuspensionState.CANCELLED);
        Map<SuspensionState, Set<SuspensionState>> expected = new EnumMap<>(SuspensionState.class);
        expected.put(
                SuspensionState.OPEN,
                EnumSet.of(SuspensionState.OPEN, SuspensionState.READY, SuspensionState.CANCELLED));
        expected.put(
                SuspensionState.READY,
                EnumSet.of(SuspensionState.READY, SuspensionState.CONSUMED, SuspensionState.CANCELLED));
        expected.put(SuspensionState.CONSUMED, EnumSet.of(SuspensionState.CONSUMED));
        expected.put(SuspensionState.CANCELLED, EnumSet.of(SuspensionState.CANCELLED));

        for (SuspensionState from : SuspensionState.values()) {
            assertEquals(terminal.contains(from), from.isTerminal());
            for (SuspensionState to : SuspensionState.values()) {
                boolean allowed = expected.get(from).contains(to);
                assertEquals(allowed, from.canTransitionTo(to), from + " -> " + to);
                if (!allowed) {
                    assertEquals(
                            JaErrorCode.INTERNAL_ERROR,
                            assertThrows(JaException.class, () -> from.transitionTo(to)).errorCode());
                }
            }
        }
    }

    /** Verifies ItemState allows leaving PENDING once and rejects transitions out of resolved states. */
    @Test
    void verifiesItemStateTransitions() {
        for (ItemState from : ItemState.values()) {
            assertEquals(from != ItemState.PENDING, from.isResolved());
            for (ItemState to : ItemState.values()) {
                boolean allowed = from == to || from == ItemState.PENDING;
                assertEquals(allowed, from.canTransitionTo(to), from + " -> " + to);
                if (!allowed) {
                    assertEquals(
                            JaErrorCode.INTERNAL_ERROR,
                            assertThrows(JaException.class, () -> from.transitionTo(to)).errorCode());
                }
            }
        }
    }

    /** Verifies request/answer kind symmetry across APPROVAL, USER_INPUT, and CHILD_WAIT. */
    @Test
    void enforcesRequestAnswerKindSymmetryAndBatchResolution() {
        ApprovalRequest approvalReq = new ApprovalRequest("call-1", "refund", Map.of(), "risk");
        InputRequest inputReq = new InputRequest("Confirm", "details", Map.of());
        ChildWaitRequest waitReq = new ChildWaitRequest(List.of(CHILD_KEY), true, NOW.plusSeconds(60L));

        ApprovalAnswer approvalAns = new ApprovalAnswer(true, "ok");
        InputSubmission inputAns = new InputSubmission(JsonMaps.of("ok", true));
        ChildWaitResult waitAns = new ChildWaitResult(
                List.of(new ChildOutcomeSummary(CHILD_KEY, RunState.COMPLETED, "done", null, null)),
                false);

        assertEquals(SuspensionKind.APPROVAL, approvalReq.kind());
        assertEquals(SuspensionKind.APPROVAL, approvalAns.kind());
        assertEquals(SuspensionKind.USER_INPUT, inputReq.kind());
        assertEquals(SuspensionKind.USER_INPUT, inputAns.kind());
        assertEquals(SuspensionKind.CHILD_WAIT, waitReq.kind());
        assertEquals(SuspensionKind.CHILD_WAIT, waitAns.kind());

        SuspensionItem item1 = new SuspensionItem(
                "item-1", 0, "b1:0", approvalReq, null, ItemState.ANSWERED, approvalAns, "u1", "op-1", NOW);
        SuspensionItem item2 = new SuspensionItem(
                "item-2", 1, null, inputReq, null, ItemState.PENDING, null, null, null, null);
        SuspensionItem item3 = new SuspensionItem(
                "item-3", 2, null, waitReq, null, ItemState.ANSWERED, waitAns, "sys", "op-3", NOW);

        assertEquals(SuspensionKind.APPROVAL, item1.kind());
        assertTrue(item1.isResolved());
        assertFalse(item2.isResolved());
        assertEquals(SuspensionKind.CHILD_WAIT, item3.kind());

        assertThrows(
                IllegalArgumentException.class,
                () -> new SuspensionItem(
                        "bad-1", 0, null, approvalReq, null, ItemState.ANSWERED, inputAns, "u1", "op", NOW));
        assertThrows(
                IllegalArgumentException.class,
                () -> new SuspensionItem(
                        "bad-2", 0, null, inputReq, null, ItemState.ANSWERED, waitAns, "u1", "op", NOW));
        assertThrows(
                IllegalArgumentException.class,
                () -> new SuspensionItem(
                        "bad-3", 0, null, waitReq, null, ItemState.ANSWERED, approvalAns, "u1", "op", NOW));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ChildWaitRequest(List.of(), true, null));

        SuspensionBatch openBatch = new SuspensionBatch(
                "b1", RUN_KEY, 0L, SuspensionState.OPEN, List.of(item1, item2), NOW, null);
        assertFalse(openBatch.allResolved());
        SuspensionBatch readyBatch = new SuspensionBatch(
                "b1", RUN_KEY, 1L, SuspensionState.READY, List.of(item1, item3), NOW, NOW);
        assertTrue(readyBatch.allResolved());
        assertThrows(
                IllegalArgumentException.class,
                () -> new SuspensionBatch("b1", RUN_KEY, 0L, SuspensionState.OPEN, List.of(), NOW, null));
    }

    /** Verifies external submission validation rejects system-only ChildWaitResult answers. */
    @Test
    void validateUserSubmissionRejectsChildWaitResult() {
        SuspensionSubmission approval = new SuspensionSubmission(
                "item-1", 0L, "op-1", "user-1", new ApprovalAnswer(true, "approved"));
        SuspensionSubmission input = new SuspensionSubmission(
                "item-2", 0L, "op-2", "user-1", new InputSubmission(Map.of()));
        SuspensionSubmission forgedChild = new SuspensionSubmission(
                "item-3", 0L, "op-3", "user-1", new ChildWaitResult(List.of(), false));

        assertDoesNotThrow(approval::validateUserSubmission);
        assertDoesNotThrow(input::validateUserSubmission);
        JaException rejected = assertThrows(JaException.class, forgedChild::validateUserSubmission);
        assertEquals(JaErrorCode.INVALID_ARGUMENT, rejected.errorCode());
    }

    /** Verifies DefaultApprovalArgumentProjector redacts sensitive keys and fails closed otherwise. */
    @Test
    void argumentProjectorRedactsSecretsAndAllowsOnlyExplicitScalars() {
        ToolCallContext ctx = new ToolCallContext(
                SESSION_KEY, RUN_KEY, "call-1", "exec-1", 0, null, null);
        AgentTool tool = Tools.define(
                "deploy",
                "deploy",
                JsonMaps.of("type", "object"),
                ToolFlags.defaults(),
                (c, args, cancel, sink) -> CompletableFuture.completedFuture(ToolResult.text("ok")));
        Map<String, Object> arguments = JsonMaps.builder()
                .put("apiKey", "sk-secret-123456")
                .put("authorizationHeader", "Bearer super-secret")
                .put("service", "billing-" + "x".repeat(300))
                .put("max_tokens", 128)
                .put("payload", JsonMaps.of("nested", "secret"))
                .put("tags", List.of())
                .build();

        Map<String, Object> strict = DefaultApprovalArgumentProjector.strictDefault().project(ctx, tool, arguments);
        assertEquals(DefaultApprovalArgumentProjector.REDACTED, JsonMaps.getString(strict, "apiKey"));
        assertEquals(DefaultApprovalArgumentProjector.REDACTED, JsonMaps.getString(strict, "authorizationHeader"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(strict, "service"), "type"));
        assertEquals("number", JsonMaps.getString(JsonMaps.getObject(strict, "max_tokens"), "type"));
        assertEquals("object", JsonMaps.getString(JsonMaps.getObject(strict, "payload"), "type"));
        assertEquals("array", JsonMaps.getString(JsonMaps.getObject(strict, "tags"), "type"));

        DefaultApprovalArgumentProjector allowlisted = DefaultApprovalArgumentProjector.withAllowedFields(
                Map.of("*", List.of("apiKey", "service", "payload")));
        Map<String, Object> projected = allowlisted.project(ctx, tool, arguments);
        // Sensitive keys are always redacted even when allowlisted.
        assertEquals(DefaultApprovalArgumentProjector.REDACTED, JsonMaps.getString(projected, "apiKey"));
        assertEquals(
                DefaultApprovalArgumentProjector.MAX_ALLOWLISTED_STRING_LENGTH,
                JsonMaps.getString(projected, "service").length());
        // Nested objects remain metadata-only even when allowlisted.
        assertEquals("object", JsonMaps.getString(JsonMaps.getObject(projected, "payload"), "type"));
    }

    /** Verifies DueSuspension exposes itemId and rejects missing or blank ownership fields. */
    @Test
    void dueSuspensionValidatesOwnershipAndExposesItemId() {
        SuspensionItem pending = new SuspensionItem(
                "item-due-1",
                0,
                null,
                new ApprovalRequest("call-1", "delete", Map.of(), "confirm"),
                NOW,
                ItemState.PENDING,
                null,
                null,
                null,
                null);
        DueSuspension due = new DueSuspension(RUN_KEY, "batch-1", pending);
        assertEquals("item-due-1", due.itemId());
        assertThrows(NullPointerException.class, () -> new DueSuspension(null, "batch-1", pending));
        assertThrows(JaException.class, () -> new DueSuspension(RUN_KEY, " ", pending));
        assertThrows(NullPointerException.class, () -> new DueSuspension(RUN_KEY, "batch-1", null));
    }

    /** Verifies Set arguments respect redaction floor and numeric idempotency works across representations. */
    @Test
    void projectorHandlesSetsAndTransitionRulesUseCanonicalNumericEquality() {
        ToolCallContext ctx = new ToolCallContext(
                SESSION_KEY, RUN_KEY, "call-set", "exec-set", 0, null, null);
        AgentTool tool = Tools.define(
                "notify", "notify", JsonMaps.of("type", "object"), ToolFlags.defaults(),
                (c, args, cancel, sink) -> CompletableFuture.completedFuture(ToolResult.text("ok")));
        Map<String, Object> rawArgs = Map.of(
                "allowedSet", Set.of("Bearer sk-secret"),
                "otherSet", Set.of("a", "b"));
        DefaultApprovalArgumentProjector projector = DefaultApprovalArgumentProjector.withAllowedFields(
                Map.of("notify", List.of("allowedSet")));
        Map<String, Object> projected = projector.project(ctx, tool, rawArgs);
        assertEquals("array", JsonMaps.getString(JsonMaps.getObject(projected, "allowedSet"), "type"));
        assertEquals("array", JsonMaps.getString(JsonMaps.getObject(projected, "otherSet"), "type"));
        assertEquals(2L, JsonMaps.getLong(JsonMaps.getObject(projected, "otherSet"), "length"));

        SuspensionItem item = new SuspensionItem(
                "item-num", 0, null, new InputRequest("Amount", "enter", Map.of()),
                NOW.plusSeconds(60), ItemState.ANSWERED,
                new InputSubmission(Map.of("amount", 10L)),
                "alice", "op-num", NOW);
        SuspensionBatch batch = new SuspensionBatch(
                "b-num", RUN_KEY, 1L, SuspensionState.READY, List.of(item), NOW, NOW);
        SuspensionSubmitResult replayDecimal = SuspensionTransitionRules.applySubmit(
                RUN_KEY, "b-num", batch,
                new SuspensionSubmission("item-num", 0L, "op-num", "alice",
                        new InputSubmission(Map.of("amount", new BigDecimal("10.00")))),
                NOW);
        assertTrue(replayDecimal.idempotentReplay());
        SuspensionSubmitResult replayBigDecimalInt = SuspensionTransitionRules.applySubmit(
                RUN_KEY, "b-num", batch,
                new SuspensionSubmission("item-num", 0L, "op-num", "alice",
                        new InputSubmission(Map.of("amount", BigDecimal.TEN))),
                NOW);
        assertTrue(replayBigDecimalInt.idempotentReplay());
    }
}
