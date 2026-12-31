/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.profile.AccessScope;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.CancellationIntent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.memory.SessionStoreJson;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.subrun.ChildRunRequest;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalConstraints;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompatibilityProfile;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.math.BigDecimal;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying strict canonical JSON codec round-trips and fail-closed validation.
 *
 * @author kongweiguang
 */
class StoreCodecTest {
    private static final Instant T0 = Instant.parse("2026-12-22T12:00:00Z");

    /** Verifies {@code ToolCall.thoughtSignature} round-trips and is omitted when null. */
    @Test
    void messageCodecThoughtSignatureRoundTripAndLegacyOmission() {
        ToolCall signed = new ToolCall(
                "tc-1", "search", JsonMaps.of("q", "ja"), null, "sig-opaque-123");
        AssistantMessage withSig = new AssistantMessage(
                List.of(signed),
                "google-gemini",
                "google",
                "gemini-2.5-pro",
                "resp-1",
                Usage.ZERO,
                StopReason.TOOL_USE,
                null,
                T0,
                Duration.ofMillis(120));

        Map<String, Object> encoded = MessageCodec.toJson(withSig);
        Map<String, Object> block = firstObject(encoded, "content");
        assertEquals("sig-opaque-123", JsonMaps.getString(block, "thoughtSignature"));

        AssistantMessage decoded = (AssistantMessage) MessageCodec.fromJson(encoded);
        ToolCall decodedCall = (ToolCall) decoded.content().getFirst();
        assertEquals("sig-opaque-123", decodedCall.thoughtSignature());

        ToolCall unsigned = ToolCall.of("tc-2", "search", Map.of());
        AssistantMessage withoutSig = new AssistantMessage(
                List.of(unsigned),
                "openai",
                "openai",
                "gpt-4o",
                "resp-2",
                Usage.ZERO,
                StopReason.TOOL_USE,
                null,
                T0,
                Duration.ofMillis(80));
        Map<String, Object> encodedUnsigned = MessageCodec.toJson(withoutSig);
        Map<String, Object> unsignedBlock = firstObject(encodedUnsigned, "content");
        assertFalse(unsignedBlock.containsKey("thoughtSignature"));

        AssistantMessage decodedUnsigned = (AssistantMessage) MessageCodec.fromJson(encodedUnsigned);
        assertNull(((ToolCall) decodedUnsigned.content().getFirst()).thoughtSignature());
    }

    /** Verifies {@code ToolCall.thoughtSignature} round-trips inside {@code ToolResult} content blocks. */
    @Test
    void storeRecordCodecToolResultThoughtSignatureRoundTrip() {
        ToolCall signed = new ToolCall("tc-1", "calc", Map.of(), null, "sig-res-9");
        ToolResult result = new ToolResult(List.of(signed), null, false, false, Duration.ofMillis(5));
        Map<String, Object> json = StoreRecordCodec.toolResultToJson(result);
        Map<String, Object> block = firstObject(json, "content");
        assertEquals("sig-res-9", JsonMaps.getString(block, "thoughtSignature"));
        ToolResult decoded = StoreRecordCodec.toolResultFromJson(json);
        assertEquals("sig-res-9", ((ToolCall) decoded.content().getFirst()).thoughtSignature());
    }

    /** Verifies {@code RunProfileSnapshot.maxTokens} and {@code temperature} round-trip and tolerate absence. */
    @Test
    void runProfileSnapshotSamplingOverridesRoundTripAndLegacyFallback() {
        SessionKey sessionKey = new SessionKey("t", "u", "s");
        ModelRef model = ModelRef.mock("mock-model");
        RunProfileSnapshot snapshot = new RunProfileSnapshot(
                "prof-1",
                "1.0",
                "fp-1",
                sessionKey,
                model,
                List.of(model),
                Set.of("tool_a"),
                Set.of("srv-1"),
                RunBudget.unlimited(),
                ToolExecutionPolicy.defaults(),
                LoopGuardPolicy.defaults(),
                PromptCachePolicy.off(),
                ThinkingLevel.MEDIUM,
                SubRunPolicy.defaults(),
                "contract-1",
                4096,
                0.35,
                AccessScope.only(Set.of("tool_a")),
                AccessScope.only(Set.of("srv-1")),
                null,
                ApprovalConstraints.none(),
                null,
                "v3");

        Map<String, Object> json = StoreRecordCodec.runProfileSnapshotToJson(snapshot);
        assertEquals(4096, JsonMaps.getInt(json, "maxTokens"));
        RunProfileSnapshot decoded = StoreRecordCodec.runProfileSnapshotFromJson(json);
        assertEquals(4096, decoded.maxTokens());
        assertEquals(0.35, decoded.temperature());

        // Legacy JSON omitting maxTokens and temperature decodes them as null.
        Map<String, Object> legacy = withoutKeys(json, "maxTokens", "temperature");
        RunProfileSnapshot decodedLegacy = StoreRecordCodec.runProfileSnapshotFromJson(legacy);
        assertNull(decodedLegacy.maxTokens());
        assertNull(decodedLegacy.temperature());

        // Non-numeric temperature fails fast.
        Map<String, Object> badTemp = withField(json, "temperature", "hot");
        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(badTemp));
    }

    /** Verifies {@code RunBudget.costPolicy} round-trips and rejects absent or unknown values. */
    @Test
    void runBudgetCostPolicyRoundTripAndRequiredValidation() {
        RunBudget budget = RunBudget.builder()
                .maxCost(new MoneyAmount(new BigDecimal("1.50"), "USD"))
                .costPolicy(CostPolicy.REQUIRE_PRICING)
                .build();
        Map<String, Object> json = StoreRecordCodec.runBudgetToJson(budget);
        assertEquals("REQUIRE_PRICING", JsonMaps.getString(json, "costPolicy"));
        assertEquals(CostPolicy.REQUIRE_PRICING, StoreRecordCodec.runBudgetFromJson(json).costPolicy());

        Map<String, Object> missing = withoutKeys(json, "costPolicy");
        assertThrows(JaException.class, () -> StoreRecordCodec.runBudgetFromJson(missing));

        Map<String, Object> invalid = withField(json, "costPolicy", "UNKNOWN_POLICY");
        assertThrows(JaException.class, () -> StoreRecordCodec.runBudgetFromJson(invalid));
    }

    /** Verifies {@code ToolOrigin}, top-level {@code projectedResult}, and fail-closed missing {@code origin}. */
    @Test
    void toolOriginProjectedResultAndToolIntentFailClosed() {
        for (ToolOrigin origin : List.of(
                ToolOrigin.local(),
                ToolOrigin.extension("workspace-ext"),
                ToolOrigin.mcp("github-mcp", "create_issue"))) {
            Map<String, Object> encoded = StoreRecordCodec.toolOriginToJson(origin);
            assertEquals(origin, StoreRecordCodec.toolOriginFromJson(encoded));
        }

        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.toolOriginFromJson(JsonMaps.of("kind", "BOGUS")));

        RunKey runKey = RunKey.of(new SessionKey("t", "u", "s"), "r1");
        ToolOrigin mcpOrigin = ToolOrigin.mcp("billing-srv", "refund");
        ToolResult rawResult = ToolResult.text("full receipt");
        ToolResult projected = ToolResult.text("safe bounded summary");
        ToolIntent intent = new ToolIntent(
                runKey, "b1", 0, "tc-1", "custom_alias", Map.of(), "fp-1",
                ReplayPolicy.NEVER, "ek-1", ToolIntentState.SUCCEEDED, 1, 1L,
                rawResult, null, null, T0, mcpOrigin, projected);
        Map<String, Object> encodedIntent = StoreRecordCodec.toolIntentToJson(intent);
        assertTrue(encodedIntent.containsKey("projectedResult"));
        assertFalse(JsonMaps.getObject(encodedIntent, "result").containsKey("projectedResult"));

        ToolIntent decodedIntent = StoreRecordCodec.toolIntentFromJson(encodedIntent);
        assertEquals(mcpOrigin, decodedIntent.origin());
        assertEquals(rawResult, decodedIntent.result());
        assertEquals(projected, decodedIntent.projectedResult());

        Map<String, Object> missingOrigin = withoutKeys(encodedIntent, "origin");
        assertThrows(JaException.class, () -> StoreRecordCodec.toolIntentFromJson(missingOrigin));
    }

    /** Verifies canonical required fields fail closed when omitted from persisted JSON payloads. */
    @Test
    void requiredCanonicalCodecFieldsFailClosedWhenOmitted() {
        SessionKey sessionKey = new SessionKey("t", "u", "strict-fields");
        RunKey runKey = RunKey.of(sessionKey, "r-strict");
        ModelRef model = ModelRef.mock("model");
        RunProfile profile = RunProfile.defaults("p", model);
        RunProfileSnapshot profileSnapshot = RunProfileSnapshot.fromProfile(
                profile, "1.0", RunFingerprints.profile(profile), sessionKey);

        Map<String, Object> profileJson = StoreRecordCodec.runProfileSnapshotToJson(profileSnapshot);
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.runProfileSnapshotFromJson(
                        withoutKeys(profileJson, "approvalConstraints")));

        Map<String, Object> cacheJson = StoreRecordCodec.promptCachePolicyToJson(PromptCachePolicy.off());
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.promptCachePolicyFromJson(
                        withoutKeys(cacheJson, "stableToolPrefixCount")));

        Map<String, Object> subRunJson = StoreRecordCodec.subRunPolicyToJson(SubRunPolicy.defaults());
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.subRunPolicyFromJson(
                        withoutKeys(subRunJson, "forwardChildLiveEvents")));

        TurnSnapshot turn = new TurnSnapshot(
                0, "a-1", model, "fp", false, 0, Set.of("read"), true, Set.of("deferred"));
        Map<String, Object> turnJson = StoreRecordCodec.turnSnapshotToJson(turn);
        assertEquals(turn, StoreRecordCodec.turnSnapshotFromJson(turnJson));
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.turnSnapshotFromJson(
                        withoutKeys(turnJson, "returnDirectRequested")));
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.turnSnapshotFromJson(
                        withoutKeys(turnJson, "deferredCandidateTools")));

        RunCheckpoint checkpoint = new RunCheckpoint(
                runKey, 1L, ExecutionPhase.CALL_MODEL, 0, null, null, null,
                profileSnapshot, turn, RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of("tool_x"));
        Map<String, Object> checkpointJson = StoreRecordCodec.runCheckpointToJson(checkpoint);
        assertEquals(List.of("tool_x"),
                StoreRecordCodec.runCheckpointFromJson(checkpointJson).discoveredTools());
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.runCheckpointFromJson(
                        withoutKeys(checkpointJson, "discoveredTools")));
    }

    /** Verifies {@link JournalEventDraft} rejects streaming deltas and live-only events across all stores. */
    @Test
    void journalEventDraftRejectsStreamingAndLiveOnlyEvents() {
        for (String forbidden : List.of(
                "delta",
                "token_delta",
                "assistant.token_delta",
                "token.delta",
                "text_delta",
                "text.delta",
                "thinking_delta",
                "thinking.delta",
                "message_delta",
                "message.delta",
                "tool.execution_update",
                "sub_run.event_forwarded")) {
            assertThrows(
                    JaException.class,
                    () -> new JournalEventDraft(forbidden, null, Map.of()),
                    () -> "Expected rejection for streaming event type: " + forbidden);
        }
        JournalEventDraft milestone = new JournalEventDraft("run.started", "e-1", Map.of());
        assertEquals("run.started", milestone.eventType());
    }

    /** Verifies {@code CancellationIntent} round-trips standalone and inside {@code StoredRun}. */
    @Test
    void cancellationIntentAndStoredRunRoundTripAndLegacyFallback() {
        CancellationIntent cancel = new CancellationIntent("cancel-op-1", "alice", "stop now", T0);
        Map<String, Object> encodedCancel = StoreRecordCodec.cancellationIntentToJson(cancel);
        assertEquals(cancel, StoreRecordCodec.cancellationIntentFromJson(encodedCancel));

        SessionKey sessionKey = new SessionKey("t", "u", "s");
        ModelRef model = ModelRef.mock("mock-model");
        RunProfileSnapshot profile = new RunProfileSnapshot(
                "prof", "1.0", "fp", sessionKey, model, List.of(model), Set.of(), Set.of(),
                RunBudget.unlimited(), ToolExecutionPolicy.defaults(), LoopGuardPolicy.defaults(),
                PromptCachePolicy.off(), ThinkingLevel.LOW, SubRunPolicy.defaults(), null,
                null, null, AccessScope.all(), AccessScope.all(), null,
                ApprovalConstraints.none(), null, "v3");
        StoredRun run = new StoredRun(
                RunKey.of(sessionKey, "r1"), RunState.RUNNING, ExecutionPhase.CALL_MODEL, 1L, null,
                null, null, profile, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null, cancel);
        Map<String, Object> encodedRun = StoreRecordCodec.runToJson(run);
        StoredRun decoded = StoreRecordCodec.runFromJson(encodedRun);
        assertEquals(cancel, decoded.cancellation());

        Map<String, Object> legacyRun = withoutKeys(encodedRun, "cancellation");
        assertNull(StoreRecordCodec.runFromJson(legacyRun).cancellation());
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.cancellationIntentFromJson(withoutKeys(encodedCancel, "actor")));
    }

    /** Verifies numeric and nested extraBodyParams round-trip through JSONL and canonical fingerprints. */
    @Test
    void compatibilityProfileNumericNestedRoundTripAndFingerprint() {
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("intVal", 1);
        nested.put("longVal", 42L);
        nested.put("decVal", new BigDecimal("1.50"));
        nested.put("listVal", List.of(1, 2L, new BigDecimal("3.0"), Map.of("k", "v")));
        CompatibilityProfile originalCompat = new CompatibilityProfile(
                true,
                true,
                false,
                "reasoning_content",
                Map.of("X-Tenant", "secret-header-value"),
                nested);
        ModelRef originalModel = new ModelRef(
                "custom",
                "m1",
                ModelApi.OPENAI_COMPLETIONS,
                URI.create("https://gateway.example/v1/chat/completions"),
                "CRED_1",
                originalCompat,
                ModelCapabilities.conservative());

        Map<String, Object> encodedModel = StoreRecordCodec.modelRefToJson(originalModel);
        ModelRef decodedModel = StoreRecordCodec.modelRefFromJson(encodedModel);
        assertEquals(originalCompat, decodedModel.compatibility());
        assertEquals(originalCompat.hashCode(), decodedModel.compatibility().hashCode());

        // Persist and reload through InMemoryAgentStore to confirm store round-trip equality.
        InMemoryAgentStore store = new InMemoryAgentStore(Clock.fixed(T0, ZoneOffset.UTC));
        SessionKey sessionKey = new SessionKey("t", "u", "s-compat");
        RunKey runKey = RunKey.of(sessionKey, "r-compat");
        store.create(sessionKey, "compat", Map.of());
        RunProfile profile = RunProfile.defaults("default", originalModel);
        String fp = RunFingerprints.profile(profile);
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(profile, "1.0", fp, sessionKey);
        ExecutionFence fence = new ExecutionFence("owner-1", 0L, T0.plusSeconds(60));
        StoredRun run = new StoredRun(
                runKey, RunState.ACCEPTED, ExecutionPhase.PREPARE_TURN, 0L, fence,
                null, null, snapshot, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null, null);
        RunCheckpoint checkpoint = new RunCheckpoint(
                runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, null, null, null,
                snapshot, TurnSnapshot.initial(0), RunAccounting.ZERO,
                OutputProgress.none(), PendingQueues.empty(), List.of());
        store.start(new StartRunCommand(
                sessionKey, 0L, null, EntryBatch.of(List.of()), run, checkpoint,
                "op-compat", "req-fp", fence, List.of()));

        ModelRef recoveredModel = store.findRun(runKey).orElseThrow().profile().defaultModel();
        assertEquals(originalCompat, recoveredModel.compatibility());
        assertEquals(originalCompat.hashCode(), recoveredModel.compatibility().hashCode());

        // Fingerprints cover header values (via SHA-256), header names, params, and capabilities.
        CompatibilityProfile sameHeaderNameDiffValue = new CompatibilityProfile(
                true, true, false, "reasoning_content",
                Map.of("X-Tenant", "different-secret-value"), nested);
        CompatibilityProfile canonicalNumericCopy = new CompatibilityProfile(
                true, true, false, "reasoning_content",
                Map.of("X-Tenant", "secret-header-value"),
                Map.of(
                        "intVal", 1L,
                        "longVal", new BigDecimal("42.0"),
                        "decVal", new BigDecimal("1.5"),
                        "listVal", List.of(1L, 2, new BigDecimal("3"), Map.of("k", "v"))));
        CompatibilityProfile differentHeaderName = new CompatibilityProfile(
                true, true, false, "reasoning_content",
                Map.of("X-Other", "secret-header-value"), nested);

        assertNotEquals(fp, RunFingerprints.profile(RunProfile.defaults(
                "default",
                new ModelRef("custom", "m1", ModelApi.OPENAI_COMPLETIONS,
                        originalModel.endpoint(), "CRED_1",
                        sameHeaderNameDiffValue, ModelCapabilities.conservative()))));
        assertEquals(fp, RunFingerprints.profile(RunProfile.defaults(
                "default",
                new ModelRef("custom", "m1", ModelApi.OPENAI_COMPLETIONS,
                        originalModel.endpoint(), "CRED_1",
                        canonicalNumericCopy, ModelCapabilities.conservative()))));
        assertNotEquals(fp, RunFingerprints.profile(RunProfile.defaults(
                "default",
                new ModelRef("custom", "m1", ModelApi.OPENAI_COMPLETIONS,
                        originalModel.endpoint(), "CRED_1",
                        differentHeaderName, ModelCapabilities.conservative()))));
        assertNotEquals(fp, RunFingerprints.profile(RunProfile.defaults(
                "default",
                new ModelRef("custom", "m1", ModelApi.OPENAI_COMPLETIONS,
                        originalModel.endpoint(), "CRED_1",
                        originalCompat, ModelCapabilities.textOnly()))));
    }

    /** Verifies dynamic v3 snapshot fields round-trip and legacy v2 JSON retains its meaning. */
    @Test
    void dynamicProfileSnapshotRoundTripAndLegacyFallback() {
        SessionKey sessionKey = new SessionKey("t", "u", "dynamic");
        ModelRef model = ModelRef.mock("model");
        ContextPolicy contextPolicy = new ContextPolicy(
                new ContextBudget(2_000, 200, 0.75, 3),
                false,
                10,
                100,
                0.50,
                20,
                300,
                2,
                false,
                false,
                2);
        ApprovalConstraints approvals = ApprovalConstraints.builder()
                .timeout(Duration.ofSeconds(10))
                .toolTimeout("read", Duration.ofSeconds(3))
                .requireTool("write")
                .revision("approval-v1")
                .build();
        RunProfile dynamic = RunProfile.builder("dynamic", model)
                .version("v3")
                .toolScope(AccessScope.none())
                .mcpServerScope(AccessScope.only(Set.of("srv")))
                .contextPolicy(contextPolicy)
                .approvalConstraints(approvals)
                .maxTurns(9)
                .build();
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(
                dynamic,
                "v3",
                RunFingerprints.profile(dynamic),
                sessionKey,
                128,
                0.25);

        Map<String, Object> encoded = StoreRecordCodec.runProfileSnapshotToJson(snapshot);
        RunProfileSnapshot decoded = StoreRecordCodec.runProfileSnapshotFromJson(encoded);
        assertEquals(AccessScope.none(), decoded.toolScope());
        assertEquals(AccessScope.only(Set.of("srv")), decoded.mcpServerScope());
        assertEquals(contextPolicy, decoded.contextPolicy());
        assertEquals(approvals, decoded.approvalConstraints());
        assertEquals(9, decoded.maxTurns());
        assertEquals("v3", decoded.fingerprintVersion());
        assertTrue(RunFingerprints.matches(dynamic, decoded));
        assertEquals(
                AccessScope.only(Set.of("a", "b")),
                StoreRecordCodec.accessScopeFromJson(StoreRecordCodec.accessScopeToJson(
                        AccessScope.only(Set.of("b", "a")))));

        // Legacy snapshots omitting required v3 scope or fingerprintVersion fields fail fast.
        Map<String, Object> missingScopes = withoutKeys(encoded, "toolScope");
        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(missingScopes));
        Map<String, Object> missingMcpScope = withoutKeys(encoded, "mcpServerScope");
        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(missingMcpScope));
        Map<String, Object> missingVersion = withoutKeys(encoded, "fingerprintVersion");
        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(missingVersion));
    }

    /** Verifies malformed dynamic fields fail as protocol errors instead of widening scopes. */
    @Test
    void malformedDynamicProfileFieldsAreRejected() {
        SessionKey sessionKey = new SessionKey("t", "u", "malformed");
        ModelRef model = ModelRef.mock("model");
        RunProfile profile = RunProfile.defaults("p", model);
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(
                profile, "1.0", RunFingerprints.profile(profile), sessionKey);
        Map<String, Object> encoded = StoreRecordCodec.runProfileSnapshotToJson(snapshot);

        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(
                withField(encoded, "toolScope", "NONE")));
        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(
                withField(encoded, "maxTurns", 0)));
        assertThrows(JaException.class, () -> StoreRecordCodec.runProfileSnapshotFromJson(
                withField(encoded, "fingerprintVersion", " ")));
        assertThrows(JaException.class, () -> StoreRecordCodec.accessScopeFromJson(
                JsonMaps.of("mode", "ONLY", "allowedIds", List.of())));
        Map<String, Object> approvals = StoreRecordCodec.approvalConstraintsToJson(
                ApprovalConstraints.builder().timeout(Duration.ofSeconds(1)).build());
        assertThrows(JaException.class, () -> StoreRecordCodec.approvalConstraintsFromJson(
                withField(approvals, "timeout", "not-a-duration")));
    }

    /** Verifies v3 sensitivity and caller-only fingerprint determinism across collection order. */
    @Test
    void dynamicAndCallerFingerprintsAreCanonicalAndSensitive() {
        ModelRef model = ModelRef.mock("model");
        RunProfile base = RunProfile.builder("p", model).build();
        RunProfile denied = RunProfile.builder("p", model)
                .toolScope(AccessScope.none())
                .build();
        assertNotEquals(RunFingerprints.profile(base), RunFingerprints.profile(denied));
        assertNotEquals(
                RunFingerprints.profile(base),
                RunFingerprints.profile(RunProfile.builder("p", model).version("v2").build()));

        Map<String, String> firstMetadata = new LinkedHashMap<>();
        firstMetadata.put("z", "last");
        firstMetadata.put("a", "first");
        Map<String, String> secondMetadata = new LinkedHashMap<>();
        secondMetadata.put("a", "first");
        secondMetadata.put("z", "last");
        Set<String> firstTools = new LinkedHashSet<>(List.of("b", "a"));
        Set<String> secondTools = new LinkedHashSet<>(List.of("a", "b"));
        RunOptions firstOptions = RunOptions.builder()
                .toolAllowlist(firstTools)
                .metadata(firstMetadata)
                .build();
        RunOptions secondOptions = RunOptions.builder()
                .toolAllowlist(secondTools)
                .metadata(secondMetadata)
                .build();
        UserMessage message = UserMessage.text("hello");
        String first = RunFingerprints.callerRequest(
                "p", firstOptions, OutputProgress.none(), message, firstMetadata);
        String second = RunFingerprints.callerRequest(
                "p", secondOptions, OutputProgress.none(), message, secondMetadata);
        assertEquals(first, second);
        assertEquals(
                RunFingerprints.callerRequest("p", null, null, message, null),
                RunFingerprints.callerRequest(
                        "p", RunOptions.empty(), OutputProgress.none(), message, Map.of()));

        RunKey parent = RunKey.of(new SessionKey("t", "u", "s"), "parent");
        ChildRunRequest<?> child = ChildRunRequest.withProfile("p", "task");
        assertEquals(
                RunFingerprints.callerChild(parent, child),
                RunFingerprints.callerChild(parent, ChildRunRequest.withProfile("p", "task")));
        assertNotEquals(
                RunFingerprints.callerChild(parent, child),
                RunFingerprints.callerChild(parent, ChildRunRequest.isolated("task")));
    }

    /** Verifies integral BigDecimal decoding, writer parity, and SessionStoreJson PROTOCOL_ERROR mapping. */
    @Test
    void decodesCanonicalNumericMapsAndReportsProtocolErrorsOnCorruptJsonl() {
        Usage usage = new Usage(12L, 34L, 5L, 2L, 0L, 46L);
        Map<String, Object> canonicalUsage = JsonMaps.canonicalObject(MessageCodec.usageToJson(usage));
        assertEquals(usage, MessageCodec.usageFromJson(canonicalUsage));

        Map<String, Object> fractionalUsage = withField(MessageCodec.usageToJson(usage), "inputTokens", new BigDecimal("1.5"));
        assertEquals(
                io.github.kongweiguang.ja.ai.error.JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> MessageCodec.usageFromJson(fractionalUsage)).errorCode());

        ToolCall call = ToolCall.of("tc-big", "pay", Map.of("amount", BigDecimal.TEN));
        AssistantMessage msg = new AssistantMessage(
                List.of(call), "openai", "openai", "gpt-4o", "r1",
                Usage.ZERO, StopReason.TOOL_USE, null, T0, Duration.ofMillis(10));
        assertEquals(MessageCodec.toJson(msg), MessageCodec.toJson(msg, ref -> {
            throw new AssertionError("No attachments expected");
        }));

        assertEquals(
                io.github.kongweiguang.ja.ai.error.JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> SessionStoreJson.requiredLong(
                        Map.of("seq", new BigDecimal("1.5")), "seq")).errorCode());
        assertEquals(
                io.github.kongweiguang.ja.ai.error.JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> SessionStoreJson.optionalLong(
                        Map.of("seq", new BigDecimal("2.5")), "seq")).errorCode());
        assertEquals(
                io.github.kongweiguang.ja.ai.error.JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> SessionStoreJson.optionalBoolean(
                        Map.of("clear", "yes"), "clear")).errorCode());
        assertEquals(
                io.github.kongweiguang.ja.ai.error.JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> SessionStoreJson.parseLineNode(
                        "{\"kind\":\"session\"}{\"kind\":\"snapshot\"}")).errorCode());

        SessionKey key = new SessionKey("t-replay", "u-replay", "s-replay");
        io.github.kongweiguang.ja.agent.store.memory.SessionState created =
                io.github.kongweiguang.ja.agent.store.memory.SessionState.create(
                        key, "replay", Map.of("k", "v"), java.time.Clock.fixed(T0, java.time.ZoneOffset.UTC));
        io.github.kongweiguang.ja.agent.store.RunCommand cmd =
                new io.github.kongweiguang.ja.agent.store.RunCommand(
                        "cmd-1",
                        RunKey.of(key, "run-1"),
                        io.github.kongweiguang.ja.agent.store.RunCommandKind.STEER,
                        "op-cmd-1",
                        UserMessage.text("focus"),
                        "operator",
                        "adjust",
                        T0,
                        null);
        List<String> lines = List.of(
                SessionStoreJson.sessionLine(created.snapshot()),
                SessionStoreJson.runCommandLine(cmd));
        io.github.kongweiguang.ja.agent.store.memory.SessionState replayed =
                SessionStoreJson.replayLines(lines, "test", java.time.Clock.fixed(T0, java.time.ZoneOffset.UTC));
        assertEquals(created.snapshot(), replayed.snapshot());
        assertEquals(1, replayed.pollPendingCommands(
                RunKey.of(key, "run-1"),
                io.github.kongweiguang.ja.agent.store.RunCommandKind.STEER,
                10).size());
    }

    /** Returns the first object element of a nested JSON array field. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> firstObject(Map<String, Object> object, String key) {
        return (Map<String, Object>) JsonMaps.getList(object, key).getFirst();
    }

    /** Returns a copy of {@code object} omitting the specified keys. */
    private static Map<String, Object> withoutKeys(Map<String, Object> object, String... keysToRemove) {
        Map<String, Object> copy = new LinkedHashMap<>(object);
        for (String key : keysToRemove) {
            copy.remove(key);
        }
        return JsonMaps.copyObject(copy);
    }

    /** Returns a copy of {@code object} with one field replaced. */
    private static Map<String, Object> withField(Map<String, Object> object, String key, Object value) {
        Map<String, Object> copy = new LinkedHashMap<>(object);
        copy.put(key, value);
        return JsonMaps.copyObject(copy);
    }
}
