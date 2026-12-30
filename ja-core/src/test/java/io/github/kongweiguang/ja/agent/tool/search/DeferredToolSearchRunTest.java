/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.AgentSession;
import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.execution.internal.PreparedToolBatch;
import io.github.kongweiguang.ja.agent.execution.internal.ToolBatchPreflight;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.output.OutputContracts;
import io.github.kongweiguang.ja.agent.output.ToolFallbackStrategy;
import io.github.kongweiguang.ja.agent.phase9.Phase9TestFixtures;
import io.github.kongweiguang.ja.agent.profile.AccessScope;
import io.github.kongweiguang.ja.agent.profile.InMemoryRunProfileRegistry;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.profile.TurnPlan;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.codec.StoreRecordCodec;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.Tools;
import io.github.kongweiguang.ja.agent.tool.internal.NetworkntJsonSchemaValidator;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.provider.AnthropicMessagesProvider;
import io.github.kongweiguang.ja.ai.spi.HttpRequestSpec;
import io.github.kongweiguang.ja.ai.spi.HttpResponseSpec;
import io.github.kongweiguang.ja.ai.spi.HttpTransport;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.spi.SseEvent;
import io.github.kongweiguang.ja.ai.spi.SseEventListener;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.ModelEventSink;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * End-to-end integration tests for deferred tool discovery, prompt-cache prefix invariance,
 * deferred preflight diagnostics, checkpoint durability across suspension and compaction, and
 * {@link AccessScope} narrowing.
 *
 * @author kongweiguang
 */
class DeferredToolSearchRunTest {
    /**
     * Verifies that enabling tool search with zero deferred tools omits {@code tool_search}
     * completely so baseline prompts pay zero extra token overhead.
     */
    @Test
    void zeroDeferredToolsOmitsToolSearchCompletely() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueText("No deferred tools needed");
        AgentTool betaEager = eagerTool("beta_eager", "Beta eager tool", args -> "beta");
        AgentTool alphaEager = eagerTool("alpha_eager", "Alpha eager tool", args -> "alpha");

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .tool(betaEager)
                .tool(alphaEager)
                .build()) {
            assertTrue(runtime.toolSearchOptions().enabled());
            AgentSession session = runtime.openSession();
            AgentResult<String> result = Phase9TestFixtures.await(session.prompt("hello"));

            assertEquals(RunState.COMPLETED, result.state());
            assertEquals(1, provider.recordedRequests().size());
            CompletionRequest request = provider.recordedRequests().getFirst();
            assertEquals(List.of("alpha_eager", "beta_eager"), toolNames(request));
            assertEquals(
                    PromptCachePolicy.DEFAULT_STABLE_TOOL_PREFIX_COUNT,
                    request.cachePolicy().stableToolPrefixCount());
        }
    }

    /**
     * Verifies multi-turn discovery appends tools strictly in first-discovery order after the
     * alphabetically sorted eager prefix and keeps Anthropic's {@code cache_control} breakpoint
     * anchored on the final eager tool across turns.
     */
    @Test
    void deferredToolSearchLifecyclePreservesStablePrefixAndAnthropicCacheBreakpoint()
            throws Exception {
        AtomicInteger invoiceCalls = new AtomicInteger();
        AtomicInteger shippingCalls = new AtomicInteger();

        AgentTool zetaEager = eagerTool("zeta_eager", "General status check", args -> "ok");
        AgentTool alphaEager = eagerTool("alpha_eager", "Echo helper", args -> "echo");
        AgentTool zetaInvoice = deferredTool(
                "zeta_invoice_lookup",
                "Lookup customer billing invoice receipts",
                Set.of("billing", "invoice"),
                args -> {
                    invoiceCalls.incrementAndGet();
                    return "invoice-9001";
                });
        AgentTool alphaShipping = deferredTool(
                "alpha_shipping_track",
                "Track parcel shipment delivery carrier",
                Set.of("shipping", "logistics"),
                args -> {
                    shippingCalls.incrementAndGet();
                    return "shipment-42";
                });

        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCall(
                        "call-search-1",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "invoice billing").put("limit", 1).build())
                .enqueueToolCall(
                        "call-search-2",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "shipping carrier").put("limit", 1).build())
                .enqueueToolCalls(
                        StopReason.TOOL_USE,
                        ToolCall.of("call-inv", "zeta_invoice_lookup", JsonObject.empty()),
                        ToolCall.of("call-ship", "alpha_shipping_track", JsonObject.empty()))
                .enqueueText("Invoice and shipment retrieved");

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .promptCachePolicy(PromptCachePolicy.ephemeral("tenant-cache"))
                .tool(zetaEager)
                .tool(alphaEager)
                .tool(zetaInvoice)
                .tool(alphaShipping)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentResult<String> result = Phase9TestFixtures.await(
                    session.prompt("Check my invoice and shipment"));

            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("Invoice and shipment retrieved", result.finalMessage().text());
            assertEquals(1, invoiceCalls.get());
            assertEquals(1, shippingCalls.get());

            List<CompletionRequest> requests = provider.recordedRequests();
            assertEquals(4, requests.size());

            // Turn 1: eager tools + tool_search sorted alphabetically; prefix anchored at 3 even on Turn 0.
            assertEquals(
                    List.of("alpha_eager", "tool_search", "zeta_eager"),
                    toolNames(requests.get(0)));
            assertEquals(3, requests.get(0).cachePolicy().stableToolPrefixCount());

            // Turn 2: first discovered tool appended after eager prefix; breakpoint pinned at 3.
            assertEquals(
                    List.of("alpha_eager", "tool_search", "zeta_eager", "zeta_invoice_lookup"),
                    toolNames(requests.get(1)));
            assertEquals(3, requests.get(1).cachePolicy().stableToolPrefixCount());

            // Turn 3: second discovered tool appended AFTER first (never re-sorted alphabetically).
            assertEquals(
                    List.of(
                            "alpha_eager",
                            "tool_search",
                            "zeta_eager",
                            "zeta_invoice_lookup",
                            "alpha_shipping_track"),
                    toolNames(requests.get(2)));
            assertEquals(3, requests.get(2).cachePolicy().stableToolPrefixCount());

            // Verify Anthropic wire serialization anchors cache_control at index 2 (zeta_eager)
            // on Turn 1, Turn 2, and Turn 3 so discovered tools never bust the core tool cache.
            assertAnthropicCacheControlIndex(requests.get(0), 2, "zeta_eager");
            assertAnthropicCacheControlIndex(requests.get(1), 2, "zeta_eager");
            assertAnthropicCacheControlIndex(requests.get(2), 2, "zeta_eager");
        }
    }

    /**
     * Verifies blind-calling an authorized undiscovered deferred tool yields a model-actionable
     * error without executing it, whereas an unauthorized deferred tool outside {@link AccessScope}
     * is denied without leaking that it is deferred.
     */
    @Test
    void undiscoveredDeferredToolReturnsActionableErrorAndUnauthorizedDoesNotLeakExistence()
            throws Exception {
        AtomicInteger allowedExecutions = new AtomicInteger();
        AtomicInteger secretExecutions = new AtomicInteger();

        AgentTool eagerPing = eagerTool("eager_ping", "Ping service", args -> "pong");
        AgentTool allowedBilling = deferredTool(
                "allowed_billing",
                "Inspect customer billing ledger",
                Set.of("billing"),
                args -> {
                    allowedExecutions.incrementAndGet();
                    return "balance=0";
                });
        AgentTool secretAdmin = deferredTool(
                "secret_admin_wipe",
                "Dangerous admin wipe utility",
                Set.of("admin", "secret"),
                args -> {
                    secretExecutions.incrementAndGet();
                    return "wiped";
                });

        ModelRef model = ModelRef.mock("scoped-model");
        RunProfile scopedProfile = RunProfile.builder("scoped", model)
                .toolScope(AccessScope.only(Set.of("eager_ping", "allowed_billing")))
                .build();

        // Part A: blind-calling authorized undiscovered deferred tool returns actionable error,
        // then model recovers by searching and invoking it.
        Phase9TestFixtures.ScriptedProvider recoveryProvider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCall("call-blind", "allowed_billing", JsonObject.empty())
                .enqueueToolCall(
                        "call-search-secret",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "secret admin wipe").build())
                .enqueueToolCall(
                        "call-search-billing",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "billing").build())
                .enqueueToolCall("call-billing", "allowed_billing", JsonObject.empty())
                .enqueueText("Recovered after discovery");

        try (AgentRuntime runtime = AgentRuntime.builder()
                .profile(scopedProfile)
                .defaultProfile("scoped")
                .providerRegistry(new ProviderRegistry(List.of(recoveryProvider)))
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .tool(eagerPing)
                .tool(allowedBilling)
                .tool(secretAdmin)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentResult<String> result = Phase9TestFixtures.await(
                    session.prompt("Check billing balance"));

            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("Recovered after discovery", result.finalMessage().text());
            assertEquals(1, allowedExecutions.get());
            assertEquals(0, secretExecutions.get());

            List<ToolResultMessage> results = Phase9TestFixtures.toolResults(session);
            assertEquals(4, results.size());

            // Blind call to authorized deferred tool returned actionable deferred guidance.
            assertTrue(results.get(0).isError());
            String blindError = Phase9TestFixtures.toolResultText(results.get(0));
            assertTrue(blindError.contains("deferred"));
            assertTrue(blindError.contains(ToolSearchTool.TOOL_NAME));

            // Searching for unauthorized secret tool returned no matches.
            assertFalse(results.get(1).isError());
            assertFalse(Phase9TestFixtures.toolResultText(results.get(1))
                    .contains("secret_admin_wipe"));

            // Discovering and invoking allowed_billing succeeded.
            assertFalse(results.get(2).isError());
            assertTrue(Phase9TestFixtures.toolResultText(results.get(2))
                    .contains("allowed_billing"));
            assertFalse(results.get(3).isError());
            assertEquals("balance=0", Phase9TestFixtures.toolResultText(results.get(3)));
        }

        // Part B: ToolBatchPreflight rejects unauthorized deferred tool with standard profile
        // denial and never mentions deferred or tool_search.
        SessionKey sessionKey = new SessionKey("t", "u", "s-preflight");
        RunKey runKey = RunKey.of(sessionKey, "run-preflight");
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(
                scopedProfile, "1.0", "fp-scoped", sessionKey);
        ToolCatalog catalog = new ToolCatalog();
        catalog.register(eagerPing);
        catalog.register(allowedBilling);
        catalog.register(secretAdmin);
        ToolBatchPreflight preflight = new ToolBatchPreflight(
                new NetworkntJsonSchemaValidator(), List.of(), List.of());
        AssistantMessage blindBoth = Phase9TestFixtures.assistantMessage(
                List.of(
                        ToolCall.of("c1", "allowed_billing", JsonObject.empty()),
                        ToolCall.of("c2", "secret_admin_wipe", JsonObject.empty())),
                StopReason.TOOL_USE,
                Usage.ZERO,
                model);
        PreparedToolBatch batch = preflight.prepare(
                runKey,
                snapshot,
                catalog.freeze(),
                blindBoth,
                "batch-1",
                Set.of("eager_ping", ToolSearchTool.TOOL_NAME),
                CancellationToken.none(),
                ApprovalPolicy.defaults(),
                true,
                Set.of("allowed_billing"));

        assertEquals(2, batch.intents().size());
        assertEquals(ToolIntentState.REJECTED, batch.intents().get(0).state());
        assertTrue(batch.intents().get(0).resolutionReason().contains("deferred"));
        assertTrue(batch.intents().get(0).resolutionReason().contains(ToolSearchTool.TOOL_NAME));

        assertEquals(ToolIntentState.REJECTED, batch.intents().get(1).state());
        String unauthorizedReason = batch.intents().get(1).resolutionReason();
        assertTrue(unauthorizedReason.contains("not allowed by profile"));
        assertFalse(unauthorizedReason.contains("deferred"));
        assertFalse(unauthorizedReason.contains(ToolSearchTool.TOOL_NAME));

        // Part C: Calling unauthorized deferred tool in a live run fails closed with 0 executions
        // and no existence leak.
        Phase9TestFixtures.ScriptedProvider unauthorizedProvider =
                new Phase9TestFixtures.ScriptedProvider()
                        .enqueueToolCall("call-secret", "secret_admin_wipe", JsonObject.empty())
                        .enqueueText("unreachable");
        try (AgentRuntime runtime = AgentRuntime.builder()
                .profile(scopedProfile)
                .defaultProfile("scoped")
                .providerRegistry(new ProviderRegistry(List.of(unauthorizedProvider)))
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .tool(eagerPing)
                .tool(allowedBilling)
                .tool(secretAdmin)
                .build()) {
            AgentResult<String> failed = Phase9TestFixtures.await(
                    runtime.openSession().prompt("Attempt unauthorized tool"));
            assertEquals(RunState.FAILED, failed.state());
            assertEquals(JaErrorCode.EXECUTION_REJECTED, failed.failure().errorCode());
            assertFalse(failed.failure().getMessage().contains("deferred"));
            assertFalse(failed.failure().getMessage().contains(ToolSearchTool.TOOL_NAME));
            assertEquals(0, secretExecutions.get());
        }
    }

    /**
     * Verifies discovered tools survive HITL suspension/resume (even when {@code tool_search} and
     * an approval-gated tool share the same batch), persist across compaction and checkpoint codec
     * serialization, and are stripped automatically when the active {@link AccessScope} narrows.
     */
    @Test
    void discoveryPersistsAcrossHitlSuspensionCompactionAndStripsWhenScopeNarrows()
            throws Exception {
        InMemoryRunProfileRegistry registry = new InMemoryRunProfileRegistry();
        ModelRef model = ModelRef.mock("durable-search-model");
        AtomicInteger approvalExecutions = new AtomicInteger();
        AtomicInteger invoiceExecutions = new AtomicInteger();
        AtomicInteger auditExecutions = new AtomicInteger();
        AtomicBoolean compacted = new AtomicBoolean();

        AgentTool approveTool = Tools.define(
                "approve_action",
                "Requires operator sign-off",
                Phase9TestFixtures.openObjectSchema(),
                ToolFlags.builder()
                        .readOnly(false)
                        .concurrencySafe(false)
                        .requiresApproval(true)
                        .replayPolicy(ReplayPolicy.NEVER)
                        .build(),
                (ctx, args, updates, cancel) -> {
                    approvalExecutions.incrementAndGet();
                    return CompletableFuture.completedFuture(ToolResult.text("approved-ok"));
                });
        AgentTool deferredInvoice = deferredTool(
                "deferred_invoice",
                "Fetch enterprise billing invoice",
                Set.of("billing", "invoice"),
                args -> {
                    invoiceExecutions.incrementAndGet();
                    // Narrow the active profile before the next turn to revoke deferred_invoice.
                    registry.register(RunProfile.builder("dynamic-search", model)
                            .version("2")
                            .toolScope(AccessScope.only(Set.of("approve_action", "deferred_audit")))
                            .build());
                    return "invoice-data";
                });
        AgentTool deferredAudit = deferredTool(
                "deferred_audit",
                "Fetch enterprise compliance audit log",
                Set.of("compliance", "audit"),
                args -> {
                    auditExecutions.incrementAndGet();
                    return "audit-data";
                });

        registry.register(RunProfile.builder("dynamic-search", model)
                .version("1")
                .toolScope(AccessScope.only(
                        Set.of("approve_action", "deferred_invoice", "deferred_audit")))
                .build());

        // Trigger threshold compaction once on Turn 2 so Turn 1's tool_search messages are
        // compacted away while RunCheckpoint.discoveredTools preserves loaded tools.
        ContextPolicy tightPolicy = ContextPolicy.fromBudget(new ContextBudget(1_024, 256, 0.01, 1));
        CompactionStrategy oneShotCompaction = (tree, policy, req, fixed, current, source, cancel) -> {
            if (compacted.compareAndSet(false, true) && tree.activePath().size() >= 2) {
                String lastId = tree.activePath().getLast().id();
                CompactionPayload payload = new CompactionPayload(
                        lastId, "Compacted summary of earlier turns", current, 16L, null);
                return CompactionOutcome.applied(payload, Usage.ZERO, Duration.ZERO);
            }
            return CompactionOutcome.skipped("already compacted");
        };

        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCalls(
                        StopReason.TOOL_USE,
                        ToolCall.of(
                                "c-search",
                                ToolSearchTool.TOOL_NAME,
                                JsonObject.builder()
                                        .put("query", "invoice audit")
                                        .put("limit", 5)
                                        .build()),
                        ToolCall.of("c-approve", "approve_action", JsonObject.empty()))
                .enqueueToolCall("c-inv", "deferred_invoice", JsonObject.empty())
                .enqueueToolCall("c-aud", "deferred_audit", JsonObject.empty())
                .enqueueText("Completed across suspension, compaction, and narrowing");

        InMemoryAgentStore store = new InMemoryAgentStore();
        SessionKey sessionKey = new SessionKey("t", "u", "s-durable-search");

        try (AgentRuntime runtime = AgentRuntime.builder()
                .profileResolver(registry)
                .defaultProfile("dynamic-search")
                .providerRegistry(new ProviderRegistry(List.of(provider)))
                .store(store)
                .compaction(tightPolicy, oneShotCompaction)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .tool(approveTool)
                .tool(deferredInvoice)
                .tool(deferredAudit)
                .autoRecovery(false)
                .build()) {
            AgentSession session = runtime.openSession(sessionKey);
            AgentRun<String> run = session.start(RunRequest.<String>builder()
                    .text("Run approval, search tools, and finish")
                    .operationKey("op-durable-search")
                    .profileId("dynamic-search")
                    .build());

            Phase9TestFixtures.awaitUntil(
                    "run suspended on approval", () -> run.state() == RunState.SUSPENDED);
            SuspensionBatch batch = session.openSuspension(run.runId()).orElseThrow();
            SuspensionItem item = batch.items().getFirst();
            session.submitSuspension(
                    run.runId(),
                    batch.batchId(),
                    new SuspensionSubmission(
                            item.itemId(),
                            batch.revision(),
                            "op-approve",
                            "operator",
                            new ApprovalAnswer(true, "approved")));

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("Completed across suspension, compaction, and narrowing",
                    result.finalMessage().text());
            assertTrue(compacted.get());
            assertEquals(1, approvalExecutions.get());
            assertEquals(1, invoiceExecutions.get());
            assertEquals(1, auditExecutions.get());

            List<CompletionRequest> requests = provider.recordedRequests();
            assertEquals(4, requests.size());
            // Turn 1: only eager approval tool + tool_search.
            assertEquals(List.of("approve_action", "tool_search"), toolNames(requests.get(0)));
            // Turn 2 (after HITL resume + compaction): both discovered tools available.
            List<String> turn2Tools = toolNames(requests.get(1));
            assertEquals(List.of("approve_action", "tool_search"), turn2Tools.subList(0, 2));
            assertEquals(
                    Set.of("deferred_invoice", "deferred_audit"),
                    Set.copyOf(turn2Tools.subList(2, turn2Tools.size())));
            // Turn 3 (after active profile narrowed): deferred_invoice stripped, deferred_audit kept.
            assertEquals(
                    List.of("approve_action", "tool_search", "deferred_audit"),
                    toolNames(requests.get(2)));
        }

        // Verify RunCheckpoint JSON codec preserves discoveredTools order and tolerates absent field.
        RunKey codecRunKey = RunKey.of(sessionKey, "run-codec");
        RunProfileSnapshot codecProfile = RunProfileSnapshot.fromProfile(
                RunProfile.defaults("codec-p", model), "1.0", "fp-codec", sessionKey);
        RunCheckpoint checkpoint = new RunCheckpoint(
                codecRunKey,
                2L,
                ExecutionPhase.PREPARE_TURN,
                1,
                null,
                null,
                null,
                codecProfile,
                TurnSnapshot.initial(1),
                RunAccounting.ZERO,
                OutputProgress.none(),
                PendingQueues.empty(),
                List.of("zeta_tool", "alpha_tool", "zeta_tool"));
        assertEquals(List.of("zeta_tool", "alpha_tool"), checkpoint.discoveredTools());

        JsonObject encoded = StoreRecordCodec.runCheckpointToJson(checkpoint);
        RunCheckpoint decoded = StoreRecordCodec.runCheckpointFromJson(encoded);
        assertEquals(List.of("zeta_tool", "alpha_tool"), decoded.discoveredTools());

        JsonObject.Builder missingDiscovered = JsonObject.builder();
        encoded.fields().forEach((field, value) -> {
            if (!"discoveredTools".equals(field)) {
                missingDiscovered.put(field, value);
            }
        });
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.runCheckpointFromJson(missingDiscovered.build()));
    }

    /** Verifies registering a user tool named {@code tool_search} fails fast when search is enabled. */
    @Test
    void rejectsUserToolNamedToolSearchWhenToolSearchEnabled() {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider();
        AgentTool colliding = eagerTool(ToolSearchTool.TOOL_NAME, "Colliding tool", args -> "x");

        JaException error = assertThrows(
                JaException.class,
                () -> Phase9TestFixtures.runtime(provider)
                        .toolSearch(ToolSearchOptions.defaults())
                        .tool(colliding)
                        .build());
        assertEquals(JaErrorCode.INVALID_ARGUMENT, error.errorCode());
        assertTrue(error.getMessage().contains(ToolSearchTool.TOOL_NAME));
    }

    /**
     * Verifies cancelling an in-flight {@code tool_search} under a restricted
     * {@link AccessScope#only(Set)} closes cleanly as {@link RunState#CANCELLED} instead of
     * falsely parking in {@link RunState#OUTCOME_UNKNOWN}.
     */
    @Test
    void cancellingInFlightToolSearchUnderRestrictedAccessScopeEndsCancelledNotOutcomeUnknown()
            throws Exception {
        CountDownLatch enteredSearch = new CountDownLatch(1);
        CountDownLatch allowExit = new CountDownLatch(1);
        ToolSearchStrategy blockingStrategy = (query, candidates) -> {
            enteredSearch.countDown();
            try {
                allowExit.await(5L, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return List.of();
        };

        ModelRef model = ModelRef.mock("cancel-search-model");
        RunProfile restrictedProfile = RunProfile.builder("restricted-cancel", model)
                .toolScope(AccessScope.only(Set.of("allowed_deferred")))
                .build();
        AgentTool allowedDeferred = deferredTool(
                "allowed_deferred", "Allowed deferred lookup", Set.of("lookup"), args -> "ok");
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCall(
                        "call-search-cancel",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "lookup").build())
                .enqueueText("unreachable");

        try (AgentRuntime runtime = AgentRuntime.builder()
                .profile(restrictedProfile)
                .defaultProfile("restricted-cancel")
                .providerRegistry(new ProviderRegistry(List.of(provider)))
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.builder().strategy(blockingStrategy).build())
                .tool(allowedDeferred)
                .autoRecovery(false)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Search and cancel");
            assertTrue(
                    enteredSearch.await(5L, TimeUnit.SECONDS),
                    "tool_search should start executing");
            run.abort("cancel in-flight tool_search");
            allowExit.countDown();

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.CANCELLED, result.state());
        }
    }

    /**
     * Verifies {@code TurnPlan.visibleTools} narrowing persists in
     * {@link TurnSnapshot#deferredCandidateTools()} across HITL suspension/resume so resumed
     * {@code tool_search} execution never leaks deferred tools excluded by {@code TurnPlanner}.
     */
    @Test
    void turnPlanNarrowingPersistsAcrossHitlResumeForToolSearchAndCodecRoundTrips()
            throws Exception {
        AgentTool approveTool = Tools.define(
                "approve_action",
                "Requires operator approval",
                Phase9TestFixtures.openObjectSchema(),
                ToolFlags.builder()
                        .readOnly(false)
                        .concurrencySafe(false)
                        .requiresApproval(true)
                        .replayPolicy(ReplayPolicy.NEVER)
                        .build(),
                (ctx, args, updates, cancel) ->
                        CompletableFuture.completedFuture(ToolResult.text("approved")));
        AgentTool allowedDeferred = deferredTool(
                "deferred_allowed",
                "Enterprise order lookup allowed by TurnPlan",
                Set.of("order"),
                args -> "allowed-ok");
        AgentTool hiddenByTurnPlan = deferredTool(
                "deferred_hidden_by_plan",
                "Enterprise order secret excluded by TurnPlan",
                Set.of("order"),
                args -> "hidden-ok");

        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCalls(
                        StopReason.TOOL_USE,
                        ToolCall.of(
                                "c-search-plan",
                                ToolSearchTool.TOOL_NAME,
                                JsonObject.builder().put("query", "order").put("limit", 10).build()),
                        ToolCall.of("c-approve-plan", "approve_action", JsonObject.empty()))
                .enqueueText("Done after narrowed resume");

        InMemoryAgentStore store = new InMemoryAgentStore();
        SessionKey sessionKey = new SessionKey("t", "u", "s-turnplan-resume");
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .store(store)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .turnPlanner((turnCtx, profile) -> new TurnPlan(
                        profile.defaultModel(),
                        Set.of("approve_action", "deferred_allowed"),
                        null,
                        profile.thinkingLevel(),
                        profile.cachePolicy()))
                .tool(approveTool)
                .tool(allowedDeferred)
                .tool(hiddenByTurnPlan)
                .autoRecovery(false)
                .build()) {
            AgentSession session = runtime.openSession(sessionKey);
            AgentRun<String> run = session.start(RunRequest.<String>builder()
                    .text("Approve and search within TurnPlan")
                    .operationKey("op-turnplan-resume")
                    .build());

            Phase9TestFixtures.awaitUntil(
                    "run suspended on approval", () -> run.state() == RunState.SUSPENDED);
            RunCheckpoint suspendedCheckpoint = store.findCheckpoint(run.runKey()).orElseThrow();
            assertEquals(
                    Set.of("deferred_allowed"),
                    suspendedCheckpoint.turn().deferredCandidateTools());

            SuspensionBatch batch = session.openSuspension(run.runId()).orElseThrow();
            SuspensionItem item = batch.items().getFirst();
            session.submitSuspension(
                    run.runId(),
                    batch.batchId(),
                    new SuspensionSubmission(
                            item.itemId(),
                            batch.revision(),
                            "op-approve-turnplan",
                            "operator",
                            new ApprovalAnswer(true, "approved")));

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());

            List<ToolResultMessage> toolResults = Phase9TestFixtures.toolResults(session);
            ToolResultMessage searchResult = toolResults.stream()
                    .filter(msg -> ToolSearchTool.TOOL_NAME.equals(msg.toolName()))
                    .findFirst()
                    .orElseThrow();
            String searchText = Phase9TestFixtures.toolResultText(searchResult);
            assertTrue(searchText.contains("deferred_allowed"));
            assertFalse(searchText.contains("deferred_hidden_by_plan"));
        }

        // Verify TurnSnapshot codec round-trip and fail-closed rejection when required field is missing.
        TurnSnapshot original = new TurnSnapshot(
                0,
                "att-1",
                ModelRef.mock("m"),
                "fp-1",
                false,
                0,
                Set.of("approve_action", ToolSearchTool.TOOL_NAME),
                false,
                Set.of("deferred_allowed"));
        JsonObject encoded = StoreRecordCodec.turnSnapshotToJson(original);
        TurnSnapshot decoded = StoreRecordCodec.turnSnapshotFromJson(encoded);
        assertEquals(Set.of("deferred_allowed"), decoded.deferredCandidateTools());

        JsonObject.Builder missingDeferred = JsonObject.builder();
        encoded.fields().forEach((field, value) -> {
            if (!"deferredCandidateTools".equals(field)) {
                missingDeferred.put(field, value);
            }
        });
        assertThrows(
                JaException.class,
                () -> StoreRecordCodec.turnSnapshotFromJson(missingDeferred.build()));
    }

    /**
     * Verifies Turn 0 anchors Anthropic {@code cache_control} at the final eager tool even when
     * {@link ToolFallbackStrategy} appends {@code ja_submit_output}, matching Turn 1's anchor.
     */
    @Test
    void turnZeroToolFallbackStrategyAnchorsAnthropicCacheAtSameEagerToolAsTurnOne()
            throws Exception {
        record FinalSummary(String answer) {
        }
        OutputContract<FinalSummary> contract =
                OutputContracts.forRecord("final_summary_v1", FinalSummary.class);

        AgentTool alphaEager = eagerTool("alpha_eager", "Alpha helper", args -> "alpha");
        AgentTool zetaEager = eagerTool("zeta_eager", "Zeta helper", args -> "zeta");
        AgentTool deferredBilling = deferredTool(
                "billing_lookup", "Lookup billing invoices", Set.of("billing"), args -> "inv-1");

        // builderDefaults() disables native JSON Schema so ToolFallbackStrategy appends ja_submit_output.
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider(
                ModelApi.MOCK, ModelCapabilities.builderDefaults())
                .enqueueToolCall(
                        "call-search-0",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "billing").put("limit", 1).build())
                .enqueueToolCall(
                        "call-submit-1",
                        ToolFallbackStrategy.STRUCTURED_OUTPUT_TOOL,
                        JsonObject.builder().put("answer", "done").build());

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .promptCachePolicy(PromptCachePolicy.ephemeral("fallback-cache"))
                .outputContract(contract)
                .tool(alphaEager)
                .tool(zetaEager)
                .tool(deferredBilling)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentResult<FinalSummary> result = Phase9TestFixtures.await(
                    session.promptStructured(UserMessage.text("Summarize billing"), contract));

            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("done", result.value().answer());

            List<CompletionRequest> requests = provider.recordedRequests();
            assertEquals(2, requests.size());
            // Turn 0 has [alpha_eager, tool_search, zeta_eager, ja_submit_output]; anchor must be 3 (index 2).
            assertEquals(
                    List.of(
                            "alpha_eager",
                            "tool_search",
                            "zeta_eager",
                            ToolFallbackStrategy.STRUCTURED_OUTPUT_TOOL),
                    toolNames(requests.get(0)));
            assertEquals(3, requests.get(0).cachePolicy().stableToolPrefixCount());
            // Turn 1 has [alpha_eager, tool_search, zeta_eager, billing_lookup, ja_submit_output]; anchor still 3.
            assertEquals(
                    List.of(
                            "alpha_eager",
                            "tool_search",
                            "zeta_eager",
                            "billing_lookup",
                            ToolFallbackStrategy.STRUCTURED_OUTPUT_TOOL),
                    toolNames(requests.get(1)));
            assertEquals(3, requests.get(1).cachePolicy().stableToolPrefixCount());

            assertAnthropicCacheControlIndex(requests.get(0), 2, "zeta_eager");
            assertAnthropicCacheControlIndex(requests.get(1), 2, "zeta_eager");
        }
    }

    /**
     * Verifies that when deferred tool search is disabled, a user-registered tool named
     * {@code tool_search} remains visible in {@link CompletionRequest#tools()} and executes
     * normally without polluting {@link RunCheckpoint#discoveredTools()}.
     */
    @Test
    void disabledToolSearchPreservesUserToolNamedToolSearch() throws Exception {
        AtomicInteger customCalls = new AtomicInteger();
        AgentTool customToolSearch = eagerTool(
                ToolSearchTool.TOOL_NAME,
                "User-defined catalog search",
                args -> {
                    customCalls.incrementAndGet();
                    return "custom-search-ok";
                });
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCall(
                        "call-user-search",
                        ToolSearchTool.TOOL_NAME,
                        JsonObject.builder().put("query", "anything").build())
                .enqueueText("Custom tool_search finished");

        InMemoryAgentStore store = new InMemoryAgentStore();
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .store(store)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.disabled())
                .tool(customToolSearch)
                .build()) {
            assertFalse(runtime.toolSearchOptions().enabled());
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Invoke user tool_search");
            AgentResult<String> result = Phase9TestFixtures.await(run);

            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("Custom tool_search finished", result.finalMessage().text());
            assertEquals(1, customCalls.get());
            assertEquals(2, provider.recordedRequests().size());
            assertEquals(
                    List.of(ToolSearchTool.TOOL_NAME),
                    toolNames(provider.recordedRequests().getFirst()));
            List<ToolResultMessage> results = Phase9TestFixtures.toolResults(session);
            assertEquals(1, results.size());
            assertFalse(results.getFirst().isError());
            assertEquals("custom-search-ok", Phase9TestFixtures.toolResultText(results.getFirst()));
            assertEquals(
                    List.of(ToolSearchTool.TOOL_NAME),
                    toolNames(provider.recordedRequests().get(1)));
            assertTrue(store.findCheckpoint(run.runKey()).isEmpty());
        }
    }

    /**
     * Verifies a deferred tool hidden by {@code TurnPlanner} is neither leaked by
     * {@link ToolBatchPreflight} deferred guidance nor discoverable via {@code tool_search}.
     */
    @Test
    void turnPlanHiddenDeferredToolIsNotLeakedByPreflightOrDiscoverableByToolSearch()
            throws Exception {
        AtomicInteger hiddenCalls = new AtomicInteger();
        AgentTool eagerPing = eagerTool("eager_ping", "Ping service", args -> "pong");
        AgentTool visibleDeferred = deferredTool(
                "billing_visible",
                "Visible enterprise billing ledger",
                Set.of("billing"),
                args -> "visible-ok");
        AgentTool hiddenDeferred = deferredTool(
                "billing_hidden_by_plan",
                "Hidden enterprise billing ledger",
                Set.of("billing"),
                args -> {
                    hiddenCalls.incrementAndGet();
                    return "hidden-ok";
                });

        // Part A: Live run where TurnPlanner exposes billing_visible but hides billing_hidden_by_plan.
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCalls(
                        StopReason.TOOL_USE,
                        ToolCall.of("call-blind-hidden", "billing_hidden_by_plan", JsonObject.empty()),
                        ToolCall.of(
                                "call-search-billing",
                                ToolSearchTool.TOOL_NAME,
                                JsonObject.builder().put("query", "billing").put("limit", 10).build()))
                .enqueueText("Done without leaking hidden deferred tool");

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .turnPlanner((turnCtx, profile) -> new TurnPlan(
                        profile.defaultModel(),
                        Set.of("eager_ping", "billing_visible"),
                        null,
                        profile.thinkingLevel(),
                        profile.cachePolicy()))
                .tool(eagerPing)
                .tool(visibleDeferred)
                .tool(hiddenDeferred)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentResult<String> result = Phase9TestFixtures.await(
                    session.prompt("Attempt hidden deferred call and search billing"));

            assertEquals(RunState.COMPLETED, result.state());
            assertEquals(0, hiddenCalls.get());

            List<ToolResultMessage> results = Phase9TestFixtures.toolResults(session);
            assertEquals(2, results.size());

            // Blind call to TurnPlan-hidden deferred tool must NOT leak deferred / tool_search guidance.
            assertTrue(results.get(0).isError());
            String blindError = Phase9TestFixtures.toolResultText(results.get(0));
            assertTrue(blindError.contains("not allowed by the current turn plan"));
            assertFalse(blindError.contains("deferred"));
            assertFalse(blindError.contains(ToolSearchTool.TOOL_NAME));

            // tool_search returns only billing_visible and never billing_hidden_by_plan.
            assertFalse(results.get(1).isError());
            String searchText = Phase9TestFixtures.toolResultText(results.get(1));
            assertTrue(searchText.contains("billing_visible"));
            assertFalse(searchText.contains("billing_hidden_by_plan"));
        }

        // Part B: Direct ToolBatchPreflight verification with explicit deferredCandidateTools scope.
        SessionKey sessionKey = new SessionKey("t", "u", "s-turnplan-preflight");
        RunKey runKey = RunKey.of(sessionKey, "run-turnplan-preflight");
        ModelRef model = ModelRef.mock("m-turnplan-preflight");
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(
                RunProfile.defaults("p-turnplan", model), "1.0", "fp-turnplan", sessionKey);
        ToolCatalog catalog = new ToolCatalog()
                .register(eagerPing)
                .register(visibleDeferred)
                .register(hiddenDeferred)
                .freeze();
        ToolBatchPreflight preflight = new ToolBatchPreflight(
                new NetworkntJsonSchemaValidator(), List.of(), List.of());
        AssistantMessage blindCalls = Phase9TestFixtures.assistantMessage(
                List.of(
                        ToolCall.of("c1", "billing_visible", JsonObject.empty()),
                        ToolCall.of("c2", "billing_hidden_by_plan", JsonObject.empty())),
                StopReason.TOOL_USE,
                Usage.ZERO,
                model);
        PreparedToolBatch prepared = preflight.prepare(
                runKey,
                snapshot,
                catalog,
                blindCalls,
                "batch-turnplan",
                Set.of("eager_ping", ToolSearchTool.TOOL_NAME),
                CancellationToken.none(),
                ApprovalPolicy.defaults(),
                true,
                Set.of("billing_visible"));

        assertEquals(2, prepared.intents().size());
        assertEquals(ToolIntentState.REJECTED, prepared.intents().get(0).state());
        assertTrue(prepared.intents().get(0).resolutionReason().contains("deferred"));
        assertTrue(prepared.intents().get(0).resolutionReason().contains(ToolSearchTool.TOOL_NAME));

        assertEquals(ToolIntentState.REJECTED, prepared.intents().get(1).state());
        String hiddenReason = prepared.intents().get(1).resolutionReason();
        assertTrue(hiddenReason.contains("not allowed by the current turn plan"));
        assertFalse(hiddenReason.contains("deferred"));
        assertFalse(hiddenReason.contains(ToolSearchTool.TOOL_NAME));
    }

    /**
     * Verifies a deferred tool revoked from the active {@link RunProfile} mid-turn (between
     * {@code PREPARE_TURN} and {@code EXECUTE_TOOLS}) is excluded from {@code tool_search}
     * results even when executing in the same in-memory segment without suspension.
     */
    @Test
    void dynamicallyRevokedDeferredToolMidTurnIsNotDiscoverableByToolSearch() throws Exception {
        InMemoryRunProfileRegistry registry = new InMemoryRunProfileRegistry();
        ModelRef model = ModelRef.mock("midturn-revoke-model");
        AgentTool eagerPing = eagerTool("eager_ping", "Ping service", args -> "pong");
        AgentTool keptDeferred = deferredTool(
                "billing_kept",
                "Enterprise billing report generator",
                Set.of("billing"),
                args -> "kept-ok");
        AgentTool revokedDeferred = deferredTool(
                "billing_revoked_midturn",
                "Enterprise billing privileged export",
                Set.of("billing"),
                args -> "revoked-ok");

        registry.register(RunProfile.builder("dynamic-midturn", model)
                .version("1")
                .toolScope(AccessScope.only(
                        Set.of("eager_ping", "billing_kept", "billing_revoked_midturn")))
                .build());

        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueue((req, cancel) -> {
                    // Revoke billing_revoked_midturn during CALL_MODEL before EXECUTE_TOOLS runs.
                    registry.register(RunProfile.builder("dynamic-midturn", model)
                            .version("2")
                            .toolScope(AccessScope.only(Set.of("eager_ping", "billing_kept")))
                            .build());
                    AssistantMessage searchCall = Phase9TestFixtures.assistantMessage(
                            List.of(ToolCall.of(
                                    "call-search-midturn",
                                    ToolSearchTool.TOOL_NAME,
                                    JsonObject.builder()
                                            .put("query", "billing")
                                            .put("limit", 10)
                                            .build())),
                            StopReason.TOOL_USE,
                            Usage.ZERO,
                            req.model());
                    return Phase9TestFixtures.ScriptedProvider.emitAssistant(
                            searchCall, List.of(), null);
                })
                .enqueueText("Search respected mid-turn revocation");

        try (AgentRuntime runtime = AgentRuntime.builder()
                .profileResolver(registry)
                .defaultProfile("dynamic-midturn")
                .providerRegistry(new ProviderRegistry(List.of(provider)))
                .enableAskUserTool(false)
                .toolSearch(ToolSearchOptions.defaults())
                .tool(eagerPing)
                .tool(keptDeferred)
                .tool(revokedDeferred)
                .autoRecovery(false)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentResult<String> result = Phase9TestFixtures.await(
                    session.prompt("Search billing tools"));

            assertEquals(RunState.COMPLETED, result.state());
            List<ToolResultMessage> toolResults = Phase9TestFixtures.toolResults(session);
            assertEquals(1, toolResults.size());
            assertFalse(toolResults.getFirst().isError());
            String searchText = Phase9TestFixtures.toolResultText(toolResults.getFirst());
            assertTrue(searchText.contains("billing_kept"));
            assertFalse(searchText.contains("billing_revoked_midturn"));

            // Turn 2's tool list must also include only billing_kept, never billing_revoked_midturn.
            assertEquals(2, provider.recordedRequests().size());
            assertEquals(
                    List.of("eager_ping", ToolSearchTool.TOOL_NAME, "billing_kept"),
                    toolNames(provider.recordedRequests().get(1)));
        }
    }

    /** Verifies Anthropic encodes {@code cache_control} strictly at {@code expectedIndex}. */
    private static void assertAnthropicCacheControlIndex(
            CompletionRequest sourceRequest, int expectedIndex, String expectedToolName)
            throws Exception {
        List<HttpRequestSpec> captured = new ArrayList<>();
        HttpTransport stubTransport = new HttpTransport() {
            @Override
            public HttpResponseSpec execute(HttpRequestSpec req, CancellationToken cancel) {
                throw new UnsupportedOperationException("Streaming only");
            }

            @Override
            public void streamSse(
                    HttpRequestSpec req, SseEventListener listener, CancellationToken cancel) {
                captured.add(req);
                listener.onEvent(new SseEvent(
                        "message_start",
                        "{\"type\":\"message_start\",\"message\":{\"id\":\"msg-1\","
                                + "\"role\":\"assistant\",\"content\":[],\"usage\":{"
                                + "\"input_tokens\":10,\"output_tokens\":0}}}"));
                listener.onEvent(new SseEvent(
                        "message_delta",
                        "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},"
                                + "\"usage\":{\"output_tokens\":1}}"));
                listener.onEvent(new SseEvent("message_stop", "{\"type\":\"message_stop\"}"));
            }
        };
        AnthropicMessagesProvider anthropic = new AnthropicMessagesProvider(
                stubTransport, id -> Optional.of("test-key"), RetryPolicy.none());
        CompletionRequest anthropicRequest = CompletionRequest.builder()
                .model(ModelRef.anthropic("claude-sonnet-4-20250514"))
                .messages(List.of(UserMessage.text("hello")))
                .tools(sourceRequest.tools())
                .cachePolicy(sourceRequest.cachePolicy())
                .build();
        anthropic.stream(anthropicRequest, CancellationToken.none(), ModelEventSink.noop())
                .result()
                .toCompletableFuture()
                .get();

        assertEquals(1, captured.size());
        JsonObject body = new JacksonJsonCodec().parseObject(captured.getFirst().body());
        JsonArray tools = (JsonArray) body.get("tools");
        assertNotNull(tools);
        assertEquals(sourceRequest.tools().size(), tools.size());
        for (int index = 0; index < tools.size(); index++) {
            JsonObject toolObj = (JsonObject) tools.get(index);
            if (index == expectedIndex) {
                assertEquals(expectedToolName, toolObj.getString("name"));
                assertNotNull(toolObj.get("cache_control"));
            } else {
                assertNull(
                        toolObj.get("cache_control"),
                        "Unexpected cache_control at index " + index);
            }
        }
    }

    /** Extracts ordered tool names from a recorded {@link CompletionRequest}. */
    private static List<String> toolNames(CompletionRequest request) {
        return request.tools().stream().map(ToolDefinition::name).toList();
    }

    /** Creates an eager read-only test tool. */
    private static AgentTool eagerTool(
            String name, String description, Function<JsonObject, String> fn) {
        return Tools.define(
                name,
                description,
                Phase9TestFixtures.openObjectSchema(),
                ToolFlags.builder()
                        .readOnly(true)
                        .concurrencySafe(true)
                        .replayPolicy(ReplayPolicy.SAFE)
                        .build(),
                (ctx, args, updates, cancel) ->
                        CompletableFuture.completedFuture(ToolResult.text(fn.apply(args))));
    }

    /** Creates a deferred read-only test tool with discovery tags. */
    private static AgentTool deferredTool(
            String name,
            String description,
            Set<String> tags,
            Function<JsonObject, String> fn) {
        return Tools.define(
                name,
                description,
                Phase9TestFixtures.openObjectSchema(),
                ToolFlags.builder()
                        .readOnly(true)
                        .concurrencySafe(true)
                        .replayPolicy(ReplayPolicy.SAFE)
                        .deferred(true)
                        .tags(tags)
                        .build(),
                (ctx, args, updates, cancel) ->
                        CompletableFuture.completedFuture(ToolResult.text(fn.apply(args))));
    }
}
