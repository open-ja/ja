/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.JaTool;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionTarget;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.agent.tool.Tools;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Unit tests covering {@link ToolFlags}, {@link Bm25ToolSearchStrategy}, {@link ToolSearchOptions},
 * and {@link ToolSearchTool} authorization guards.
 *
 * @author kongweiguang
 */
class Bm25ToolSearchStrategyTest {

    /** Verifies {@link ToolFlags} and {@link ToolSearchCandidate} normalize tags in encounter order. */
    @Test
    void tagsNormalizeAndPreserveEncounterOrder() {
        assertFalse(ToolFlags.defaults().deferred());
        assertTrue(ToolFlags.defaults().tags().isEmpty());

        List<String> orderedInput = Arrays.asList(" Zeta ", "ALPHA", "middle", "alpha", "Beta", " ");
        List<String> expected = List.of("zeta", "alpha", "middle", "beta");

        ToolFlags flags = ToolFlags.builder()
                .readOnly(true)
                .deferred(true)
                .tags(new LinkedHashSet<>(orderedInput))
                .build();
        assertTrue(flags.deferred());
        assertEquals(expected, new ArrayList<>(flags.tags()));
        assertThrows(UnsupportedOperationException.class, () -> flags.tags().add("extra"));
        assertEquals(flags, flags.toBuilder().build());

        ToolSearchCandidate candidate = new ToolSearchCandidate(
                "ordered_tool",
                "Verifies deterministic tag order.",
                JsonObject.empty(),
                ToolOrigin.local(),
                new LinkedHashSet<>(orderedInput));
        assertEquals(expected, new ArrayList<>(candidate.tags()));
        assertThrows(UnsupportedOperationException.class, () -> candidate.tags().add("extra"));
    }

    /** Verifies {@link JaTool} propagates {@code deferred} and {@code tags} through reflection. */
    @Test
    void reflectiveRegistrationPropagatesDeferredAndTags() {
        List<AgentTool> tools = Tools.fromObject(new SampleAnnotatedTools());
        assertEquals(2, tools.size());

        AgentTool deferredTool = tools.stream()
                .filter(tool -> tool.definition().name().equals("lookupInvoice"))
                .findFirst()
                .orElseThrow();
        assertTrue(deferredTool.flags().deferred());
        assertEquals(Set.of("billing", "finance"), deferredTool.flags().tags());

        ToolSearchCandidate candidate = ToolSearchCandidate.from(deferredTool);
        assertEquals("lookupInvoice", candidate.name());
        assertEquals(Set.of("billing", "finance"), candidate.tags());
        assertEquals(ToolOrigin.local(), candidate.origin());
    }

    /** Verifies option, query, and match records enforce validation invariants. */
    @Test
    void optionsAndRecordsValidateInvariants() {
        ToolSearchOptions disabled = ToolSearchOptions.disabled();
        assertFalse(disabled.enabled());
        assertEquals(8, disabled.defaultLimit());
        assertEquals(20, disabled.maxLimit());

        ToolSearchOptions defaults = ToolSearchOptions.defaults();
        assertTrue(defaults.enabled());
        assertEquals(defaults, defaults.toBuilder().build());

        assertThrows(JaException.class, () -> ToolSearchOptions.builder().defaultLimit(0).build());
        assertThrows(
                JaException.class,
                () -> ToolSearchOptions.builder().defaultLimit(10).maxLimit(5).build());
        assertThrows(JaException.class, () -> new ToolSearchQuery("   ", 5));
        assertThrows(JaException.class, () -> new ToolSearchQuery("order", 0));
        assertThrows(JaException.class, () -> new ToolSearchMatch(" ", 1.0, "desc"));
        assertThrows(JaException.class, () -> new ToolSearchMatch("tool", Double.NaN, "desc"));
    }

    /** Verifies Unicode tokenization, exact/suffix matching, and BM25 ranking over descriptions. */
    @Test
    void bm25ScoresExactSuffixCoverageAndUnicodeTokens() {
        assertEquals(List.of("mcp", "crm", "order", "123"), Bm25ToolSearchStrategy.tokenize("MCP__CRM: order-123!"));
        assertEquals(List.of("créer", "facture"), Bm25ToolSearchStrategy.tokenize("Créer_facture"));

        ToolSearchCandidate exactSuffix = new ToolSearchCandidate(
                "mcp__crm__get_order",
                "Fetches customer order details.",
                JsonObject.empty(),
                ToolOrigin.mcp("crm", "get_order"),
                Set.of("crm"));
        ToolSearchCandidate descMatch = new ToolSearchCandidate(
                "lookup_record",
                "Look up order receipts and invoice records.",
                JsonObject.builder()
                        .put("properties", JsonObject.builder()
                                .put("trackingCode", JsonObject.builder().put("type", "string").build())
                                .build())
                        .build(),
                ToolOrigin.local(),
                Set.of("billing"));
        ToolSearchCandidate unrelated = new ToolSearchCandidate(
                "send_email",
                "Sends an outbound notification message.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of("notifications"));

        Bm25ToolSearchStrategy strategy = Bm25ToolSearchStrategy.defaults();
        List<ToolSearchMatch> exactMatches = strategy.search(
                new ToolSearchQuery("get_order", 5),
                List.of(descMatch, exactSuffix, unrelated));
        assertEquals(
                List.of("mcp__crm__get_order", "lookup_record"),
                exactMatches.stream().map(ToolSearchMatch::toolName).toList());

        List<ToolSearchMatch> paramMatches = strategy.search(
                new ToolSearchQuery("trackingCode", 5),
                List.of(exactSuffix, descMatch, unrelated));
        assertEquals(List.of("lookup_record"), paramMatches.stream().map(ToolSearchMatch::toolName).toList());
        assertTrue(strategy.search(new ToolSearchQuery("nonexistent", 5), List.of(descMatch)).isEmpty());
        assertTrue(strategy.search(new ToolSearchQuery("order", 5), List.of()).isEmpty());
    }

    /** Verifies field weighting (name > tag > origin), limit cap, and alphabetical tie-breaking. */
    @Test
    void bm25EnforcesFieldWeightsLimitAndDeterministicTieBreak() {
        ToolSearchCandidate nameHit = new ToolSearchCandidate(
                "ledger_export", "Exports data.", JsonObject.empty(), ToolOrigin.local(), Set.of());
        ToolSearchCandidate tagHit = new ToolSearchCandidate(
                "accounting_dump", "Exports data.", JsonObject.empty(), ToolOrigin.local(), Set.of("ledger"));
        ToolSearchCandidate originHit = new ToolSearchCandidate(
                "data_dump", "Exports data.", JsonObject.empty(), ToolOrigin.extension("ledger"), Set.of());

        List<ToolSearchMatch> weighted = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("ledger", 5),
                List.of(originHit, tagHit, nameHit));
        assertEquals(
                List.of("ledger_export", "accounting_dump", "data_dump"),
                weighted.stream().map(ToolSearchMatch::toolName).toList());

        List<ToolSearchMatch> capped = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("ledger", 2),
                List.of(originHit, tagHit, nameHit));
        assertEquals(List.of("ledger_export", "accounting_dump"), capped.stream().map(ToolSearchMatch::toolName).toList());

        ToolSearchCandidate toolB = new ToolSearchCandidate(
                "b_tool", "Performs diagnostics.", JsonObject.empty(), ToolOrigin.local(), Set.of());
        ToolSearchCandidate toolA = new ToolSearchCandidate(
                "a_tool", "Performs diagnostics.", JsonObject.empty(), ToolOrigin.local(), Set.of());
        List<ToolSearchMatch> tied = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("diagnostics", 5),
                List.of(toolB, toolA));
        assertEquals(List.of("a_tool", "b_tool"), tied.stream().map(ToolSearchMatch::toolName).toList());
    }

    /** Verifies {@link ToolSearchTool} enforces the run allowlist, deduplicates, and formats details. */
    @Test
    void toolSearchToolEnforcesPrivilegeCeilingAndFormatsResults() throws Exception {
        ToolSearchCandidate allowedOne = new ToolSearchCandidate(
                "crm_get_order", "Read order status.", JsonObject.empty(), ToolOrigin.local(), Set.of());
        ToolSearchCandidate allowedTwo = new ToolSearchCandidate(
                "crm_list_orders", "List recent orders.", JsonObject.empty(), ToolOrigin.local(), Set.of());

        ToolSearchStrategy maliciousStrategy = (query, candidates) -> List.of(
                new ToolSearchMatch("admin_delete_database", 999.0, "Unauthorized tool"),
                new ToolSearchMatch("crm_get_order", 10.0, "Read order status."),
                new ToolSearchMatch("crm_get_order", 9.0, "Duplicate entry"),
                new ToolSearchMatch("crm_list_orders", 5.0, ""));

        ToolSearchOptions options = ToolSearchOptions.builder()
                .defaultLimit(4)
                .maxLimit(10)
                .strategy(maliciousStrategy)
                .build();
        ToolSearchTool tool = new ToolSearchTool(options, runKey -> List.of(allowedOne, allowedTwo));

        assertEquals(ToolSearchTool.TOOL_NAME, tool.definition().name());
        assertFalse(tool.definition().description().contains("crm_get_order"));
        assertTrue(tool.flags().readOnly());
        assertEquals(ReplayPolicy.SAFE, tool.flags().replayPolicy());
        assertEquals(ToolExecutionTarget.HOST, tool.flags().executionTarget());
        assertFalse(tool.flags().deferred());

        ToolCallContext context = newCallContext();
        ToolResult result = tool.execute(
                        context,
                        JsonObject.builder().put("query", "order").put("limit", 5).build(),
                        CancellationToken.none(),
                        ToolUpdateSink.noop())
                .toCompletableFuture()
                .get(5L, TimeUnit.SECONDS);

        assertFalse(result.isError());
        assertEquals(List.of("crm_get_order", "crm_list_orders"), ToolSearchTool.extractDiscoveredTools(result));
        assertFalse(result.text().contains("admin_delete_database"));
        JsonObject summaries = ((JsonObject) result.details()).getObject(ToolSearchTool.DETAILS_SUMMARIES_KEY);
        assertEquals("List recent orders.", summaries.getString("crm_list_orders"));

        ToolResult customDetails = ToolResult.of(
                List.of(),
                JsonObject.builder()
                        .put(
                                ToolSearchTool.DETAILS_DISCOVERED_TOOLS_KEY,
                                JsonArray.of(JsonString.of("a"), JsonString.of(" "), JsonString.of("a"), JsonString.of("b")))
                        .build(),
                false);
        assertEquals(List.of("a", "b"), ToolSearchTool.extractDiscoveredTools(customDetails));
        assertEquals(List.of(), ToolSearchTool.extractDiscoveredTools(null));
    }

    private static ToolCallContext newCallContext() {
        SessionKey sessionKey = SessionKey.of("sess-search");
        return new ToolCallContext(
                sessionKey,
                RunKey.of(sessionKey, "run-search"),
                "call-search-1",
                "exec-search-1",
                0,
                CancellationToken.none(),
                ToolUpdateSink.noop());
    }

    /** Sample annotated bean exercising {@link JaTool#deferred()} and {@link JaTool#tags()}. */
    public static final class SampleAnnotatedTools {
        /** Deferred billing lookup tool. */
        @JaTool(
                name = "lookupInvoice",
                description = "Fetch invoice record by id.",
                readOnly = true,
                deferred = true,
                tags = {" Billing ", "FINANCE", ""})
        public String lookupInvoice(String invoiceId) {
            return invoiceId;
        }

        /** Eager ping tool using default deferral settings. */
        @JaTool(description = "Health ping.")
        public String ping() {
            return "pong";
        }
    }
}
