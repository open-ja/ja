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

    /** Verifies {@link ToolFlags} normalizes tags defensively and preserves encounter order. */
    @Test
    void toolFlagsNormalizesTagsAndRoundTripsThroughBuilder() {
        assertFalse(ToolFlags.defaults().deferred());
        assertTrue(ToolFlags.defaults().tags().isEmpty());

        Set<String> rawTags = new LinkedHashSet<>(Arrays.asList(" Billing ", "", "  ", "CRM", "billing", null, "Orders"));
        ToolFlags flags = ToolFlags.builder()
                .readOnly(true)
                .deferred(true)
                .tags(rawTags)
                .build();

        assertTrue(flags.deferred());
        assertEquals(Set.of("billing", "crm", "orders"), flags.tags());
        assertEquals(List.of("billing", "crm", "orders"), new ArrayList<>(flags.tags()));
        assertThrows(UnsupportedOperationException.class, () -> flags.tags().add("extra"));

        ToolFlags roundTripped = flags.toBuilder().build();
        assertEquals(flags, roundTripped);

        ToolFlags varargsFlags = ToolFlags.builder().tags("  API ", "api", " ").build();
        assertEquals(Set.of("api"), varargsFlags.tags());
    }

    /** Verifies {@link ToolFlags#tags()} and {@link ToolSearchCandidate#tags()} preserve exact encounter order. */
    @Test
    void tagsPreserveExactEncounterOrderInToolFlagsAndCandidate() {
        List<String> orderedInput = Arrays.asList(" Zeta ", "ALPHA", "middle", "alpha", "Beta", "gamma", " ");
        List<String> expectedOrder = List.of("zeta", "alpha", "middle", "beta", "gamma");

        ToolFlags flags = ToolFlags.builder()
                .tags(new LinkedHashSet<>(orderedInput))
                .build();
        assertEquals(expectedOrder, new ArrayList<>(flags.tags()));
        assertThrows(UnsupportedOperationException.class, () -> flags.tags().add("extra"));

        ToolSearchCandidate candidate = new ToolSearchCandidate(
                "ordered_tool",
                "Verifies deterministic tag encounter order.",
                JsonObject.empty(),
                ToolOrigin.local(),
                new LinkedHashSet<>(orderedInput));
        assertEquals(expectedOrder, new ArrayList<>(candidate.tags()));
        assertThrows(UnsupportedOperationException.class, () -> candidate.tags().add("extra"));
    }

    /** Verifies {@link JaTool} propagates {@code deferred} and {@code tags} through reflective scanning. */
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

        AgentTool eagerTool = tools.stream()
                .filter(tool -> tool.definition().name().equals("ping"))
                .findFirst()
                .orElseThrow();
        assertFalse(eagerTool.flags().deferred());
        assertTrue(eagerTool.flags().tags().isEmpty());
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

    /** Verifies camelCase, PascalCase, double-underscore, singularization, and exact-match ranking. */
    @Test
    void bm25HandlesIdentifierSplittingSingularizationAndExactPriority() {
        ToolSearchCandidate exactSuffix = new ToolSearchCandidate(
                "mcp__crm__get_order",
                "Fetches customer order details.",
                JsonObject.empty(),
                ToolOrigin.mcp("crm", "get_order"),
                Set.of("crm"));
        ToolSearchCandidate camelCase = new ToolSearchCandidate(
                "getOrderById",
                "Look up orders by identifier.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of("orders"));
        ToolSearchCandidate partialMatch = new ToolSearchCandidate(
                "cancelOrder",
                "Cancels a pending order.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        ToolSearchCandidate unrelated = new ToolSearchCandidate(
                "sendEmail",
                "Sends an outbound notification message.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of("notifications"));

        Bm25ToolSearchStrategy strategy = Bm25ToolSearchStrategy.defaults();

        // Exact __-suffix match ranks first ahead of other matching tools.
        List<ToolSearchMatch> exactMatches = strategy.search(
                new ToolSearchQuery("get_order", 5),
                List.of(camelCase, partialMatch, exactSuffix, unrelated));
        assertEquals("mcp__crm__get_order", exactMatches.getFirst().toolName());
        assertFalse(exactMatches.stream().anyMatch(match -> match.toolName().equals("sendEmail")));

        // Plural query ("orders") matches camelCase getOrderById via singularization & coverage.
        List<ToolSearchMatch> pluralMatches = strategy.search(
                new ToolSearchQuery("get orders by id", 5),
                List.of(partialMatch, exactSuffix, camelCase, unrelated));
        assertEquals("getOrderById", pluralMatches.getFirst().toolName());
        assertEquals(3, pluralMatches.size());
    }

    /** Verifies Chinese/CJK queries match Chinese descriptions via unigram + bigram indexing. */
    @Test
    void bm25MatchesChineseQueriesAndDescriptions() {
        ToolSearchCandidate refundTool = new ToolSearchCandidate(
                "crm_refund_order",
                "处理客户订单退款与原路退回流程",
                JsonObject.builder()
                        .put("type", "object")
                        .put(
                                "properties",
                                JsonObject.builder()
                                        .put(
                                                "orderId",
                                                JsonObject.builder()
                                                        .put("type", "string")
                                                        .put("description", "需要退款的订单编号")
                                                        .build())
                                        .build())
                        .build(),
                ToolOrigin.local(),
                Set.of("售后", "财务"));
        ToolSearchCandidate invoiceTool = new ToolSearchCandidate(
                "finance_issue_invoice",
                "为已完成订单开具电子发票",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of("财务"));
        ToolSearchCandidate weatherTool = new ToolSearchCandidate(
                "weather_forecast",
                "查询城市实时天气预报",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());

        List<ToolSearchMatch> matches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("订单退款", 5),
                List.of(invoiceTool, weatherTool, refundTool));

        assertEquals(2, matches.size());
        assertEquals("crm_refund_order", matches.get(0).toolName());
        assertEquals("finance_issue_invoice", matches.get(1).toolName());
    }

    /** Verifies recursive JSON Schema parameter extraction and circular {@code $ref} cycle safety. */
    @Test
    void bm25IndexesNestedSchemaParametersAndGuardsCycles() {
        JsonObject cyclicSchema = JsonObject.builder()
                .put("type", "object")
                .put(
                        "$defs",
                        JsonObject.builder()
                                .put(
                                        "FilterNode",
                                        JsonObject.builder()
                                                .put("type", "object")
                                                .put(
                                                        "properties",
                                                        JsonObject.builder()
                                                                .put(
                                                                        "shipmentTrackingNumber",
                                                                        JsonObject.builder()
                                                                                .put("type", "string")
                                                                                .put(
                                                                                        "description",
                                                                                        "Carrier waybill identifier")
                                                                                .build())
                                                                .put(
                                                                        "next",
                                                                        JsonObject.builder()
                                                                                .put("$ref", "#/$defs/FilterNode")
                                                                                .build())
                                                                .build())
                                                .build())
                                .build())
                .put(
                        "properties",
                        JsonObject.builder()
                                .put("filter", JsonObject.builder().put("$ref", "#/$defs/FilterNode").build())
                                .build())
                .build();

        ToolSearchCandidate logistics = new ToolSearchCandidate(
                "query_parcel",
                "Inspects delivery status.",
                cyclicSchema,
                ToolOrigin.local(),
                Set.of());
        ToolSearchCandidate other = new ToolSearchCandidate(
                "query_user",
                "Inspects user profile.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());

        List<ToolSearchMatch> matches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("waybill shipment tracking", 5),
                List.of(other, logistics));

        assertEquals(1, matches.size());
        assertEquals("query_parcel", matches.getFirst().toolName());
    }

    /** Verifies field weighting (name > tag > origin) and deterministic alphabetical tie-breaking. */
    @Test
    void bm25EnforcesFieldWeightsAndDeterministicTieBreak() {
        ToolSearchCandidate nameHit = new ToolSearchCandidate(
                "ledger_export",
                "Exports data.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        ToolSearchCandidate tagHit = new ToolSearchCandidate(
                "accounting_dump",
                "Exports data.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of("ledger"));
        ToolSearchCandidate originHit = new ToolSearchCandidate(
                "data_dump",
                "Exports data.",
                JsonObject.empty(),
                ToolOrigin.extension("ledger"),
                Set.of());

        List<ToolSearchMatch> weighted = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("ledger", 5),
                List.of(originHit, tagHit, nameHit));
        assertEquals(
                List.of("ledger_export", "accounting_dump", "data_dump"),
                weighted.stream().map(ToolSearchMatch::toolName).toList());

        ToolSearchCandidate toolB = new ToolSearchCandidate(
                "b_tool", "Performs diagnostics.", JsonObject.empty(), ToolOrigin.local(), Set.of());
        ToolSearchCandidate toolA = new ToolSearchCandidate(
                "a_tool", "Performs diagnostics.", JsonObject.empty(), ToolOrigin.local(), Set.of());
        List<ToolSearchMatch> tied = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("diagnostics", 5),
                List.of(toolB, toolA));
        assertEquals(List.of("a_tool", "b_tool"), tied.stream().map(ToolSearchMatch::toolName).toList());
    }

    /**
     * Verifies {@link ToolSearchTool} exposes static prompt-cache-safe metadata, strips unauthorized
     * names returned by a custom strategy, deduplicates results, and populates structured details.
     */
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
        assertEquals(10, tool.definition().parameters().getObject("properties").getObject("limit").getInt("maximum"));
        assertTrue(tool.flags().readOnly());
        assertTrue(tool.flags().concurrencySafe());
        assertTrue(tool.flags().evictable());
        assertTrue(tool.flags().prunable());
        assertFalse(tool.flags().requiresApproval());
        assertFalse(tool.flags().returnDirect());
        assertEquals(ReplayPolicy.SAFE, tool.flags().replayPolicy());
        assertEquals(ToolExecutionTarget.HOST, tool.flags().executionTarget());
        assertFalse(tool.flags().deferred());

        ToolCallContext context = newCallContext();
        ToolResult result = tool.execute(
                        context,
                        JsonObject.builder().put("query", "order").put("limit", 1).build(),
                        CancellationToken.none(),
                        ToolUpdateSink.noop())
                .toCompletableFuture()
                .get(5L, TimeUnit.SECONDS);

        assertFalse(result.isError());
        assertEquals(List.of("crm_get_order"), ToolSearchTool.extractDiscoveredTools(result));
        assertTrue(result.text().contains("Loaded 1 tool(s). They are available on your next turn:"));
        assertTrue(result.text().contains("- crm_get_order: Read order status."));
        assertFalse(result.text().contains("admin_delete_database"));
        JsonObject singleSummaries =
                ((JsonObject) result.details()).getObject(ToolSearchTool.DETAILS_SUMMARIES_KEY);
        assertEquals("Read order status.", singleSummaries.getString("crm_get_order"));
        assertEquals(1, singleSummaries.size());

        // Higher limit loads both authorized tools without the unauthorized or duplicate entries.
        ToolResult twoResult = tool.execute(
                        context,
                        JsonObject.builder().put("query", "order").put("limit", 5).build(),
                        CancellationToken.none(),
                        ToolUpdateSink.noop())
                .toCompletableFuture()
                .get(5L, TimeUnit.SECONDS);
        assertEquals(
                List.of("crm_get_order", "crm_list_orders"),
                ToolSearchTool.extractDiscoveredTools(twoResult));
        assertTrue(twoResult.text().contains("- crm_list_orders: List recent orders."));
        JsonObject twoSummaries =
                ((JsonObject) twoResult.details()).getObject(ToolSearchTool.DETAILS_SUMMARIES_KEY);
        assertEquals("Read order status.", twoSummaries.getString("crm_get_order"));
        assertEquals("List recent orders.", twoSummaries.getString("crm_list_orders"));

        // Empty candidate match returns a non-error message and empty discoveredTools/summaries.
        ToolSearchTool emptyTool = new ToolSearchTool(ToolSearchOptions.defaults(), runKey -> List.of(allowedOne));
        ToolResult noMatch = emptyTool.execute(
                        context,
                        JsonObject.builder().put("query", "quantum_teleport").build(),
                        CancellationToken.none(),
                        ToolUpdateSink.noop())
                .toCompletableFuture()
                .get(5L, TimeUnit.SECONDS);
        assertFalse(noMatch.isError());
        assertTrue(noMatch.text().contains("No matching deferred tools found for query: quantum_teleport"));
        assertEquals(List.of(), ToolSearchTool.extractDiscoveredTools(noMatch));
        assertEquals(
                0,
                ((JsonObject) noMatch.details())
                        .getObject(ToolSearchTool.DETAILS_SUMMARIES_KEY)
                        .size());

        // Blank query returns a model-recoverable error.
        ToolResult invalid = emptyTool.execute(
                        context,
                        JsonObject.builder().put("query", "   ").build(),
                        CancellationToken.none(),
                        ToolUpdateSink.noop())
                .toCompletableFuture()
                .get(5L, TimeUnit.SECONDS);
        assertTrue(invalid.isError());
        assertEquals(List.of(), ToolSearchTool.extractDiscoveredTools(invalid));
        assertEquals(List.of(), ToolSearchTool.extractDiscoveredTools(null));

        // Malformed details array ignores non-strings and blanks cleanly.
        ToolResult customDetails = ToolResult.of(
                List.of(),
                JsonObject.builder()
                        .put(
                                ToolSearchTool.DETAILS_DISCOVERED_TOOLS_KEY,
                                JsonArray.of(JsonString.of("a"), JsonString.of(" "), JsonString.of("a"), JsonString.of("b")))
                        .build(),
                false);
        assertEquals(List.of("a", "b"), ToolSearchTool.extractDiscoveredTools(customDetails));

        // Error tool results never yield discovered tools even if details contains an array.
        ToolResult errorWithDetails = ToolResult.of(
                List.of(),
                JsonObject.builder()
                        .put(
                                ToolSearchTool.DETAILS_DISCOVERED_TOOLS_KEY,
                                JsonArray.of(JsonString.of("a"), JsonString.of("b")))
                        .build(),
                true);
        assertEquals(List.of(), ToolSearchTool.extractDiscoveredTools(errorWithDetails));
    }

    /**
     * Verifies schema CJK unigram indexing uses its own cap independent of tool description length
     * so long Chinese descriptions never starve single-character CJK schema queries.
     */
    @Test
    void bm25IndexesSchemaCjkUnigramsIndependentlyOfLongChineseDescription() {
        String longDescription = "客户服务业务处理说明".repeat(60); // 600 CJK chars > MAX_SCHEMA_TOKENS (512)
        assertFalse(longDescription.contains("票"));
        JsonObject schema = JsonObject.builder()
                .put("type", "object")
                .put(
                        "properties",
                        JsonObject.builder()
                                .put(
                                        "receiptCode",
                                        JsonObject.builder()
                                                .put("type", "string")
                                                .put("description", "电子发票编号")
                                                .build())
                                .build())
                .build();
        ToolSearchCandidate target = new ToolSearchCandidate(
                "long_cn_desc_tool", longDescription, schema, ToolOrigin.local(), Set.of());
        ToolSearchCandidate unrelated = new ToolSearchCandidate(
                "other_cn_tool", "客户服务业务处理说明", JsonObject.empty(), ToolOrigin.local(), Set.of());

        List<ToolSearchMatch> matches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("票", 5), List.of(unrelated, target));
        assertEquals(List.of("long_cn_desc_tool"), matches.stream().map(ToolSearchMatch::toolName).toList());
    }

    /**
     * Verifies DAG {@code $defs} memoization prevents exponential blowup and TF inflation, RFC 6901
     * trailing empty segments resolve safely, CJK domain bigrams outrank scattered common unigrams,
     * singularization handles {@code statuses}/{@code aliases} without mangling {@code databases},
     * Unicode letters and untrimmed {@code __} names tokenize cleanly, and index caching reuses
     * pre-tokenized catalogs across repeated searches.
     */
    @Test
    void bm25HardeningCoversDagDosCjkRankingSingularizationUnicodeAndIndexCache() {
        // 1. Exponential diamond DAG schema (branching 4, depth 8 => 4^8 = 65,536 paths if unmemoized).
        JsonObject leaf = JsonObject.builder()
                .put("type", "object")
                .put(
                        "properties",
                        JsonObject.builder()
                                .put(
                                        "reconciliationToken",
                                        JsonObject.builder()
                                                .put("type", "string")
                                                .put("description", "Unique DAG leaf token")
                                                .build())
                                .build())
                .build();
        JsonObject.Builder defs = JsonObject.builder().put("Node0", leaf);
        for (int level = 1; level <= 6; level++) {
            String prevRef = "#/$defs/Node" + (level - 1);
            JsonObject refObj = JsonObject.builder().put("$ref", prevRef).build();
            defs.put(
                    "Node" + level,
                    JsonObject.builder()
                            .put("type", "object")
                            .put(
                                    "properties",
                                    JsonObject.builder()
                                            .put("b1", refObj)
                                            .put("b2", refObj)
                                            .put("b3", refObj)
                                            .put("b4", refObj)
                                            .build())
                            .build());
        }
        // Include an RFC 6901 trailing empty-key pointer ("#/$defs/EmptyHolder/properties/") as well.
        defs.put(
                "EmptyHolder",
                JsonObject.builder()
                        .put(
                                "properties",
                                JsonObject.builder()
                                        .put(
                                                "",
                                                JsonObject.builder()
                                                        .put("type", "string")
                                                        .put("description", "EmptyKeySentinel")
                                                        .build())
                                        .build())
                        .build());
        JsonObject dagSchema = JsonObject.builder()
                .put("type", "object")
                .put("$defs", defs.build())
                .put(
                        "properties",
                        JsonObject.builder()
                                .put("root", JsonObject.builder().put("$ref", "#/$defs/Node6").build())
                                .put("emptyRef", JsonObject.builder().put("$ref", "#/$defs/EmptyHolder/properties/").build())
                                .build())
                .build();

        ToolSearchCandidate dagTool = new ToolSearchCandidate(
                "dag_reconcile", "Reconciles DAG payloads.", dagSchema, ToolOrigin.local(), Set.of());
        ToolSearchCandidate plainTool = new ToolSearchCandidate(
                "plain_reconcile",
                "Reconciles reconciliationToken payloads.",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        long startNanos = System.nanoTime();
        List<ToolSearchMatch> dagMatches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("reconciliationToken", 5), List.of(dagTool, plainTool));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(elapsedMs < 2_000L, "DAG schema search should stay linear, took " + elapsedMs + "ms");
        assertEquals(2, dagMatches.size());

        List<ToolSearchMatch> rfcMatches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("EmptyKeySentinel", 5), List.of(dagTool, plainTool));
        assertEquals(List.of("dag_reconcile"), rfcMatches.stream().map(ToolSearchMatch::toolName).toList());

        // 2. CJK ranking inversion: 2-char domain bigram "订单" strictly beats scattered single chars.
        ToolSearchCandidate orderTool = new ToolSearchCandidate(
                "crm_order_detail",
                "客户订单详情",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        ToolSearchCandidate noisyCommonCharsTool = new ToolSearchCandidate(
                "log_cleanup_tool",
                "检查日志的表单清理工具",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        List<ToolSearchMatch> cjkMatches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("查询我的订单管理", 5),
                List.of(noisyCommonCharsTool, orderTool));
        assertEquals(1, cjkMatches.size());
        assertEquals("crm_order_detail", cjkMatches.getFirst().toolName());

        // Single-character CJK query still matches multi-character descriptions via unigram index.
        ToolSearchCandidate ticketTool = new ToolSearchCandidate(
                "invoice_issue", "开具电子发票", JsonObject.empty(), ToolOrigin.local(), Set.of());
        List<ToolSearchMatch> singleCjkMatches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("票", 5), List.of(orderTool, ticketTool));
        assertEquals(List.of("invoice_issue"), singleCjkMatches.stream().map(ToolSearchMatch::toolName).toList());

        // 3. Singularization edge cases: statuses -> status, aliases -> alias, databases -> database.
        assertEquals(List.of("status"), Bm25ToolSearchStrategy.tokenize("statuses"));
        assertEquals(List.of("status"), Bm25ToolSearchStrategy.tokenize("status"));
        assertEquals(List.of("alias"), Bm25ToolSearchStrategy.tokenize("aliases"));
        assertEquals(List.of("alias"), Bm25ToolSearchStrategy.tokenize("alias"));
        assertEquals(List.of("database"), Bm25ToolSearchStrategy.tokenize("databases"));
        assertEquals(List.of("database"), Bm25ToolSearchStrategy.tokenize("database"));

        // 4. Unicode non-ASCII Latin/Cyrillic tokenization and untrimmed double-underscore slicing.
        ToolSearchCandidate frenchTool = new ToolSearchCandidate(
                "  mcp__facturation__créerFacture  ",
                "Créer une réservation de facture client",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        ToolSearchCandidate cyrillicTool = new ToolSearchCandidate(
                "order_ru",
                "Получить статус заказа клиента",
                JsonObject.empty(),
                ToolOrigin.local(),
                Set.of());
        List<ToolSearchMatch> frenchMatches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("réservation créer", 5), List.of(cyrillicTool, frenchTool));
        assertEquals(
                List.of("  mcp__facturation__créerFacture  "),
                frenchMatches.stream().map(ToolSearchMatch::toolName).toList());
        List<ToolSearchMatch> cyrillicMatches = Bm25ToolSearchStrategy.defaults().search(
                new ToolSearchQuery("статус", 5), List.of(frenchTool, cyrillicTool));
        assertEquals(List.of("order_ru"), cyrillicMatches.stream().map(ToolSearchMatch::toolName).toList());

        // 5. Bounded index cache reuses pre-tokenized catalog across repeated searches.
        Bm25ToolSearchStrategy isolated = Bm25ToolSearchStrategy.createIsolatedForTest();
        List<ToolSearchCandidate> catalog = List.of(orderTool, ticketTool, frenchTool);
        isolated.search(new ToolSearchQuery("订单", 3), catalog);
        isolated.search(new ToolSearchQuery("发票", 3), List.copyOf(catalog));
        isolated.search(new ToolSearchQuery("réservation", 3), List.of(orderTool, ticketTool, frenchTool));
        assertEquals(1L, isolated.indexBuildCount());
    }

    /** Creates a minimal valid call context for tool unit tests. */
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
