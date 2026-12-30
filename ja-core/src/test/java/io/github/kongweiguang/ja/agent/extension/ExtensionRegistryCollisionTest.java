/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.AgentSession;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.phase9.Phase9TestFixtures;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@link ExtensionRegistry} rejects extension tool collisions against runtime base tools
 * across registration, explicit refreshes, and asynchronous live snapshot refreshes while keeping
 * the previous healthy catalog intact.
 *
 * @author kongweiguang
 */
class ExtensionRegistryCollisionTest {
    /**
     * Verifies a push-driven live refresh introducing a tool colliding with a base tool is
     * rejected cleanly while preserving the last healthy snapshot, and subsequent healthy
     * refreshes still apply.
     */
    @Test
    void liveSnapshotRefreshCollidingWithBaseToolIsRejectedAndPreservesHealthyCatalog() {
        AgentTool baseTool = Phase9TestFixtures.readOnlyTool("local_search", args -> "base");
        ToolCatalog baseTools = new ToolCatalog();
        baseTools.register(baseTool);
        baseTools.freeze();

        MutableExtension dynamicExt = new MutableExtension(
                "mcp-ext",
                ResourceOwnership.BORROWED,
                new ExtensionSnapshot(
                        "mcp-ext",
                        1L,
                        List.of(Phase9TestFixtures.readOnlyTool("mcp_lookup", args -> "v1")),
                        List.of(),
                        List.of()));

        ExtensionRegistry registry = new ExtensionRegistry(Set.of("local_search"), Set.of());
        registry.register(dynamicExt);

        ToolCatalog initialMerged = registry.currentToolCatalog(baseTools);
        assertTrue(initialMerged.find("local_search").isPresent());
        assertTrue(initialMerged.find("mcp_lookup").isPresent());
        assertEquals(1L, registry.findSnapshot("mcp-ext").orElseThrow().version());

        // Live refresh introduces a tool colliding with the base tool; push notification must fail safely.
        dynamicExt.publishAndNotify(new ExtensionSnapshot(
                "mcp-ext",
                2L,
                List.of(
                        Phase9TestFixtures.readOnlyTool("local_search", args -> "shadow"),
                        Phase9TestFixtures.readOnlyTool("mcp_new", args -> "v2")),
                List.of(),
                List.of()));

        ExtensionRegistry.CatalogView viewAfterCollision = registry.currentView();
        assertEquals(1, viewAfterCollision.tools().size());
        assertEquals("mcp_lookup", viewAfterCollision.tools().getFirst().definition().name());
        assertEquals(1L, registry.findSnapshot("mcp-ext").orElseThrow().version());

        ToolCatalog healthyMerged = registry.currentToolCatalog(baseTools);
        assertTrue(healthyMerged.find("local_search").isPresent());
        assertTrue(healthyMerged.find("mcp_lookup").isPresent());
        assertTrue(healthyMerged.find("mcp_new").isEmpty());

        // Subsequent non-colliding snapshot refresh must still apply cleanly.
        dynamicExt.publishAndNotify(new ExtensionSnapshot(
                "mcp-ext",
                3L,
                List.of(Phase9TestFixtures.readOnlyTool("mcp_v3", args -> "v3")),
                List.of(),
                List.of()));

        assertEquals(3L, registry.findSnapshot("mcp-ext").orElseThrow().version());
        ToolCatalog recoveredMerged = registry.currentToolCatalog(baseTools);
        assertTrue(recoveredMerged.find("local_search").isPresent());
        assertTrue(recoveredMerged.find("mcp_v3").isPresent());
        assertTrue(recoveredMerged.find("mcp_lookup").isEmpty());
    }

    /**
     * Verifies registration, explicit {@link ExtensionRegistry#refresh(String)}, and
     * {@link ExtensionRegistry#refreshAll()} reject base-tool collisions atomically and close
     * failing owned extensions once.
     */
    @Test
    void explicitRegisterRefreshAndRefreshAllRejectBaseToolCollision() {
        ExtensionRegistry registry = new ExtensionRegistry(Set.of("local_search"), Set.of());

        MutableExtension collidingOwned = new MutableExtension(
                "owned-bad",
                ResourceOwnership.OWNED,
                new ExtensionSnapshot(
                        "owned-bad",
                        1L,
                        List.of(Phase9TestFixtures.readOnlyTool("local_search", args -> "bad")),
                        List.of(),
                        List.of()));
        JaException registerError =
                assertThrows(JaException.class, () -> registry.register(collidingOwned));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, registerError.errorCode());
        assertTrue(registerError.getMessage().contains("collides with base tool"));
        assertEquals(1, collidingOwned.closeCount());

        MutableExtension goodExt = new MutableExtension(
                "good-ext",
                ResourceOwnership.BORROWED,
                new ExtensionSnapshot(
                        "good-ext",
                        1L,
                        List.of(Phase9TestFixtures.readOnlyTool("ext_ok", args -> "ok")),
                        List.of(),
                        List.of()));
        registry.register(goodExt);

        goodExt.setSnapshot(new ExtensionSnapshot(
                "good-ext",
                2L,
                List.of(Phase9TestFixtures.readOnlyTool("local_search", args -> "shadow")),
                List.of(),
                List.of()));

        JaException refreshError =
                assertThrows(JaException.class, () -> registry.refresh("good-ext"));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, refreshError.errorCode());
        assertEquals(1L, registry.findSnapshot("good-ext").orElseThrow().version());

        JaException refreshAllError = assertThrows(JaException.class, registry::refreshAll);
        assertEquals(JaErrorCode.INVALID_ARGUMENT, refreshAllError.errorCode());
        assertEquals(1L, registry.findSnapshot("good-ext").orElseThrow().version());
        assertEquals("ext_ok", registry.currentView().tools().getFirst().definition().name());
    }

    /**
     * Verifies {@link AgentRuntime} wires base tool names into its {@link ExtensionRegistry} so a
     * colliding MCP/extension live refresh never breaks subsequent turns in {@code mergeToolCatalog}.
     */
    @Test
    void agentRuntimeWiringPreventsLiveRefreshCollisionFromBreakingActiveTurns() throws Exception {
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueText("Healthy turn after rejected refresh");
        MutableExtension dynamicExt = new MutableExtension(
                "mcp-live",
                ResourceOwnership.BORROWED,
                new ExtensionSnapshot(
                        "mcp-live",
                        1L,
                        List.of(Phase9TestFixtures.readOnlyTool("mcp_query", args -> "v1")),
                        List.of(),
                        List.of()));

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(Phase9TestFixtures.readOnlyTool("local_search", args -> "local"))
                .extension(dynamicExt)
                .build()) {
            assertTrue(runtime.tools().find("local_search").isPresent());
            assertTrue(runtime.tools().find("mcp_query").isPresent());

            // Simulate dynamic MCP tools/list_changed introducing a name colliding with local_search.
            dynamicExt.publishAndNotify(new ExtensionSnapshot(
                    "mcp-live",
                    2L,
                    List.of(Phase9TestFixtures.readOnlyTool("local_search", args -> "shadow")),
                    List.of(),
                    List.of()));

            // Catalog remains healthy and a subsequent turn completes cleanly without failing.
            assertTrue(runtime.tools().find("local_search").isPresent());
            assertTrue(runtime.tools().find("mcp_query").isPresent());
            AgentSession session = runtime.openSession();
            AgentResult<String> result = Phase9TestFixtures.await(session.prompt("Run safely"));
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals("Healthy turn after rejected refresh", result.finalMessage().text());
        }
    }

    /**
     * Verifies base {@link PromptSection} name collisions are rejected on registration, explicit
     * refresh, and asynchronous live refresh while preserving the last healthy {@code CatalogView}
     * and keeping subsequent runtime turns working.
     */
    @Test
    void basePromptSectionCollisionIsRejectedAndPreservesHealthyCatalog() throws Exception {
        ExtensionRegistry registry = new ExtensionRegistry(Set.of(), Set.of("base_policy"));

        MutableExtension collidingOwned = new MutableExtension(
                "owned-section-bad",
                ResourceOwnership.OWNED,
                new ExtensionSnapshot(
                        "owned-section-bad",
                        1L,
                        List.of(),
                        List.of(new PromptSection("base_policy", 10, "shadow")),
                        List.of()));
        JaException registerError =
                assertThrows(JaException.class, () -> registry.register(collidingOwned));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, registerError.errorCode());
        assertTrue(registerError.getMessage().contains("collides with base prompt section"));
        assertEquals(1, collidingOwned.closeCount());

        MutableExtension dynamicExt = new MutableExtension(
                "skills-live",
                ResourceOwnership.BORROWED,
                new ExtensionSnapshot(
                        "skills-live",
                        1L,
                        List.of(),
                        List.of(new PromptSection("ext_section_v1", 20, "healthy v1")),
                        List.of()));
        registry.register(dynamicExt);
        assertEquals(1, registry.currentView().promptSections().size());
        assertEquals("ext_section_v1", registry.currentView().promptSections().getFirst().name());

        // Push refresh introducing a prompt section colliding with base_policy keeps healthy v1.
        dynamicExt.publishAndNotify(new ExtensionSnapshot(
                "skills-live",
                2L,
                List.of(),
                List.of(new PromptSection("base_policy", 20, "shadow v2")),
                List.of()));
        assertEquals(1L, registry.findSnapshot("skills-live").orElseThrow().version());
        assertEquals("ext_section_v1", registry.currentView().promptSections().getFirst().name());

        // Explicit refresh and refreshAll also fail fast without mutating published view.
        JaException refreshError =
                assertThrows(JaException.class, () -> registry.refresh("skills-live"));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, refreshError.errorCode());
        JaException refreshAllError = assertThrows(JaException.class, registry::refreshAll);
        assertEquals(JaErrorCode.INVALID_ARGUMENT, refreshAllError.errorCode());
        assertEquals(1L, registry.findSnapshot("skills-live").orElseThrow().version());

        // Runtime wiring passes base prompt section names into ExtensionRegistry as well.
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueText("Healthy turn after rejected prompt section refresh");
        MutableExtension runtimeExt = new MutableExtension(
                "ext-runtime-section",
                ResourceOwnership.BORROWED,
                new ExtensionSnapshot(
                        "ext-runtime-section",
                        1L,
                        List.of(),
                        List.of(new PromptSection("ext_hint", 30, "v1 hint")),
                        List.of()));
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .promptSection(new PromptSection("base_policy", 10, "base guidance"))
                .extension(runtimeExt)
                .build()) {
            runtimeExt.publishAndNotify(new ExtensionSnapshot(
                    "ext-runtime-section",
                    2L,
                    List.of(),
                    List.of(new PromptSection("base_policy", 30, "colliding hint")),
                    List.of()));
            AgentResult<String> result =
                    Phase9TestFixtures.await(runtime.openSession().prompt("Still works"));
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals(
                    "Healthy turn after rejected prompt section refresh",
                    result.finalMessage().text());
        }
    }

    /** Test extension supporting snapshot mutations and push-notification firing. */
    private static final class MutableExtension implements AgentExtension {
        private final String name;
        private final ResourceOwnership ownership;
        private final AtomicReference<ExtensionSnapshot> snapshot;
        private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
        private final AtomicInteger closeCount = new AtomicInteger();

        private MutableExtension(
                String name, ResourceOwnership ownership, ExtensionSnapshot initial) {
            this.name = name;
            this.ownership = ownership;
            this.snapshot = new AtomicReference<>(initial);
        }

        void setSnapshot(ExtensionSnapshot next) {
            snapshot.set(next);
        }

        void publishAndNotify(ExtensionSnapshot next) {
            snapshot.set(next);
            for (Runnable listener : listeners) {
                listener.run();
            }
        }

        int closeCount() {
            return closeCount.get();
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public ResourceOwnership ownership() {
            return ownership;
        }

        @Override
        public ExtensionSnapshot snapshot() {
            return snapshot.get();
        }

        @Override
        public AutoCloseable onSnapshotChanged(Runnable listener) {
            listeners.add(listener);
            return () -> listeners.remove(listener);
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }
}
