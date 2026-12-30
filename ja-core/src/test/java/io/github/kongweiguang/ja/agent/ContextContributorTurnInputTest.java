/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.context.ContextManager;
import io.github.kongweiguang.ja.agent.context.DefaultTokenEstimator;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.middleware.ContextContribution;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.phase9.Phase9TestFixtures;
import io.github.kongweiguang.ja.agent.profile.RequestPlanner;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.run.TurnContext;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@link TurnContext#turnInputMessages()}, {@link TurnContext#latestUserText()}, and
 * end-to-end configurable {@code contributorTimeout} propagation for {@link ContextContributor}s.
 *
 * @author kongweiguang
 */
class ContextContributorTurnInputTest {
    /** Verifies {@link TurnContext#latestUserText()} handles empty, blank, multimodal, and trailing inputs. */
    @Test
    void turnContextLatestUserTextExtractsMultimodalAndTrailingNonBlankText() {
        SessionKey sessionKey = new SessionKey("tenant-1", "user-1", "sess-1");
        RunKey runKey = RunKey.of(sessionKey, "run-1");
        ModelRef model = ModelRef.mock("m");

        TurnContext empty = new TurnContext(
                sessionKey, runKey, 0, model, ThinkingLevel.OFF,
                Usage.ZERO, Usage.ZERO, "default", null, List.of(), List.of());
        assertEquals(Optional.empty(), empty.latestUserText());

        TurnContext blankOnly = new TurnContext(
                sessionKey, runKey, 0, model, ThinkingLevel.OFF,
                Usage.ZERO, Usage.ZERO, "default", null, List.of(),
                List.of(UserMessage.text("   \n\t  ")));
        assertEquals(Optional.empty(), blankOnly.latestUserText());

        UserMessage multimodal = new UserMessage(
                List.of(
                        TextContent.of("Line one"),
                        new ImageContent("AQID", "image/png"),
                        TextContent.of("   "),
                        TextContent.of("Line two")),
                Instant.EPOCH);
        UserMessage imageOnly = new UserMessage(
                List.of(new ImageContent("AQID", "image/png")),
                Instant.EPOCH);
        List<Message> mutableSource = new ArrayList<>();
        mutableSource.add(multimodal);
        mutableSource.add(imageOnly);

        TurnContext ctx = new TurnContext(
                sessionKey, runKey, 1, model, ThinkingLevel.OFF,
                Usage.ZERO, Usage.ZERO, "default", null, List.of(), mutableSource);
        mutableSource.clear();

        assertEquals(2, ctx.turnInputMessages().size());
        assertEquals(Optional.of("Line one\nLine two"), ctx.latestUserText());
    }

    /**
     * Verifies a {@link ContextContributor} receives the active user input messages and
     * {@link TurnContext#latestUserText()} across initial prompt, steering, and follow-up turns.
     */
    @Test
    void contextContributorReceivesInitialSteeringAndFollowUpTurnInputs() throws Exception {
        record ObservedTurn(int turnIndex, int inputCount, Optional<String> latestUserText) {
        }

        List<ObservedTurn> observations = new CopyOnWriteArrayList<>();
        AtomicReference<AgentRun<String>> runRef = new AtomicReference<>();
        CountDownLatch runAssigned = new CountDownLatch(1);

        ContextContributor memoryContributor = (context, cancellation) -> {
            observations.add(new ObservedTurn(
                    context.turnIndex(),
                    context.turnInputMessages().size(),
                    context.latestUserText()));
            String query = context.latestUserText().orElse("none");
            return CompletableFuture.completedFuture(List.of(
                    new ContextContribution("memory", "recalled-for:" + query, 100, 128, "user")));
        };

        AgentTool lookupTool = Phase9TestFixtures.readOnlyTool("lookup_order", args -> {
            try {
                assertTrue(runAssigned.await(5L, TimeUnit.SECONDS));
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for run handle", error);
            }
            runRef.get().steer(UserMessage.text("steer: prioritize VIP orders"));
            return "order-42-ok";
        });

        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueToolCall("call-1", "lookup_order", JsonObject.empty())
                .enqueue((req, cancel) -> {
                    // Queue a follow-up while the steered turn is active so turn 2 runs next.
                    runRef.get().followUp(UserMessage.text("follow-up: include invoice summary"));
                    var reply = Phase9TestFixtures.assistantMessage(
                            List.of(TextContent.of("Steered reply")),
                            StopReason.STOP,
                            Usage.ZERO,
                            req.model());
                    return Phase9TestFixtures.ScriptedProvider.emitAssistant(
                            reply, List.of("Steered reply"), null);
                })
                .enqueueText("Follow-up reply");

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .tool(lookupTool)
                .contextContributor(memoryContributor)
                .build()) {
            AgentSession session = runtime.openSession();
            AgentRun<String> run = session.prompt("Check order #42");
            runRef.set(run);
            runAssigned.countDown();

            AgentResult<String> result = Phase9TestFixtures.await(run);
            assertEquals(RunState.COMPLETED, result.state());
            assertEquals(3, result.turnCount());
            assertEquals("Follow-up reply", result.finalMessage().text());

            assertEquals(3, observations.size());
            assertEquals(
                    new ObservedTurn(0, 1, Optional.of("Check order #42")),
                    observations.get(0));
            assertEquals(
                    new ObservedTurn(1, 1, Optional.of("steer: prioritize VIP orders")),
                    observations.get(1));
            assertEquals(
                    new ObservedTurn(2, 1, Optional.of("follow-up: include invoice summary")),
                    observations.get(2));

            assertEquals(3, provider.recordedRequests().size());
            assertTrue(provider.recordedRequests().get(0).dynamicContextPrompt()
                    .contains("recalled-for:Check order #42"));
            assertTrue(provider.recordedRequests().get(1).dynamicContextPrompt()
                    .contains("recalled-for:steer: prioritize VIP orders"));
            assertTrue(provider.recordedRequests().get(2).dynamicContextPrompt()
                    .contains("recalled-for:follow-up: include invoice summary"));
        }
    }

    /**
     * Verifies {@code contributorTimeout} validation and end-to-end enforcement through both
     * {@link RuntimeSettings} and {@link AgentRuntime.Builder#contributorTimeout(Duration)}.
     */
    @Test
    void configuredContributorTimeoutEnforcedViaBuilderAndRuntimeSettings() throws Exception {
        RuntimeSettings defaults = RuntimeSettings.defaults();
        assertNull(defaults.contributorTimeout());

        RuntimeSettings configured = defaults.toBuilder()
                .contributorTimeout(Duration.ofMillis(80L))
                .build();
        assertEquals(Duration.ofMillis(80L), configured.contributorTimeout());
        assertEquals(Duration.ofMillis(80L), configured.toBuilder().build().contributorTimeout());
        assertTrue(configured.toString().contains("contributorTimeout=PT0.08S"));

        assertThrows(
                JaException.class,
                () -> defaults.toBuilder().contributorTimeout(Duration.ZERO).build());
        assertThrows(
                JaException.class,
                () -> defaults.toBuilder().contributorTimeout(Duration.ofMillis(-10L)).build());
        assertThrows(
                JaException.class,
                () -> AgentRuntime.builder().contributorTimeout(Duration.ZERO));
        assertThrows(
                JaException.class,
                () -> AgentRuntime.builder().contributorTimeout(Duration.ofSeconds(-1L)));

        ContextContributor hangingContributor =
                (context, cancellation) -> new CompletableFuture<>();

        // 1. Configured via RuntimeSettings.
        Phase9TestFixtures.ScriptedProvider settingsProvider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueText("unreachable");
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(settingsProvider)
                .settings(configured)
                .contextContributor(hangingContributor)
                .build()) {
            assertEquals(Duration.ofMillis(80L), runtime.contributorTimeout());
            AgentSession session = runtime.openSession();
            long startNanos = System.nanoTime();
            AgentResult<String> result = Phase9TestFixtures.await(session.prompt("slow memory"));
            long elapsedMillis = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();

            assertEquals(RunState.FAILED, result.state());
            assertEquals(JaErrorCode.NETWORK_TIMEOUT, result.failure().errorCode());
            assertTrue(result.failure().getMessage().contains("PT0.08S"));
            assertTrue(elapsedMillis < 3_000L, "expected fast timeout, took " + elapsedMillis + "ms");
        }

        // 2. Explicit builder override also flows into RequestPlanner created by newRequestPlanner.
        Phase9TestFixtures.ScriptedProvider builderProvider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueText("unreachable");
        try (AgentRuntime runtime = Phase9TestFixtures.runtime(builderProvider)
                .settings(configured)
                .contributorTimeout(Duration.ofMillis(60L))
                .contextContributor(hangingContributor)
                .build()) {
            assertEquals(Duration.ofMillis(60L), runtime.contributorTimeout());
            RequestPlanner planner = runtime.newRequestPlanner(
                    new ContextManager(new DefaultTokenEstimator()), null);
            SessionKey sk = new SessionKey("t", "u", "s-planner");
            TurnContext ctx = new TurnContext(
                    sk,
                    RunKey.of(sk, "r-planner"),
                    0,
                    ModelRef.mock("test-model"),
                    ThinkingLevel.OFF,
                    Usage.ZERO,
                    Usage.ZERO,
                    "default",
                    null,
                    List.of(),
                    List.of(UserMessage.text("hello")));
            JaException timeoutError = assertThrows(
                    JaException.class,
                    () -> planner.collectContributions(ctx, CancellationToken.none()));
            assertEquals(JaErrorCode.NETWORK_TIMEOUT, timeoutError.errorCode());
            assertTrue(timeoutError.getMessage().contains("PT0.06S"));
        }
    }

    /**
     * Regression test ensuring externalized attachment-only and mixed user messages persisted via
     * {@link InMemoryAttachmentBlobStore} never fail {@code PREPARE_TURN} with a missing
     * {@code AttachmentResolver} error.
     */
    @Test
    void persistedExternalizedAttachmentsDoNotBreakTurnInputResolution() throws Exception {
        ModelRef multimodalModel = ModelRef.mock("doc-model")
                .withCapabilities(ModelCapabilities.anthropicOfficialDefaults());
        Phase9TestFixtures.ScriptedProvider provider = new Phase9TestFixtures.ScriptedProvider()
                .enqueueText("document-only-ok")
                .enqueueText("mixed-ok");
        List<Optional<String>> observedLatestTexts = new CopyOnWriteArrayList<>();

        try (AgentRuntime runtime = Phase9TestFixtures.runtime(provider)
                .model(multimodalModel)
                .contextContributor((ctx, cancel) -> {
                    observedLatestTexts.add(ctx.latestUserText());
                    return CompletableFuture.completedFuture(List.of());
                })
                .build()) {
            AgentSession session = runtime.openSession();
            String png1x1 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
            ImageContent image = new ImageContent(png1x1, "image/png");

            AgentResult<String> attachmentOnly = Phase9TestFixtures.await(
                    session.start(RunRequest.of(new UserMessage(List.of(image)))));
            assertEquals(RunState.COMPLETED, attachmentOnly.state());
            assertEquals("document-only-ok", attachmentOnly.finalMessage().text());

            AgentResult<String> mixed = Phase9TestFixtures.await(
                    session.start(RunRequest.of(new UserMessage(List.of(
                            TextContent.of("summarize attachment"), image)))));
            assertEquals(RunState.COMPLETED, mixed.state());
            assertEquals("mixed-ok", mixed.finalMessage().text());

            assertEquals(
                    List.of(Optional.empty(), Optional.of("summarize attachment")),
                    observedLatestTexts);
        }
    }
}
