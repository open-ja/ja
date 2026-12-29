/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Verifies contract validation, immutability, and default names for the content guardrail SPI.
 *
 * @author kongweiguang
 */
class ContentGuardSpiTest {
    private static final SessionKey SESSION_KEY = SessionKey.of("spi-session");

    @Test
    void decisionBranchesAndNormalization() {
        ContentGuardDecision allow = ContentGuardDecision.allow();
        assertSame(ContentGuardDecision.ALLOW, allow);
        assertTrue(allow instanceof ContentGuardDecision.Allow);

        UserMessage transformedMsg = UserMessage.text("clean");
        ContentGuardDecision.Transform transform =
                new ContentGuardDecision.Transform(transformedMsg, "  redacted  ");
        assertSame(transformedMsg, transform.transformed());
        assertEquals("redacted", transform.reason());

        ContentGuardDecision.Transform blankReason =
                new ContentGuardDecision.Transform(transformedMsg, "   ");
        assertEquals("", blankReason.reason());

        ContentGuardDecision.Transform nullReason =
                new ContentGuardDecision.Transform(transformedMsg, null);
        assertEquals("", nullReason.reason());

        ContentGuardDecision.Reject reject = new ContentGuardDecision.Reject(
                JaErrorCode.EXECUTION_REJECTED, "blocked", "  policy  ");
        assertEquals(JaErrorCode.EXECUTION_REJECTED, reject.errorCode());
        assertEquals("blocked", reject.safeMessage());
        assertEquals("policy", reject.reason());

        ContentGuardDecision.Retry retry =
                new ContentGuardDecision.Retry("Remove PII", null);
        assertEquals("Remove PII", retry.correctiveFeedback());
        assertEquals("", retry.reason());

        assertThrows(NullPointerException.class, () -> new ContentGuardDecision.Transform(null, "r"));
        assertThrows(NullPointerException.class, () -> new ContentGuardDecision.Reject(null, "m", "r"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ContentGuardDecision.Reject(JaErrorCode.INVALID_ARGUMENT, "  ", "r"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ContentGuardDecision.Retry("  ", "r"));
    }

    @Test
    void contextsFreezeMetadataAndValidateBounds() {
        Map<String, String> mutable = new HashMap<>();
        mutable.put("tenantRole", "user");

        InputGuardContext inputCtx =
                new InputGuardContext(SESSION_KEY, "run-1", InputGuardContext.SOURCE_START, mutable);
        OutputGuardContext outputCtx =
                new OutputGuardContext(SESSION_KEY, "run-1", 0, 1, mutable);

        mutable.put("tenantRole", "admin");
        assertEquals("user", inputCtx.metadata().get("tenantRole"));
        assertEquals("user", outputCtx.metadata().get("tenantRole"));
        assertThrows(UnsupportedOperationException.class, () -> inputCtx.metadata().put("k", "v"));
        assertThrows(UnsupportedOperationException.class, () -> outputCtx.metadata().put("k", "v"));

        InputGuardContext emptyMetaInput =
                new InputGuardContext(SESSION_KEY, "run-2", InputGuardContext.SOURCE_STEER, null);
        assertTrue(emptyMetaInput.metadata().isEmpty());
        OutputGuardContext emptyMetaOutput =
                new OutputGuardContext(SESSION_KEY, "run-3", 2, 0);
        assertTrue(emptyMetaOutput.metadata().isEmpty());

        assertThrows(IllegalArgumentException.class, () -> new InputGuardContext(SESSION_KEY, " ", "start"));
        assertThrows(IllegalArgumentException.class, () -> new InputGuardContext(SESSION_KEY, "r", " "));
        assertThrows(IllegalArgumentException.class, () -> new OutputGuardContext(SESSION_KEY, "r", -1, 0));
        assertThrows(IllegalArgumentException.class, () -> new OutputGuardContext(SESSION_KEY, "r", 0, -1));
    }

    @Test
    void defaultGuardrailNamesHandleLambdas() {
        InputGuardrail inputLambda = (ctx, msg) -> ContentGuardDecision.allow();
        OutputGuardrail outputLambda = (ctx, msg) -> ContentGuardDecision.allow();

        assertFalse(inputLambda.name().isBlank());
        assertFalse(outputLambda.name().isBlank());

        AssistantMessage reply = new AssistantMessage(
                List.of(TextContent.of("ok")),
                "mock",
                "mock",
                "mock-1",
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.EPOCH,
                Duration.ZERO);
        assertEquals(
                ContentGuardDecision.ALLOW,
                inputLambda.evaluate(
                        new InputGuardContext(SESSION_KEY, "run-1", InputGuardContext.SOURCE_FOLLOW_UP),
                        UserMessage.text("hi")));
        assertEquals(
                ContentGuardDecision.ALLOW,
                outputLambda.evaluate(
                        new OutputGuardContext(SESSION_KEY, "run-1", 0, 0),
                        reply));
    }
}
