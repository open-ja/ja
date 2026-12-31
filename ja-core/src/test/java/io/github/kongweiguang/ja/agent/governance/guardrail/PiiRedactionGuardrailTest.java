/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link PiiRedactionGuardrail} covering default rules, custom rules, attachments,
 * and idempotency.
 *
 * @author kongweiguang
 */
class PiiRedactionGuardrailTest {
    private static final SessionKey SESSION_KEY = SessionKey.of("pii-session");
    private static final InputGuardContext IN_CTX =
            new InputGuardContext(SESSION_KEY, "run-1", InputGuardContext.SOURCE_START);
    private static final OutputGuardContext OUT_CTX =
            new OutputGuardContext(SESSION_KEY, "run-1", 0, 0);

    @Test
    void allowsCleanMessagesWithoutTransforming() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        assertSame(
                ContentGuardDecision.ALLOW,
                guardrail.evaluate(IN_CTX, UserMessage.text("Release 2026-12-29, expr +12 - 34, order 1234567890123456.")));
        assertSame(
                ContentGuardDecision.ALLOW,
                guardrail.evaluate(OUT_CTX, assistant("All checks passed cleanly.", null)));
    }

    @Test
    void redactsCredentialsApiKeysEmailsAndPhonesIdempotently() {
        String githubToken = "ghp_1234567890abcdef1234567890abcdef";
        String raw = "Authorization: Bearer my-bearer-secret\n"
                + "key=sk-proj1234567890abcdef\n"
                + "gh=" + githubToken + "\n"
                + "aws=AKIAIOSFODNN7EXAMPLE\n"
                + "email=alice.smith@example.com\n"
                + "cn=13800138000\n"
                + "intl=+1 (415) 555-2671";

        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        ContentGuardDecision.Transform transform = assertInstanceOf(
                ContentGuardDecision.Transform.class,
                guardrail.evaluate(IN_CTX, UserMessage.text(raw)));

        UserMessage redacted = (UserMessage) transform.transformed();
        String text = ((TextContent) redacted.content().get(0)).text();
        assertFalse(text.contains("my-bearer-secret"));
        assertFalse(text.contains("sk-proj1234567890abcdef"));
        assertFalse(text.contains(githubToken));
        assertFalse(text.contains("AKIAIOSFODNN7EXAMPLE"));
        assertFalse(text.contains("alice.smith@example.com"));
        assertFalse(text.contains("13800138000"));
        assertFalse(text.contains("555-2671"));
        assertTrue(text.contains("[redacted]"));
        assertTrue(text.contains("[redacted-api-key]"));
        assertTrue(text.contains("[redacted-email]"));
        assertTrue(text.contains("[redacted-phone]"));

        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(IN_CTX, redacted));
    }

    @Test
    void preservesAttachmentsSignaturesThinkingToolCallsAndMetadata() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        Instant ts = Instant.parse("2026-06-01T12:00:00Z");
        ImageContent image = new ImageContent("aGVsbG8=", "image/png");
        UserMessage userMsg = new UserMessage(
                List.of(image, new TextContent("Contact bob@corp.io", "sig-u1")), ts);

        UserMessage updatedUser = (UserMessage) assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(IN_CTX, userMsg)).transformed();
        assertSame(image, updatedUser.content().get(0));
        assertEquals("sig-u1", ((TextContent) updatedUser.content().get(1)).textSignature());
        assertEquals("Contact [redacted-email]", ((TextContent) updatedUser.content().get(1)).text());

        ThinkingContent thinking = new ThinkingContent("internal note", "think-sig", false);
        ToolCall toolCall = ToolCall.of("call-1", "lookup", JsonObject.empty());
        AssistantMessage assistantMsg = new AssistantMessage(
                List.of(thinking, new TextContent("Reach alice@corp.io", "sig-a1"), toolCall),
                "openai-chat", "openai", "gpt-4o", "resp-99",
                new Usage(10, 5, 0, 0, 0, 15), StopReason.TOOL_USE, null, ts, Duration.ofMillis(420));

        AssistantMessage updatedAssistant = (AssistantMessage) assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(OUT_CTX, assistantMsg)).transformed();
        assertSame(thinking, updatedAssistant.content().get(0));
        assertSame(toolCall, updatedAssistant.content().get(2));
        assertEquals("Reach [redacted-email]", ((TextContent) updatedAssistant.content().get(1)).text());
        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(OUT_CTX, updatedAssistant));
    }

    @Test
    void redactsAssistantErrorMessageEvenWhenContentIsClean() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        AssistantMessage msg = assistant("Request failed", "Upstream rejected token=sk-secret999");

        AssistantMessage updated = (AssistantMessage) assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(OUT_CTX, msg)).transformed();
        assertEquals("Request failed", updated.text());
        assertFalse(updated.errorMessage().contains("sk-secret999"));
        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(OUT_CTX, updated));
    }

    @Test
    void supportsCustomRulesAndRuleValidation() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new PiiRedactionGuardrail.Rule(" ", Pattern.compile("x"), "[x]"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new PiiRedactionGuardrail.Rule("x", Pattern.compile("x"), " "));

        PiiRedactionGuardrail.Rule empRule = new PiiRedactionGuardrail.Rule(
                "emp_id", Pattern.compile("\\bEMP-[0-9]{5}\\b"), "[emp]");
        PiiRedactionGuardrail customOnly = new PiiRedactionGuardrail(false, List.of(empRule));
        UserMessage input = UserMessage.text("mail=a@b.com id=EMP-12345");
        UserMessage out = (UserMessage) assertInstanceOf(
                ContentGuardDecision.Transform.class, customOnly.evaluate(IN_CTX, input)).transformed();
        assertEquals("mail=a@b.com id=[emp]", ((TextContent) out.content().get(0)).text());

        PiiRedactionGuardrail extended = PiiRedactionGuardrail.withAdditionalRules(List.of(empRule));
        UserMessage outExt = (UserMessage) assertInstanceOf(
                ContentGuardDecision.Transform.class, extended.evaluate(IN_CTX, input)).transformed();
        assertEquals("mail=[redacted-email] id=[emp]", ((TextContent) outExt.content().get(0)).text());
    }

    private static AssistantMessage assistant(String text, String errorMessage) {
        return new AssistantMessage(
                List.of(TextContent.of(text)),
                "mock", "mock", "mock-1", null,
                Usage.ZERO, StopReason.STOP, errorMessage, Instant.EPOCH, Duration.ZERO);
    }
}
