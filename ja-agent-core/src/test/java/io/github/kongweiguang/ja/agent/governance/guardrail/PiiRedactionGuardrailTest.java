/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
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
 * Unit tests for {@link PiiRedactionGuardrail} covering credentials, PII rules, attachments, and idempotency.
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
                guardrail.evaluate(IN_CTX, UserMessage.text("Release scheduled for 2026-12-29, order 1234567890123456.")));
        assertSame(
                ContentGuardDecision.ALLOW,
                guardrail.evaluate(OUT_CTX, assistant("All checks passed cleanly.", null)));
    }

    @Test
    void redactsCredentialsJwtApiKeysAndPrivateKeysIdempotently() {
        String pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAtest\n-----END RSA PRIVATE KEY-----";
        String jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyXzEyMyJ9.signaturePart12345";
        String githubToken = "ghp_1234567890abcdef1234567890abcdef";
        String raw = "Authorization: Bearer my-bearer-secret\n"
                + "key=sk-proj1234567890abcdef\n"
                + "{\"password\":\"s3cr3t\"}\n"
                + "db=https://admin:hunter2@db.internal/prod\n"
                + "gh=" + githubToken + "\n"
                + "aws=AKIAIOSFODNN7EXAMPLE\n"
                + "jwt=" + jwt + "\n"
                + pem;

        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        ContentGuardDecision.Transform transform = assertInstanceOf(
                ContentGuardDecision.Transform.class,
                guardrail.evaluate(IN_CTX, UserMessage.text(raw)));

        UserMessage redacted = (UserMessage) transform.transformed();
        String text = ((TextContent) redacted.content().get(0)).text();
        assertFalse(text.contains("my-bearer-secret"));
        assertFalse(text.contains("sk-proj1234567890abcdef"));
        assertFalse(text.contains("s3cr3t"));
        assertFalse(text.contains("hunter2"));
        assertFalse(text.contains(githubToken));
        assertFalse(text.contains("AKIAIOSFODNN7EXAMPLE"));
        assertFalse(text.contains(jwt));
        assertFalse(text.contains("MIIEowIBAAKCAQEAtest"));
        assertTrue(text.contains("[redacted-private-key]"));
        assertTrue(text.contains("[redacted-jwt]"));
        assertTrue(text.contains("[redacted-api-key]"));
        assertTrue(text.contains("[redacted]"));

        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(IN_CTX, redacted));
    }

    @Test
    void doesNotDestroyBarePemHeaderMention() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        UserMessage msg = UserMessage.text("What does -----BEGIN RSA PRIVATE KEY----- mean in OpenSSL?");
        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(IN_CTX, msg));
    }

    @Test
    void redactsPiiWhileSkippingInvalidNumbersAndDates() {
        String raw = "email=alice.smith@example.com, "
                + "cn=13800138000, "
                + "cn86=+86 13912345678, "
                + "intl=+1 (415) 555-2671, "
                + "id=11010119900101123X, "
                + "card=4111-1111-1111-1111, "
                + "invalidCard=4111-1111-1111-1112, "
                + "zeros=0000000000000000, "
                + "date=2026-12-29, "
                + "expr=+12 - 34";

        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        ContentGuardDecision.Transform transform = assertInstanceOf(
                ContentGuardDecision.Transform.class,
                guardrail.evaluate(IN_CTX, UserMessage.text(raw)));

        UserMessage redacted = (UserMessage) transform.transformed();
        String text = ((TextContent) redacted.content().get(0)).text();
        assertFalse(text.contains("alice.smith@example.com"));
        assertFalse(text.contains("13800138000"));
        assertFalse(text.contains("13912345678"));
        assertFalse(text.contains("555-2671"));
        assertFalse(text.contains("11010119900101123X"));
        assertFalse(text.contains("4111-1111-1111-1111"));
        assertTrue(text.contains("4111-1111-1111-1112"));
        assertTrue(text.contains("0000000000000000"));
        assertTrue(text.contains("2026-12-29"));
        assertTrue(text.contains("+12 - 34"));

        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(IN_CTX, redacted));
    }

    @Test
    void preservesAttachmentsSignaturesThinkingToolCallsAndMetadata() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        Instant ts = Instant.parse("2026-06-01T12:00:00Z");
        ImageContent image = new ImageContent("aGVsbG8=", "image/png");
        UserMessage userMsg = new UserMessage(
                List.of(image, new TextContent("Contact bob@corp.io", "sig-u1")), ts);

        ContentGuardDecision.Transform userTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(IN_CTX, userMsg));
        UserMessage updatedUser = (UserMessage) userTransform.transformed();
        assertEquals(ts, updatedUser.timestamp());
        assertEquals(2, updatedUser.content().size());
        assertSame(image, updatedUser.content().get(0));
        assertEquals("sig-u1", ((TextContent) updatedUser.content().get(1)).textSignature());
        assertEquals("Contact [redacted-email]", ((TextContent) updatedUser.content().get(1)).text());

        ThinkingContent thinking = new ThinkingContent("internal note", "think-sig", false);
        ToolCall toolCall = ToolCall.of("call-1", "lookup", JsonObject.empty());
        AssistantMessage assistantMsg = new AssistantMessage(
                List.of(
                        thinking,
                        new TextContent("Reach me at alice@corp.io", "sig-a1"),
                        toolCall),
                "openai-chat",
                "openai",
                "gpt-4o",
                "resp-99",
                new Usage(10, 5, 0, 0, 0, 15),
                StopReason.TOOL_USE,
                null,
                ts,
                Duration.ofMillis(420));

        ContentGuardDecision.Transform assistantTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(OUT_CTX, assistantMsg));
        AssistantMessage updatedAssistant = (AssistantMessage) assistantTransform.transformed();
        assertSame(thinking, updatedAssistant.content().get(0));
        assertSame(toolCall, updatedAssistant.content().get(2));
        assertEquals("sig-a1", ((TextContent) updatedAssistant.content().get(1)).textSignature());
        assertEquals("Reach me at [redacted-email]", ((TextContent) updatedAssistant.content().get(1)).text());
        assertEquals("resp-99", updatedAssistant.responseId());
        assertEquals(StopReason.TOOL_USE, updatedAssistant.stopReason());
        assertEquals(Duration.ofMillis(420), updatedAssistant.duration());
        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(OUT_CTX, updatedAssistant));
    }

    @Test
    void redactsAssistantErrorMessageEvenWhenContentIsClean() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        AssistantMessage msg = assistant("Request failed", "Upstream rejected token=sk-secret999");

        ContentGuardDecision.Transform transform = assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(OUT_CTX, msg));
        AssistantMessage updated = (AssistantMessage) transform.transformed();
        assertEquals("Request failed", updated.text());
        assertFalse(updated.errorMessage().contains("sk-secret999"));
        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(OUT_CTX, updated));
    }

    @Test
    void supportsCustomRulesReplacementAndRuleToggles() {
        PiiRedactionGuardrail guardrail = new PiiRedactionGuardrail(
                PiiRedactionGuardrail.Config.builder()
                        .sanitizeCredentials(false)
                        .redactEmails(false)
                        .redactChinaPhones(true)
                        .replacement("***")
                        .addCustomRule(new PiiRedactionGuardrail.CustomRule(
                                "emp_id", Pattern.compile("\\bEMP-[0-9]{5}\\b"), "[emp]"))
                        .build());

        UserMessage input = UserMessage.text("mail=a@b.com phone=13800138000 id=EMP-12345");
        ContentGuardDecision.Transform transform = assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(IN_CTX, input));
        String result = ((TextContent) ((UserMessage) transform.transformed()).content().get(0)).text();
        assertEquals("mail=a@b.com phone=*** id=[emp]", result);
        assertSame(
                ContentGuardDecision.ALLOW,
                guardrail.evaluate(IN_CTX, (UserMessage) transform.transformed()));
    }

    @Test
    void handlesLargeMalformedInputsQuickly() {
        PiiRedactionGuardrail guardrail = PiiRedactionGuardrail.defaults();
        String large = "-----BEGIN RSA PRIVATE KEY-----\n"
                + "A".repeat(20_000)
                + " a@" + "b.".repeat(500)
                + " 1".repeat(2000);

        long startNanos = System.nanoTime();
        ContentGuardDecision decision = guardrail.evaluate(IN_CTX, UserMessage.text(large));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);

        assertSame(ContentGuardDecision.ALLOW, decision);
        assertTrue(elapsed.toMillis() < 2000L, "Expected linear scan, took " + elapsed);
    }

    private static AssistantMessage assistant(String text, String errorMessage) {
        return new AssistantMessage(
                List.of(TextContent.of(text)),
                "mock",
                "mock",
                "mock-1",
                null,
                Usage.ZERO,
                StopReason.STOP,
                errorMessage,
                Instant.EPOCH,
                Duration.ZERO);
    }
}
