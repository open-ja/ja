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
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ContentLengthGuardrail} covering char/UTF-8 byte limits and truncation.
 *
 * @author kongweiguang
 */
class ContentLengthGuardrailTest {
    private static final SessionKey SESSION_KEY = SessionKey.of("len-session");
    private static final InputGuardContext IN_CTX =
            new InputGuardContext(SESSION_KEY, "run-1", InputGuardContext.SOURCE_START);
    private static final OutputGuardContext OUT_CTX =
            new OutputGuardContext(SESSION_KEY, "run-1", 0, 0);

    @Test
    void allowsMessagesAtExactCharAndByteBoundaries() {
        ContentLengthGuardrail guardrail =
                ContentLengthGuardrail.of(4, 12, ContentLengthGuardrail.Action.REJECT);
        // 4 CJK characters = 4 UTF-16 chars and 12 UTF-8 bytes.
        assertSame(ContentGuardDecision.ALLOW, guardrail.evaluate(IN_CTX, UserMessage.text("你好世界")));
        assertSame(
                ContentGuardDecision.ALLOW,
                guardrail.evaluate(OUT_CTX, assistant(List.of(TextContent.of("你好世界")))));
    }

    @Test
    void rejectsWhenUtf8BytesExceedLimitEvenIfCharsFit() {
        ContentLengthGuardrail guardrail =
                ContentLengthGuardrail.of(10, 10, ContentLengthGuardrail.Action.REJECT);
        ContentGuardDecision.Reject reject = assertInstanceOf(
                ContentGuardDecision.Reject.class,
                guardrail.evaluate(IN_CTX, UserMessage.text("你好世界")));
        assertEquals(JaErrorCode.REQUEST_TOO_LARGE, reject.errorCode());
        assertTrue(reject.reason().contains("utf8Bytes=12/10"));
    }

    @Test
    void rejectsWhenCharsExceedLimitEvenIfBytesFit() {
        ContentLengthGuardrail guardrail =
                ContentLengthGuardrail.of(5, 100, ContentLengthGuardrail.Action.REJECT);
        ContentGuardDecision.Reject reject = assertInstanceOf(
                ContentGuardDecision.Reject.class,
                guardrail.evaluate(IN_CTX, UserMessage.text("abcdef")));
        assertEquals(JaErrorCode.REQUEST_TOO_LARGE, reject.errorCode());
        assertTrue(reject.reason().contains("chars=6/5"));
    }

    @Test
    void truncatesCjkAndEmojiOnCodePointBoundaries() {
        ContentLengthGuardrail cjkGuard =
                ContentLengthGuardrail.of(10, 7, ContentLengthGuardrail.Action.TRUNCATE);
        ContentGuardDecision.Transform cjkTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class,
                cjkGuard.evaluate(IN_CTX, UserMessage.text("你好世界")));
        String cjkText = ((TextContent) ((UserMessage) cjkTransform.transformed()).content().get(0)).text();
        // Only 2 CJK chars (6 bytes) fit within 7 UTF-8 bytes.
        assertEquals("你好", cjkText);
        assertTrue(cjkText.getBytes(StandardCharsets.UTF_8).length <= 7);
        assertFalse(cjkText.contains("\uFFFD"));

        // Each emoji is 2 UTF-16 chars and 4 UTF-8 bytes.
        ContentLengthGuardrail emojiCharGuard =
                ContentLengthGuardrail.of(3, 100, ContentLengthGuardrail.Action.TRUNCATE);
        ContentGuardDecision.Transform emojiCharTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class,
                emojiCharGuard.evaluate(IN_CTX, UserMessage.text("😀😀")));
        String emojiByChar =
                ((TextContent) ((UserMessage) emojiCharTransform.transformed()).content().get(0)).text();
        assertEquals("😀", emojiByChar);

        ContentLengthGuardrail emojiByteGuard =
                ContentLengthGuardrail.of(10, 6, ContentLengthGuardrail.Action.TRUNCATE);
        ContentGuardDecision.Transform emojiByteTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class,
                emojiByteGuard.evaluate(IN_CTX, UserMessage.text("😀😀")));
        String emojiByByte =
                ((TextContent) ((UserMessage) emojiByteTransform.transformed()).content().get(0)).text();
        assertEquals("😀", emojiByByte);
        assertEquals(4, emojiByByte.getBytes(StandardCharsets.UTF_8).length);
    }

    @Test
    void preservesAttachmentsAndNonTextBlocksDuringTruncation() {
        ImageContent image = new ImageContent("aGVsbG8=", "image/png");
        UserMessage userMsg = new UserMessage(
                List.of(image, new TextContent("hello ", "sig-1"), new TextContent("world", "sig-2")),
                Instant.EPOCH);
        ContentLengthGuardrail guardrail =
                ContentLengthGuardrail.of(8, 100, ContentLengthGuardrail.Action.TRUNCATE);

        ContentGuardDecision.Transform userTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(IN_CTX, userMsg));
        UserMessage updatedUser = (UserMessage) userTransform.transformed();
        assertEquals(3, updatedUser.content().size());
        assertSame(image, updatedUser.content().get(0));
        assertEquals("hello ", ((TextContent) updatedUser.content().get(1)).text());
        assertEquals("wo", ((TextContent) updatedUser.content().get(2)).text());
        assertEquals("sig-2", ((TextContent) updatedUser.content().get(2)).textSignature());

        ThinkingContent thinking = ThinkingContent.of("very long reasoning text ignored by limit");
        ToolCall call = ToolCall.of("c1", "search", JsonObject.empty());
        AssistantMessage assistantMsg = assistant(
                List.of(thinking, new TextContent("12345", "s1"), new TextContent("67890", "s2"), call));

        ContentGuardDecision.Transform assistantTransform = assertInstanceOf(
                ContentGuardDecision.Transform.class, guardrail.evaluate(OUT_CTX, assistantMsg));
        AssistantMessage updatedAssistant = (AssistantMessage) assistantTransform.transformed();
        assertEquals(4, updatedAssistant.content().size());
        assertSame(thinking, updatedAssistant.content().get(0));
        assertEquals("12345", ((TextContent) updatedAssistant.content().get(1)).text());
        assertEquals("678", ((TextContent) updatedAssistant.content().get(2)).text());
        assertSame(call, updatedAssistant.content().get(3));
    }

    @Test
    void validatesPositiveLimitsAndCustomRejectionMetadata() {
        assertThrows(IllegalArgumentException.class, () -> ContentLengthGuardrail.builder().maxChars(0));
        assertThrows(IllegalArgumentException.class, () -> ContentLengthGuardrail.builder().maxBytes(-5));
        assertThrows(IllegalArgumentException.class, () -> ContentLengthGuardrail.builder().safeMessage(" "));

        ContentLengthGuardrail custom = ContentLengthGuardrail.builder()
                .maxChars(3)
                .errorCode(JaErrorCode.INVALID_ARGUMENT)
                .safeMessage("Too long")
                .build();
        ContentGuardDecision.Reject reject = assertInstanceOf(
                ContentGuardDecision.Reject.class, custom.evaluate(IN_CTX, UserMessage.text("1234")));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, reject.errorCode());
        assertEquals("Too long", reject.safeMessage());
    }

    private static AssistantMessage assistant(List<ContentBlock> blocks) {
        return new AssistantMessage(
                blocks,
                "mock",
                "mock",
                "mock-1",
                "resp-1",
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.EPOCH,
                Duration.ofMillis(10));
    }
}
