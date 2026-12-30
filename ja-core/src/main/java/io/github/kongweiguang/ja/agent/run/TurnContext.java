/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.run;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable per-turn context supplied to planners, context contributors, and {@code afterTurn} hooks.
 *
 * <p>{@code assistantMessage} is {@code null} during pre-call planning phases and populated once the
 * assistant message completes; {@code toolResults} and {@code turnInputMessages} default to
 * immutable empty lists when absent.
 *
 * @author kongweiguang
 * @param sessionKey owning tenant-scoped session key
 * @param runKey owning tenant-scoped run key matching {@code sessionKey}
 * @param turnIndex zero-based or one-based non-negative turn index
 * @param model effective model route for this turn
 * @param thinkingLevel effective reasoning level for this turn
 * @param turnUsage usage attributed to this turn
 * @param totalUsage accumulated run usage including prior turns
 * @param profileId optional active profile identifier
 * @param assistantMessage completed assistant message when available, otherwise {@code null}
 * @param toolResults original-order tool results produced in this turn
 * @param turnInputMessages active user input messages driving this turn (defensively immutable)
 */
public record TurnContext(
        SessionKey sessionKey,
        RunKey runKey,
        int turnIndex,
        ModelRef model,
        ThinkingLevel thinkingLevel,
        Usage turnUsage,
        Usage totalUsage,
        String profileId,
        AssistantMessage assistantMessage,
        List<ToolResultMessage> toolResults,
        List<Message> turnInputMessages) {
    /** Validates key consistency, required metadata, and snapshots list payloads defensively. */
    public TurnContext {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(model, "model");
        Objects.requireNonNull(thinkingLevel, "thinkingLevel");
        Objects.requireNonNull(turnUsage, "turnUsage");
        Objects.requireNonNull(totalUsage, "totalUsage");
        if (!sessionKey.equals(runKey.sessionKey())) {
            throw new IllegalArgumentException("runKey.sessionKey() must match sessionKey");
        }
        if (turnIndex < 0) {
            throw new IllegalArgumentException("turnIndex cannot be negative");
        }
        if (profileId != null && profileId.isBlank()) {
            throw new IllegalArgumentException("profileId cannot be blank when provided");
        }
        toolResults = toolResults == null ? List.of() : List.copyOf(toolResults);
        turnInputMessages = turnInputMessages == null ? List.of() : List.copyOf(turnInputMessages);
    }

    /** Returns the owning session identifier. */
    public String sessionId() {
        return sessionKey.sessionId();
    }

    /** Returns the owning run identifier. */
    public String runId() {
        return runKey.runId();
    }

    /**
     * Extracts the latest non-blank user text from {@link #turnInputMessages()} so memory and
     * retrieval contributors can query the active user intent without manual block traversal.
     *
     * <p>Multiple non-blank {@link TextContent} blocks inside the same {@link UserMessage} are
     * joined with {@code '\n'} in declaration order.
     */
    public Optional<String> latestUserText() {
        for (int i = turnInputMessages.size() - 1; i >= 0; i--) {
            Message message = turnInputMessages.get(i);
            if (!(message instanceof UserMessage user)) {
                continue;
            }
            String extracted = extractUserText(user);
            if (!extracted.isBlank()) {
                return Optional.of(extracted);
            }
        }
        return Optional.empty();
    }

    /** Returns the base run snapshot without per-turn payloads. */
    public RunContext runContext() {
        return new RunContext(
                sessionKey, runKey, turnIndex, model, thinkingLevel, totalUsage, profileId);
    }

    /** Joins all non-blank text blocks of a user message in declaration order. */
    private static String extractUserText(UserMessage user) {
        StringBuilder builder = new StringBuilder();
        for (ContentBlock block : user.content()) {
            if (block instanceof TextContent textContent && !textContent.text().isBlank()) {
                if (!builder.isEmpty()) {
                    builder.append('\n');
                }
                builder.append(textContent.text());
            }
        }
        return builder.toString();
    }
}
