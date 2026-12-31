/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Bidirectional {@link InputGuardrail} and {@link OutputGuardrail} enforcing UTF-16 character and
 * UTF-8 byte limits across {@link TextContent} blocks on Unicode code-point boundaries.
 *
 * @author kongweiguang
 */
public final class ContentLengthGuardrail implements InputGuardrail, OutputGuardrail {
    /** Sentinel representing no upper bound for either character or UTF-8 byte checks. */
    public static final int UNLIMITED = Integer.MAX_VALUE;
    private static final String DEFAULT_SAFE_MESSAGE = "Content exceeds the configured length limit.";

    private final int maxChars;
    private final int maxBytes;
    private final Action action;
    private final JaErrorCode errorCode;
    private final String safeMessage;

    private ContentLengthGuardrail(Builder builder) {
        this.maxChars = builder.maxChars;
        this.maxBytes = builder.maxBytes;
        this.action = builder.action;
        this.errorCode = builder.errorCode;
        this.safeMessage = builder.safeMessage;
    }

    /** Creates a guardrail with explicit character and UTF-8 byte bounds. */
    public static ContentLengthGuardrail of(int maxChars, int maxBytes, Action action) {
        return builder().maxChars(maxChars).maxBytes(maxBytes).action(action).build();
    }

    /** Returns a mutable builder for configuring limits and overflow action. */
    public static Builder builder() {
        return new Builder();
    }

    @Override
    public String name() {
        return "content-length";
    }

    /** Returns the maximum allowed UTF-16 character count. */
    public int maxChars() {
        return maxChars;
    }

    /** Returns the maximum allowed UTF-8 byte count. */
    public int maxBytes() {
        return maxBytes;
    }

    /** Returns the enforcement action when either limit is exceeded. */
    public Action action() {
        return action;
    }

    @Override
    public ContentGuardDecision evaluate(InputGuardContext context, UserMessage input) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(input, "input");
        return evaluateBlocks(input.content(), blocks -> new UserMessage(blocks, input.timestamp()));
    }

    @Override
    public ContentGuardDecision evaluate(OutputGuardContext context, AssistantMessage output) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(output, "output");
        return evaluateBlocks(output.content(), blocks -> new AssistantMessage(
                blocks, output.api(), output.provider(), output.model(), output.responseId(),
                output.usage(), output.stopReason(), output.errorMessage(),
                output.timestamp(), output.duration()));
    }

    private ContentGuardDecision evaluateBlocks(
            List<ContentBlock> blocks, Function<List<ContentBlock>, Message> rebuild) {
        long chars = 0L;
        long bytes = 0L;
        for (ContentBlock block : blocks) {
            if (block instanceof TextContent text) {
                chars += text.text().length();
                bytes += text.text().getBytes(StandardCharsets.UTF_8).length;
            }
        }
        if (chars <= maxChars && bytes <= maxBytes) {
            return ContentGuardDecision.allow();
        }
        String reason = "Content exceeded length limit (chars=" + chars + "/" + maxChars
                + ", utf8Bytes=" + bytes + "/" + maxBytes + ", action=" + action + ")";
        return switch (action) {
            case REJECT -> new ContentGuardDecision.Reject(errorCode, safeMessage, reason);
            case TRUNCATE -> new ContentGuardDecision.Transform(rebuild.apply(truncate(blocks)), reason);
            default -> throw new IllegalStateException("Unsupported action: " + action);
        };
    }

    private List<ContentBlock> truncate(List<ContentBlock> blocks) {
        List<ContentBlock> out = new ArrayList<>(blocks.size());
        int remChars = maxChars;
        int remBytes = maxBytes;
        for (ContentBlock block : blocks) {
            if (!(block instanceof TextContent text) || text.text().isEmpty()) {
                out.add(block);
                continue;
            }
            if (remChars <= 0 || remBytes <= 0) {
                continue;
            }
            String s = text.text();
            int idx = 0;
            int used = 0;
            while (idx < s.length()) {
                int cp = s.codePointAt(idx);
                int cc = Character.charCount(cp);
                int bc = cp <= 0x7F ? 1 : (cp <= 0x7FF ? 2 : (cp <= 0xFFFF ? 3 : 4));
                if (idx + cc > remChars || used + bc > remBytes) {
                    break;
                }
                idx += cc;
                used += bc;
            }
            if (idx == s.length()) {
                out.add(block);
                remChars -= idx;
                remBytes -= used;
            } else {
                if (idx > 0) {
                    out.add(new TextContent(s.substring(0, idx), text.textSignature()));
                }
                remChars = 0;
                remBytes = 0;
            }
        }
        return out;
    }

    /** Action taken when message text exceeds configured character or UTF-8 byte limits. */
    public enum Action {
        REJECT, TRUNCATE
    }

    /** Builder for {@link ContentLengthGuardrail}. */
    public static final class Builder {
        private int maxChars = UNLIMITED;
        private int maxBytes = UNLIMITED;
        private Action action = Action.REJECT;
        private JaErrorCode errorCode = JaErrorCode.REQUEST_TOO_LARGE;
        private String safeMessage = DEFAULT_SAFE_MESSAGE;

        private Builder() {
        }

        /** Sets the positive maximum allowed UTF-16 character count. */
        public Builder maxChars(int maxChars) {
            if (maxChars <= 0) {
                throw new IllegalArgumentException("maxChars must be positive");
            }
            this.maxChars = maxChars;
            return this;
        }

        /** Sets the positive maximum allowed UTF-8 byte count. */
        public Builder maxBytes(int maxBytes) {
            if (maxBytes <= 0) {
                throw new IllegalArgumentException("maxBytes must be positive");
            }
            this.maxBytes = maxBytes;
            return this;
        }

        /** Sets the action performed when a limit is exceeded. */
        public Builder action(Action action) {
            this.action = Objects.requireNonNull(action, "action");
            return this;
        }

        /** Overrides the error code emitted in {@link Action#REJECT} mode. */
        public Builder errorCode(JaErrorCode errorCode) {
            this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
            return this;
        }

        /** Overrides the user-safe rejection message emitted in {@link Action#REJECT} mode. */
        public Builder safeMessage(String safeMessage) {
            if (Objects.requireNonNull(safeMessage, "safeMessage").isBlank()) {
                throw new IllegalArgumentException("safeMessage cannot be blank");
            }
            this.safeMessage = safeMessage;
            return this;
        }

        /** Builds an immutable, thread-safe {@link ContentLengthGuardrail}. */
        public ContentLengthGuardrail build() {
            return new ContentLengthGuardrail(this);
        }
    }
}
