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
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Bidirectional {@link InputGuardrail} and {@link OutputGuardrail} enforcing maximum character and
 * UTF-8 byte limits across all {@link TextContent} blocks in a message.
 *
 * <p>Character limits count UTF-16 code units ({@link String#length()}), and byte limits count exact
 * UTF-8 encoded length computed by stepping Unicode code points. Truncation always stops on code
 * point boundaries so neither surrogate pairs nor multi-byte CJK/emoji sequences are ever split.
 * Non-text blocks (images, documents, tool calls, thinking payloads) are preserved untouched and
 * excluded from text length accounting.
 *
 * @author kongweiguang
 */
public final class ContentLengthGuardrail implements InputGuardrail, OutputGuardrail {
    /** Sentinel representing no upper bound for either character or UTF-8 byte checks. */
    public static final int UNLIMITED = Integer.MAX_VALUE;

    private static final String DEFAULT_SAFE_MESSAGE =
            "Content exceeds the configured length limit.";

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
    public String name() {
        return getClass().getSimpleName();
    }

    @Override
    public ContentGuardDecision evaluate(InputGuardContext context, UserMessage input) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(input, "input");

        LengthTotals totals = measure(input.content());
        if (withinLimits(totals)) {
            return ContentGuardDecision.allow();
        }
        String reason = formatReason(totals);
        return switch (action) {
            case REJECT -> new ContentGuardDecision.Reject(errorCode, safeMessage, reason);
            case TRUNCATE -> new ContentGuardDecision.Transform(
                    new UserMessage(truncateBlocks(input.content()), input.timestamp()),
                    reason);
            default -> throw new IllegalStateException("Unsupported action: " + action);
        };
    }

    @Override
    public ContentGuardDecision evaluate(OutputGuardContext context, AssistantMessage output) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(output, "output");

        LengthTotals totals = measure(output.content());
        if (withinLimits(totals)) {
            return ContentGuardDecision.allow();
        }
        String reason = formatReason(totals);
        return switch (action) {
            case REJECT -> new ContentGuardDecision.Reject(errorCode, safeMessage, reason);
            case TRUNCATE -> new ContentGuardDecision.Transform(
                    new AssistantMessage(
                            truncateBlocks(output.content()),
                            output.api(),
                            output.provider(),
                            output.model(),
                            output.responseId(),
                            output.usage(),
                            output.stopReason(),
                            output.errorMessage(),
                            output.timestamp(),
                            output.duration()),
                    reason);
            default -> throw new IllegalStateException("Unsupported action: " + action);
        };
    }

    private boolean withinLimits(LengthTotals totals) {
        return totals.chars() <= maxChars && totals.bytes() <= maxBytes;
    }

    private String formatReason(LengthTotals totals) {
        return "Content exceeded length limit (chars="
                + totals.chars()
                + "/"
                + maxChars
                + ", utf8Bytes="
                + totals.bytes()
                + "/"
                + maxBytes
                + ", action="
                + action
                + ")";
    }

    private static LengthTotals measure(List<ContentBlock> blocks) {
        long chars = 0L;
        long bytes = 0L;
        for (ContentBlock block : blocks) {
            if (block instanceof TextContent textContent) {
                String text = textContent.text();
                chars += text.length();
                bytes += utf8ByteLength(text);
            }
        }
        return new LengthTotals(chars, bytes);
    }

    private List<ContentBlock> truncateBlocks(List<ContentBlock> blocks) {
        List<ContentBlock> result = new ArrayList<>(blocks.size());
        int remainingChars = maxChars;
        int remainingBytes = maxBytes;

        for (ContentBlock block : blocks) {
            if (!(block instanceof TextContent textContent)) {
                result.add(block);
                continue;
            }
            String text = textContent.text();
            if (text.isEmpty()) {
                result.add(block);
                continue;
            }
            if (remainingChars <= 0 || remainingBytes <= 0) {
                continue;
            }
            int endIndex = findTruncationIndex(text, remainingChars, remainingBytes);
            if (endIndex <= 0) {
                remainingChars = 0;
                remainingBytes = 0;
                continue;
            }
            int consumedBytes = utf8ByteLength(text, endIndex);
            remainingChars -= endIndex;
            remainingBytes -= consumedBytes;
            if (endIndex == text.length()) {
                result.add(block);
            } else {
                result.add(new TextContent(text.substring(0, endIndex), textContent.textSignature()));
                remainingChars = 0;
                remainingBytes = 0;
            }
        }
        return result;
    }

    /** Returns the largest UTF-16 index on a code-point boundary fitting both budgets. */
    private static int findTruncationIndex(String text, int maxCharBudget, int maxByteBudget) {
        int index = 0;
        int usedBytes = 0;
        while (index < text.length()) {
            int codePoint = text.codePointAt(index);
            int charCount = Character.charCount(codePoint);
            int byteCount = utf8CodePointBytes(codePoint);
            if (index + charCount > maxCharBudget || usedBytes + byteCount > maxByteBudget) {
                break;
            }
            index += charCount;
            usedBytes += byteCount;
        }
        return index;
    }

    private static int utf8ByteLength(String text) {
        return utf8ByteLength(text, text.length());
    }

    private static int utf8ByteLength(String text, int endExclusive) {
        int bytes = 0;
        int index = 0;
        while (index < endExclusive) {
            int codePoint = text.codePointAt(index);
            bytes += utf8CodePointBytes(codePoint);
            index += Character.charCount(codePoint);
        }
        return bytes;
    }

    /**
     * Computes exact UTF-8 byte cost per Unicode code point (matching {@code StandardCharsets.UTF_8},
     * including 3-byte replacement encoding for isolated surrogates).
     */
    private static int utf8CodePointBytes(int codePoint) {
        if (codePoint <= 0x7F) {
            return 1;
        }
        if (codePoint <= 0x7FF) {
            return 2;
        }
        if (codePoint <= 0xFFFF) {
            return 3;
        }
        return 4;
    }

    /** Action taken when message text exceeds configured character or UTF-8 byte limits. */
    public enum Action {
        REJECT,
        TRUNCATE
    }

    private record LengthTotals(long chars, long bytes) {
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
            Objects.requireNonNull(safeMessage, "safeMessage");
            if (safeMessage.isBlank()) {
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
