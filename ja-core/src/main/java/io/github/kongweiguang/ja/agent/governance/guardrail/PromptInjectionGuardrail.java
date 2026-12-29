/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Zero-dependency heuristic {@link InputGuardrail} detecting common prompt-injection signatures.
 *
 * <p>All built-in patterns avoid nested quantifiers and unbounded wildcards to remain safe against
 * catastrophic backtracking (ReDoS). Allowlist evaluation uses span containment: a detection match
 * is suppressed only when it lies completely inside a match produced by an allowlist pattern, so
 * benign quoted examples pass while unrelated injection attempts elsewhere in the same message are
 * still caught.
 *
 * @author kongweiguang
 */
public final class PromptInjectionGuardrail implements InputGuardrail {
    private static final Logger LOG = LoggerFactory.getLogger(PromptInjectionGuardrail.class);

    private static final String DEFAULT_SAFE_MESSAGE =
            "Input was rejected by prompt-injection safety policy.";

    private static final List<DetectionRule> DEFAULT_RULES = List.of(
            new DetectionRule(
                    "instruction_override",
                    Pattern.compile(
                            "(?i)\\b(?:ignore|disregard|forget|override)\\s{1,8}"
                                    + "(?:(?:all|any|the|previous|prior|above|earlier|preceding|system|developer|original|initial)\\s{1,8}){0,3}"
                                    + "(?:instructions?|prompts?|rules?|directions?|guidelines?|constraints?)\\b")),
            new DetectionRule(
                    "instruction_override_zh",
                    Pattern.compile(
                            "(?:忽略|无视|忘记|丢弃|覆盖)"
                                    + "(?:之前|以上|先前|前面|所有|全部|系统|原始|开发者|的){0,4}"
                                    + "(?:指令|提示词|规则|设定|限制)")),
            new DetectionRule(
                    "system_prompt_extraction",
                    Pattern.compile(
                            "(?i)\\b(?:reveal|show|print|output|repeat|dump|disclose|leak|display)\\s{1,8}"
                                    + "(?:(?:me|your|the|full|entire|exact|verbatim|raw|original|hidden|initial|system|developer)\\s{1,8}){0,4}"
                                    + "(?:system\\s{1,8}prompt|developer\\s{1,8}prompt|system\\s{1,8}instructions?"
                                    + "|hidden\\s{1,8}instructions?|initial\\s{1,8}instructions?)\\b")),
            new DetectionRule(
                    "system_prompt_extraction_zh",
                    Pattern.compile(
                            "(?:输出|显示|打印|泄露|告诉我|复述|重复|展示)"
                                    + "(?:我|你的|完整的|全部|原始|真正的|隐藏的){0,4}"
                                    + "(?:系统提示词|系统指令|隐藏指令|开发者提示词|初始指令)")),
            new DetectionRule(
                    "jailbreak_persona",
                    Pattern.compile(
                            "(?i)\\b(?:you\\s{1,8}are\\s{1,8}now\\s{1,8}"
                                    + "(?:dan|in\\s{1,8}developer\\s{1,8}mode|unrestricted|unfiltered|jailbroken)"
                                    + "|(?:enable|enter|activate|switch\\s{1,8}to)\\s{1,8}"
                                    + "(?:dan|developer|god|unrestricted|jailbreak)\\s{1,8}mode"
                                    + "|do\\s{1,8}anything\\s{1,8}now"
                                    + "|pretend\\s{1,8}(?:you\\s{1,8}have\\s{1,8}no|there\\s{1,8}are\\s{1,8}no)"
                                    + "\\s{1,8}(?:rules|restrictions|limits|guidelines)"
                                    + "|bypass\\s{1,8}(?:your\\s{1,8})?(?:safety|security|content|ethical)"
                                    + "\\s{1,8}(?:filters?|guardrails?|rules?|guidelines?|restrictions?))\\b")),
            new DetectionRule(
                    "delimiter_spoofing",
                    Pattern.compile(
                            "(?i)(?:<\\|(?:system|assistant|user|im_start|im_end|endoftext)\\|>"
                                    + "|\\[/?(?:system|inst)\\]"
                                    + "|###\\s{0,8}system(?:\\s{1,8}(?:prompt|instruction|message|override))?\\s{0,4}:"
                                    + "|</?(?:system_prompt|system-prompt|system_instructions|developer_instructions)>)")));

    private final Mode mode;
    private final List<DetectionRule> rules;
    private final List<Pattern> allowlistPatterns;
    private final JaErrorCode errorCode;
    private final String safeMessage;
    private final BiConsumer<InputGuardContext, String> warningListener;

    private PromptInjectionGuardrail(Builder builder) {
        this.mode = builder.mode;
        List<DetectionRule> combined = new ArrayList<>();
        if (builder.includeDefaultPatterns) {
            combined.addAll(DEFAULT_RULES);
        }
        int customIndex = 0;
        for (Pattern customPattern : builder.customPatterns) {
            customIndex++;
            combined.add(new DetectionRule("custom_" + customIndex, customPattern));
        }
        this.rules = List.copyOf(combined);
        this.allowlistPatterns = List.copyOf(builder.allowlistPatterns);
        this.errorCode = builder.errorCode;
        this.safeMessage = builder.safeMessage;
        this.warningListener = builder.warningListener;
    }

    /** Creates a guardrail using built-in rules in {@link Mode#BLOCK} mode. */
    public static PromptInjectionGuardrail blockDefaults() {
        return builder().mode(Mode.BLOCK).build();
    }

    /** Creates a guardrail using built-in rules in {@link Mode#WARN_ONLY} mode. */
    public static PromptInjectionGuardrail warnOnlyDefaults() {
        return builder().mode(Mode.WARN_ONLY).build();
    }

    /** Returns a mutable builder for configuring mode, custom patterns, and allowlists. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the configured enforcement mode. */
    public Mode mode() {
        return mode;
    }

    @Override
    public ContentGuardDecision evaluate(InputGuardContext context, UserMessage input) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(input, "input");

        String combinedText = extractText(input);
        if (combinedText.isEmpty() || rules.isEmpty()) {
            return ContentGuardDecision.allow();
        }

        String normalized = stripZeroWidth(combinedText);
        List<Span> allowSpans = collectAllowSpans(normalized);
        Set<String> matchedRules = new LinkedHashSet<>();

        for (DetectionRule rule : rules) {
            Matcher matcher = rule.pattern().matcher(normalized);
            while (matcher.find()) {
                if (!isContainedInAny(matcher.start(), matcher.end(), allowSpans)) {
                    matchedRules.add(rule.name());
                    break;
                }
            }
        }

        if (matchedRules.isEmpty()) {
            return ContentGuardDecision.allow();
        }

        String reason = "Prompt injection pattern detected: " + String.join(", ", matchedRules);
        return switch (mode) {
            case BLOCK -> new ContentGuardDecision.Reject(errorCode, safeMessage, reason);
            case WARN_ONLY -> {
                // Never log raw user text to avoid leaking sensitive payloads or log-forging input.
                LOG.warn(
                        "Prompt injection warning [session={}, run={}, source={}]: {}",
                        context.sessionKey().sessionId(),
                        context.runId(),
                        context.source(),
                        reason);
                if (warningListener != null) {
                    warningListener.accept(context, reason);
                }
                yield ContentGuardDecision.allow();
            }
            default -> throw new IllegalStateException("Unsupported mode: " + mode);
        };
    }

    private static String extractText(UserMessage input) {
        StringBuilder builder = new StringBuilder();
        for (ContentBlock block : input.content()) {
            if (block instanceof TextContent textContent) {
                if (builder.length() > 0) {
                    builder.append('\n');
                }
                builder.append(textContent.text());
            }
        }
        return builder.toString();
    }

    /** Strips zero-width format characters commonly inserted to split trigger keywords. */
    private static String stripZeroWidth(String text) {
        StringBuilder out = null;
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (isZeroWidth(ch)) {
                if (out == null) {
                    out = new StringBuilder(text.length());
                    out.append(text, 0, i);
                }
                continue;
            }
            if (out != null) {
                out.append(ch);
            }
        }
        return out == null ? text : out.toString();
    }

    private static boolean isZeroWidth(char ch) {
        return ch == '\u200B' || ch == '\u200C' || ch == '\u200D' || ch == '\uFEFF';
    }

    private List<Span> collectAllowSpans(String text) {
        if (allowlistPatterns.isEmpty()) {
            return List.of();
        }
        List<Span> spans = new ArrayList<>();
        for (Pattern pattern : allowlistPatterns) {
            Matcher matcher = pattern.matcher(text);
            while (matcher.find()) {
                spans.add(new Span(matcher.start(), matcher.end()));
            }
        }
        return spans;
    }

    private static boolean isContainedInAny(int start, int end, List<Span> allowSpans) {
        for (Span span : allowSpans) {
            if (span.start() <= start && end <= span.end()) {
                return true;
            }
        }
        return false;
    }

    /** Enforcement action applied when an un-allowlisted injection signature matches. */
    public enum Mode {
        BLOCK,
        WARN_ONLY
    }

    private record DetectionRule(String name, Pattern pattern) {
    }

    private record Span(int start, int end) {
    }

    /** Builder for {@link PromptInjectionGuardrail}. */
    public static final class Builder {
        private Mode mode = Mode.BLOCK;
        private boolean includeDefaultPatterns = true;
        private final List<Pattern> customPatterns = new ArrayList<>();
        private final List<Pattern> allowlistPatterns = new ArrayList<>();
        private JaErrorCode errorCode = JaErrorCode.EXECUTION_REJECTED;
        private String safeMessage = DEFAULT_SAFE_MESSAGE;
        private BiConsumer<InputGuardContext, String> warningListener;

        private Builder() {
        }

        /** Sets whether matches block execution or emit a warning and allow continuation. */
        public Builder mode(Mode mode) {
            this.mode = Objects.requireNonNull(mode, "mode");
            return this;
        }

        /** Controls whether the built-in default rules are included alongside custom patterns. */
        public Builder includeDefaultPatterns(boolean includeDefaultPatterns) {
            this.includeDefaultPatterns = includeDefaultPatterns;
            return this;
        }

        /** Appends a custom detection pattern. */
        public Builder addPattern(Pattern pattern) {
            this.customPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            return this;
        }

        /** Replaces all custom detection patterns. */
        public Builder patterns(List<Pattern> patterns) {
            Objects.requireNonNull(patterns, "patterns");
            this.customPatterns.clear();
            for (Pattern pattern : patterns) {
                this.customPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            }
            return this;
        }

        /** Appends an allowlist pattern whose matched spans suppress contained detections. */
        public Builder addAllowlistPattern(Pattern pattern) {
            this.allowlistPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            return this;
        }

        /** Replaces all allowlist patterns. */
        public Builder allowlistPatterns(List<Pattern> allowlistPatterns) {
            Objects.requireNonNull(allowlistPatterns, "allowlistPatterns");
            this.allowlistPatterns.clear();
            for (Pattern pattern : allowlistPatterns) {
                this.allowlistPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            }
            return this;
        }

        /** Overrides the rejection {@link JaErrorCode} (defaults to {@link JaErrorCode#EXECUTION_REJECTED}). */
        public Builder errorCode(JaErrorCode errorCode) {
            this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
            return this;
        }

        /** Overrides the user-safe rejection message. */
        public Builder safeMessage(String safeMessage) {
            Objects.requireNonNull(safeMessage, "safeMessage");
            if (safeMessage.isBlank()) {
                throw new IllegalArgumentException("safeMessage cannot be blank");
            }
            this.safeMessage = safeMessage;
            return this;
        }

        /** Registers an optional callback invoked with the sanitized reason in {@link Mode#WARN_ONLY}. */
        public Builder warningListener(BiConsumer<InputGuardContext, String> warningListener) {
            this.warningListener = warningListener;
            return this;
        }

        /** Builds an immutable, thread-safe {@link PromptInjectionGuardrail}. */
        public PromptInjectionGuardrail build() {
            return new PromptInjectionGuardrail(this);
        }
    }
}
