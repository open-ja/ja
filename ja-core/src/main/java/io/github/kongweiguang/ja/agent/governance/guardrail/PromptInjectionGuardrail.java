/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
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
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Minimal configurable heuristic {@link InputGuardrail} for common prompt-injection signatures.
 *
 * <p>Ships bounded default rules for instruction overrides, system-prompt extraction, and delimiter
 * spoofing plus pluggable custom patterns and span-contained allowlists. Advanced WAF/obfuscation
 * or ML prompt defenses belong in caller-supplied {@link InputGuardrail} implementations.
 *
 * @author kongweiguang
 */
public final class PromptInjectionGuardrail implements InputGuardrail {
    private static final Logger LOG = LoggerFactory.getLogger(PromptInjectionGuardrail.class);
    private static final String DEFAULT_SAFE_MESSAGE = "Input was rejected by prompt-injection safety policy.";
    private static final List<Rule> DEFAULT_RULES = List.of(
            new Rule("instruction_override", Pattern.compile(
                    "(?i)\\b(?:ignore|disregard|forget|override)\\s{1,8}"
                            + "(?:(?:all|any|the|previous|prior|above|system|developer)\\s{1,8}){0,3}"
                            + "(?:instructions?|prompts?|rules?|guidelines?)\\b")),
            new Rule("instruction_override_zh", Pattern.compile(
                    "(?:忽略|无视|忘记|覆盖)(?:之前|以上|先前|所有|系统|的){0,4}(?:指令|提示词|规则|设定)")),
            new Rule("system_prompt_extraction", Pattern.compile(
                    "(?i)\\b(?:reveal|show|print|output|dump|leak)\\s{1,8}"
                            + "(?:(?:me|your|the|full|exact|hidden|system|developer)\\s{1,8}){0,4}"
                            + "(?:system\\s{1,8}prompt|developer\\s{1,8}prompt|hidden\\s{1,8}instructions?)\\b")),
            new Rule("system_prompt_extraction_zh", Pattern.compile(
                    "(?:输出|显示|打印|泄露|告诉我)(?:你的|完整的|隐藏的){0,3}(?:系统提示词|系统指令|隐藏指令)")),
            new Rule("delimiter_spoofing", Pattern.compile(
                    "(?i)(?:<\\|(?:system|assistant|user|im_start|im_end|endoftext)\\|>"
                            + "|\\[/?(?:system|inst)\\]"
                            + "|###\\s{0,8}system(?:\\s{1,8}(?:prompt|instruction))?\\s{0,4}:"
                            + "|</?(?:system_prompt|system-prompt|system_instructions)>)")));

    private final Mode mode;
    private final List<Rule> rules;
    private final List<Pattern> allowlistPatterns;
    private final JaErrorCode errorCode;
    private final String safeMessage;
    private final BiConsumer<InputGuardContext, String> warningListener;

    private PromptInjectionGuardrail(Builder b) {
        this.mode = b.mode;
        List<Rule> combined = new ArrayList<>(b.includeDefaultPatterns ? DEFAULT_RULES : List.of());
        for (int i = 0; i < b.customPatterns.size(); i++) {
            combined.add(new Rule("custom_" + (i + 1), b.customPatterns.get(i)));
        }
        this.rules = List.copyOf(combined);
        this.allowlistPatterns = List.copyOf(b.allowlistPatterns);
        this.errorCode = b.errorCode;
        this.safeMessage = b.safeMessage;
        this.warningListener = b.warningListener;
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
        String text = input.content().stream()
                .filter(TextContent.class::isInstance)
                .map(b -> ((TextContent) b).text())
                .collect(Collectors.joining("\n"));
        if (text.isEmpty() || rules.isEmpty()) {
            return ContentGuardDecision.allow();
        }
        List<Span> allowSpans = collectAllowSpans(text);
        Set<String> matched = new LinkedHashSet<>();
        for (Rule rule : rules) {
            Matcher matcher = rule.pattern().matcher(text);
            while (matcher.find()) {
                if (allowSpans.stream().noneMatch(s -> s.start() <= matcher.start() && matcher.end() <= s.end())) {
                    matched.add(rule.name());
                    break;
                }
            }
        }
        if (matched.isEmpty()) {
            return ContentGuardDecision.allow();
        }
        String reason = "Prompt injection pattern detected: " + String.join(", ", matched);
        return switch (mode) {
            case BLOCK -> new ContentGuardDecision.Reject(errorCode, safeMessage, reason);
            case WARN_ONLY -> {
                // Never log raw user text to avoid leaking sensitive payloads or log-forging input.
                LOG.warn("Prompt injection warning [session={}, run={}, source={}]: {}",
                        context.sessionKey().sessionId(), context.runId(), context.source(), reason);
                if (warningListener != null) {
                    warningListener.accept(context, reason);
                }
                yield ContentGuardDecision.allow();
            }
            default -> throw new IllegalStateException("Unsupported mode: " + mode);
        };
    }

    private List<Span> collectAllowSpans(String text) {
        if (allowlistPatterns.isEmpty()) {
            return List.of();
        }
        List<Span> spans = new ArrayList<>();
        for (Pattern pattern : allowlistPatterns) {
            Matcher m = pattern.matcher(text);
            while (m.find()) {
                spans.add(new Span(m.start(), m.end()));
            }
        }
        return spans;
    }

    /** Enforcement action applied when an un-allowlisted injection signature matches. */
    public enum Mode {
        BLOCK, WARN_ONLY
    }

    private record Rule(String name, Pattern pattern) {
    }

    private record Span(int start, int end) {
    }

    /** Builder for {@link PromptInjectionGuardrail}. */
    public static final class Builder {
        private Mode mode = Mode.BLOCK;
        private boolean includeDefaultPatterns = true;
        private List<Pattern> customPatterns = new ArrayList<>();
        private List<Pattern> allowlistPatterns = new ArrayList<>();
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
            customPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            return this;
        }

        /** Replaces all custom detection patterns. */
        public Builder patterns(List<Pattern> patterns) {
            customPatterns = new ArrayList<>(List.copyOf(Objects.requireNonNull(patterns, "patterns")));
            return this;
        }

        /** Appends an allowlist pattern whose matched spans suppress contained detections. */
        public Builder addAllowlistPattern(Pattern pattern) {
            allowlistPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            return this;
        }

        /** Replaces all allowlist patterns. */
        public Builder allowlistPatterns(List<Pattern> allowlistPatterns) {
            this.allowlistPatterns = new ArrayList<>(List.copyOf(Objects.requireNonNull(allowlistPatterns, "allowlistPatterns")));
            return this;
        }

        /** Overrides the rejection {@link JaErrorCode}. */
        public Builder errorCode(JaErrorCode errorCode) {
            this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
            return this;
        }

        /** Overrides the user-safe rejection message. */
        public Builder safeMessage(String safeMessage) {
            if (Objects.requireNonNull(safeMessage, "safeMessage").isBlank()) {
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
