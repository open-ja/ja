/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance.guardrail;

import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Minimal bidirectional {@link InputGuardrail} and {@link OutputGuardrail} redacting credentials
 * (via {@link SensitiveDataSanitizer}) and configurable regex {@link Rule} entries.
 *
 * <p>Default rules cover email, phone, and common provider API keys alongside bearer/basic/sk-key
 * secrets. Supply custom {@link Rule} instances for enterprise DLP policies (Luhn, IBAN, SSN).
 *
 * @author kongweiguang
 */
public final class PiiRedactionGuardrail implements InputGuardrail, OutputGuardrail {
    private static final List<Rule> DEFAULT_RULES = List.of(
            new Rule("api_key", Pattern.compile(
                    "(?<![A-Za-z0-9_-])(?:gh[pousr]_[A-Za-z0-9]{20,255}|github_pat_[A-Za-z0-9_]{20,255}"
                            + "|glpat-[A-Za-z0-9_-]{16,128}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}"
                            + "|xox[baprs]-[0-9A-Za-z-]{10,128})(?![A-Za-z0-9_-])"), "[redacted-api-key]"),
            new Rule("email", Pattern.compile(
                    "(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,253}\\.[A-Za-z]{2,24}(?![A-Za-z0-9.-])"),
                    "[redacted-email]"),
            new Rule("phone", Pattern.compile(
                    "(?<![0-9A-Za-z])(?:\\+?86[-\\s]?)?1[3-9][0-9]{9}(?![0-9A-Za-z])"
                            + "|(?<![0-9A-Za-z+])\\+[1-9][0-9]{0,2}[\\s-]?(?:\\([0-9]{1,4}\\)|[0-9]{1,4})"
                            + "[\\s-]?[0-9]{3,4}[\\s-]?[0-9]{3,4}(?![0-9A-Za-z])"), "[redacted-phone]"));

    private final boolean sanitizeCredentials;
    private final List<Rule> rules;

    /** Creates a guardrail applying credential sanitization and {@code rules}. */
    public PiiRedactionGuardrail(boolean sanitizeCredentials, List<Rule> rules) {
        this.sanitizeCredentials = sanitizeCredentials;
        this.rules = List.copyOf(Objects.requireNonNull(rules, "rules"));
    }

    /** Returns the built-in default redaction rules (API keys, email, phone). */
    public static List<Rule> defaultRules() {
        return DEFAULT_RULES;
    }

    /** Creates a guardrail with credential sanitization and all {@link #defaultRules()} enabled. */
    public static PiiRedactionGuardrail defaults() {
        return new PiiRedactionGuardrail(true, DEFAULT_RULES);
    }

    /** Creates a guardrail combining {@link #defaultRules()} with caller-supplied custom rules. */
    public static PiiRedactionGuardrail withAdditionalRules(List<Rule> additionalRules) {
        List<Rule> combined = new ArrayList<>(DEFAULT_RULES);
        combined.addAll(Objects.requireNonNull(additionalRules, "additionalRules"));
        return new PiiRedactionGuardrail(true, combined);
    }

    @Override
    public String name() {
        return "pii-redaction";
    }

    @Override
    public ContentGuardDecision evaluate(InputGuardContext context, UserMessage input) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(input, "input");
        Set<String> matched = new LinkedHashSet<>();
        List<ContentBlock> updated = redactBlocks(input.content(), matched);
        return updated == null
                ? ContentGuardDecision.allow()
                : new ContentGuardDecision.Transform(
                        new UserMessage(updated, input.timestamp()),
                        "Redacted sensitive data: " + String.join(", ", matched));
    }

    @Override
    public ContentGuardDecision evaluate(OutputGuardContext context, AssistantMessage output) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(output, "output");
        Set<String> matched = new LinkedHashSet<>();
        List<ContentBlock> updated = redactBlocks(output.content(), matched);
        String error = output.errorMessage();
        String redactedError = error == null ? null : redact(error, matched);
        boolean errorChanged = error != null && !redactedError.equals(error);
        if (updated == null && !errorChanged) {
            return ContentGuardDecision.allow();
        }
        return new ContentGuardDecision.Transform(
                new AssistantMessage(
                        updated == null ? output.content() : updated,
                        output.api(), output.provider(), output.model(), output.responseId(),
                        output.usage(), output.stopReason(), errorChanged ? redactedError : error,
                        output.timestamp(), output.duration()),
                "Redacted sensitive data: " + String.join(", ", matched));
    }

    private List<ContentBlock> redactBlocks(List<ContentBlock> original, Set<String> matched) {
        List<ContentBlock> updated = null;
        for (int i = 0; i < original.size(); i++) {
            ContentBlock block = original.get(i);
            if (block instanceof TextContent text) {
                String redacted = redact(text.text(), matched);
                if (!redacted.equals(text.text())) {
                    if (updated == null) {
                        updated = new ArrayList<>(original.subList(0, i));
                    }
                    updated.add(new TextContent(redacted, text.textSignature()));
                    continue;
                }
            }
            if (updated != null) {
                updated.add(block);
            }
        }
        return updated;
    }

    private String redact(String text, Set<String> matched) {
        String current = text;
        if (sanitizeCredentials) {
            String sanitized = SensitiveDataSanitizer.sanitize(current);
            if (!sanitized.equals(current)) {
                matched.add("credential");
                current = sanitized;
            }
        }
        for (Rule rule : rules) {
            Matcher matcher = rule.pattern().matcher(current);
            if (matcher.find()) {
                current = matcher.replaceAll(Matcher.quoteReplacement(rule.replacement()));
                matched.add(rule.name());
            }
        }
        return current;
    }

    /** Compiled regex redaction rule. */
    public record Rule(String name, Pattern pattern, String replacement) {
        /** Rejects blank names/replacements and null patterns. */
        public Rule {
            if (Objects.requireNonNull(name, "name").isBlank()) {
                throw new IllegalArgumentException("name cannot be blank");
            }
            Objects.requireNonNull(pattern, "pattern");
            if (Objects.requireNonNull(replacement, "replacement").isBlank()) {
                throw new IllegalArgumentException("replacement cannot be blank");
            }
        }
    }
}
