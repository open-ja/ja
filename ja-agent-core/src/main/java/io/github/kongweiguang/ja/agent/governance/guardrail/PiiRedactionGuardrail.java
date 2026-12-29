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
 * Bidirectional {@link InputGuardrail} and {@link OutputGuardrail} that redacts credentials and PII.
 *
 * <p>Reuses {@link SensitiveDataSanitizer#sanitize(String)} for standard credential forms (JSON
 * secrets, {@code Bearer}/{@code Basic}, {@code sk-*} keys, URL userinfo, and key-value secrets)
 * and layers linear-time rules for private keys, JWTs, well-known API keys, email addresses, China
 * resident ID cards, Luhn-verified bank cards, and phone numbers. Non-text blocks such as images,
 * documents, tool calls, and thinking payloads are preserved untouched.
 *
 * <p>A {@link ContentGuardDecision.Transform} is returned only when redaction actually modifies
 * text; clean or already-redacted messages return {@link ContentGuardDecision#allow()} so repeated
 * application is idempotent.
 *
 * @author kongweiguang
 */
public final class PiiRedactionGuardrail implements InputGuardrail, OutputGuardrail {
    private static final String PEM_BEGIN_PREFIX = "-----BEGIN ";
    private static final String PEM_PRIVATE_KEY_SUFFIX = "PRIVATE KEY-----";
    private static final String PEM_END_PREFIX = "-----END ";
    private static final int MAX_PEM_HEADER_LENGTH = 64;

    private static final Pattern JWT_PATTERN = Pattern.compile(
            "(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{5,}\\.eyJ[A-Za-z0-9_-]{5,}\\.[A-Za-z0-9_-]{5,}(?![A-Za-z0-9_-])");
    private static final Pattern API_KEY_PATTERN = Pattern.compile(
            "(?<![A-Za-z0-9_-])(?:"
                    + "gh[pousr]_[A-Za-z0-9]{20,255}"
                    + "|github_pat_[A-Za-z0-9_]{20,255}"
                    + "|glpat-[A-Za-z0-9_-]{16,128}"
                    + "|AKIA[0-9A-Z]{16}"
                    + "|AIza[0-9A-Za-z_-]{35}"
                    + "|xox[baprs]-[0-9A-Za-z-]{10,128}"
                    + ")(?![A-Za-z0-9_-])");
    private static final Pattern EMAIL_CANDIDATE = Pattern.compile(
            "(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,253}(?![A-Za-z0-9.-])");
    private static final Pattern CHINA_ID_CARD_PATTERN = Pattern.compile(
            "(?<![0-9A-Za-z])[1-9][0-9]{5}(?:19|20)[0-9]{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12][0-9]|3[01])[0-9]{3}[0-9Xx](?![0-9A-Za-z])");
    private static final Pattern BANK_CARD_CANDIDATE = Pattern.compile(
            "(?<![0-9A-Za-z])[0-9](?:[ -]?[0-9]){12,18}(?![0-9A-Za-z])");
    private static final Pattern CHINA_PHONE_PATTERN = Pattern.compile(
            "(?<![0-9A-Za-z])(?:\\+?86[-\\s]?)?1[3-9][0-9]{9}(?![0-9A-Za-z])");
    private static final Pattern INTL_PHONE_CANDIDATE = Pattern.compile(
            "(?<![0-9A-Za-z+])\\+[1-9][0-9 \\-()]{5,24}[0-9](?![0-9A-Za-z])");

    private final Config config;

    /** Creates a guardrail backed by an immutable {@link Config}. */
    public PiiRedactionGuardrail(Config config) {
        this.config = Objects.requireNonNull(config, "config");
    }

    /** Creates a guardrail with all built-in credential and PII rules enabled. */
    public static PiiRedactionGuardrail defaults() {
        return new PiiRedactionGuardrail(Config.defaults());
    }

    /** Returns the immutable configuration governing this guardrail. */
    public Config config() {
        return config;
    }

    @Override
    public String name() {
        return getClass().getSimpleName();
    }

    @Override
    public ContentGuardDecision evaluate(InputGuardContext context, UserMessage input) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(input, "input");

        Set<String> matched = new LinkedHashSet<>();
        List<ContentBlock> original = input.content();
        List<ContentBlock> updated = null;

        for (int i = 0; i < original.size(); i++) {
            ContentBlock block = original.get(i);
            if (block instanceof TextContent textContent) {
                String redacted = redact(textContent.text(), matched);
                if (!redacted.equals(textContent.text())) {
                    if (updated == null) {
                        updated = new ArrayList<>(original.subList(0, i));
                    }
                    updated.add(new TextContent(redacted, textContent.textSignature()));
                    continue;
                }
            }
            if (updated != null) {
                updated.add(block);
            }
        }

        if (updated == null) {
            return ContentGuardDecision.allow();
        }
        return new ContentGuardDecision.Transform(
                new UserMessage(updated, input.timestamp()),
                formatReason(matched));
    }

    @Override
    public ContentGuardDecision evaluate(OutputGuardContext context, AssistantMessage output) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(output, "output");

        Set<String> matched = new LinkedHashSet<>();
        List<ContentBlock> original = output.content();
        List<ContentBlock> updated = null;

        for (int i = 0; i < original.size(); i++) {
            ContentBlock block = original.get(i);
            if (block instanceof TextContent textContent) {
                String redacted = redact(textContent.text(), matched);
                if (!redacted.equals(textContent.text())) {
                    if (updated == null) {
                        updated = new ArrayList<>(original.subList(0, i));
                    }
                    updated.add(new TextContent(redacted, textContent.textSignature()));
                    continue;
                }
            }
            if (updated != null) {
                updated.add(block);
            }
        }

        String errorMessage = output.errorMessage();
        String redactedError = errorMessage == null ? null : redact(errorMessage, matched);
        boolean errorChanged = errorMessage != null && !redactedError.equals(errorMessage);

        if (updated == null && !errorChanged) {
            return ContentGuardDecision.allow();
        }
        List<ContentBlock> finalBlocks = updated == null ? original : updated;
        AssistantMessage transformed = new AssistantMessage(
                finalBlocks,
                output.api(),
                output.provider(),
                output.model(),
                output.responseId(),
                output.usage(),
                output.stopReason(),
                errorChanged ? redactedError : errorMessage,
                output.timestamp(),
                output.duration());
        return new ContentGuardDecision.Transform(transformed, formatReason(matched));
    }

    private String redact(String input, Set<String> matched) {
        String current = input;
        if (config.redactPrivateKeys()) {
            current = applyPrivateKeyRedaction(current, marker("[redacted-private-key]"), matched);
        }
        if (config.redactJwt()) {
            current = applyPattern(current, JWT_PATTERN, marker("[redacted-jwt]"), "jwt", matched);
        }
        if (config.sanitizeCredentials()) {
            String sanitized = SensitiveDataSanitizer.sanitize(current);
            if (!sanitized.equals(current)) {
                matched.add("credential");
                current = sanitized;
            }
        }
        if (config.redactApiKeys()) {
            current = applyPattern(
                    current, API_KEY_PATTERN, marker("[redacted-api-key]"), "api_key", matched);
        }
        if (config.redactEmails()) {
            current = applyConditionalPattern(
                    current,
                    EMAIL_CANDIDATE,
                    PiiRedactionGuardrail::isValidEmailDomain,
                    marker("[redacted-email]"),
                    "email",
                    matched);
        }
        if (config.redactChinaIdCards()) {
            current = applyPattern(
                    current,
                    CHINA_ID_CARD_PATTERN,
                    marker("[redacted-id-card]"),
                    "china_id_card",
                    matched);
        }
        if (config.redactBankCards()) {
            current = applyConditionalPattern(
                    current,
                    BANK_CARD_CANDIDATE,
                    PiiRedactionGuardrail::isValidBankCard,
                    marker("[redacted-bank-card]"),
                    "bank_card",
                    matched);
        }
        if (config.redactChinaPhones()) {
            current = applyPattern(
                    current,
                    CHINA_PHONE_PATTERN,
                    marker("[redacted-phone]"),
                    "china_phone",
                    matched);
        }
        if (config.redactInternationalPhones()) {
            current = applyConditionalPattern(
                    current,
                    INTL_PHONE_CANDIDATE,
                    PiiRedactionGuardrail::isValidInternationalPhone,
                    marker("[redacted-phone]"),
                    "intl_phone",
                    matched);
        }
        for (CustomRule rule : config.customRules()) {
            current = applyPattern(current, rule.pattern(), rule.replacement(), rule.name(), matched);
        }
        return current;
    }

    private String marker(String categoryDefault) {
        return config.replacement() != null ? config.replacement() : categoryDefault;
    }

    private static String formatReason(Set<String> matched) {
        return "Redacted sensitive data: " + String.join(", ", matched);
    }

    /**
     * Scans PEM private key blocks linearly without backtracking regexes so large keys never risk
     * stack overflow or ReDoS, while ignoring bare header mentions without a matching footer.
     */
    private static String applyPrivateKeyRedaction(
            String text, String replacement, Set<String> matched) {
        StringBuilder out = null;
        int copyPos = 0;
        int searchPos = 0;
        while (searchPos < text.length()) {
            int beginStart = text.indexOf(PEM_BEGIN_PREFIX, searchPos);
            if (beginStart < 0) {
                break;
            }
            int headerEnd = text.indexOf(PEM_PRIVATE_KEY_SUFFIX, beginStart + PEM_BEGIN_PREFIX.length());
            if (headerEnd < 0 || headerEnd - beginStart > MAX_PEM_HEADER_LENGTH) {
                searchPos = beginStart + PEM_BEGIN_PREFIX.length();
                continue;
            }
            int headerLabelEnd = headerEnd + PEM_PRIVATE_KEY_SUFFIX.length();
            if (containsNewline(text, beginStart, headerLabelEnd)) {
                searchPos = beginStart + PEM_BEGIN_PREFIX.length();
                continue;
            }
            int endStart = text.indexOf(PEM_END_PREFIX, headerLabelEnd);
            if (endStart < 0) {
                searchPos = headerLabelEnd;
                continue;
            }
            int endFooter = text.indexOf(PEM_PRIVATE_KEY_SUFFIX, endStart + PEM_END_PREFIX.length());
            if (endFooter < 0 || endFooter - endStart > MAX_PEM_HEADER_LENGTH) {
                searchPos = headerLabelEnd;
                continue;
            }
            int blockEnd = endFooter + PEM_PRIVATE_KEY_SUFFIX.length();
            if (containsNewline(text, endStart, blockEnd)) {
                searchPos = headerLabelEnd;
                continue;
            }
            if (out == null) {
                out = new StringBuilder(text.length());
            }
            out.append(text, copyPos, beginStart).append(replacement);
            copyPos = blockEnd;
            searchPos = blockEnd;
            matched.add("private_key");
        }
        if (out == null) {
            return text;
        }
        out.append(text, copyPos, text.length());
        return out.toString();
    }

    private static boolean containsNewline(String text, int start, int end) {
        for (int i = start; i < end; i++) {
            char ch = text.charAt(i);
            if (ch == '\n' || ch == '\r') {
                return true;
            }
        }
        return false;
    }

    private static String applyPattern(
            String text, Pattern pattern, String replacement, String ruleName, Set<String> matched) {
        Matcher matcher = pattern.matcher(text);
        StringBuilder out = null;
        int copyPos = 0;
        while (matcher.find()) {
            if (out == null) {
                out = new StringBuilder(text.length());
            }
            out.append(text, copyPos, matcher.start()).append(replacement);
            copyPos = matcher.end();
            matched.add(ruleName);
        }
        if (out == null) {
            return text;
        }
        out.append(text, copyPos, text.length());
        return out.toString();
    }

    private static String applyConditionalPattern(
            String text,
            Pattern pattern,
            CandidatePredicate predicate,
            String replacement,
            String ruleName,
            Set<String> matched) {
        Matcher matcher = pattern.matcher(text);
        StringBuilder out = null;
        int copyPos = 0;
        while (matcher.find()) {
            if (!predicate.test(matcher.group())) {
                continue;
            }
            if (out == null) {
                out = new StringBuilder(text.length());
            }
            out.append(text, copyPos, matcher.start()).append(replacement);
            copyPos = matcher.end();
            matched.add(ruleName);
        }
        if (out == null) {
            return text;
        }
        out.append(text, copyPos, text.length());
        return out.toString();
    }

    /** Validates email domain structure outside the regex to avoid backtracking on malformed input. */
    private static boolean isValidEmailDomain(String candidate) {
        int at = candidate.indexOf('@');
        if (at <= 0 || at >= candidate.length() - 1) {
            return false;
        }
        String domain = candidate.substring(at + 1);
        int lastDot = domain.lastIndexOf('.');
        if (lastDot <= 0 || lastDot >= domain.length() - 1) {
            return false;
        }
        String[] labels = domain.split("\\.", -1);
        if (labels.length < 2) {
            return false;
        }
        for (String label : labels) {
            if (label.isEmpty() || label.length() > 63 || label.startsWith("-") || label.endsWith("-")) {
                return false;
            }
        }
        String tld = labels[labels.length - 1];
        if (tld.length() < 2 || tld.length() > 24) {
            return false;
        }
        for (int i = 0; i < tld.length(); i++) {
            char ch = tld.charAt(i);
            if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z'))) {
                return false;
            }
        }
        return true;
    }

    /** Checks length (13-19 digits), non-uniform digits, and Luhn checksum to skip order IDs. */
    private static boolean isValidBankCard(String candidate) {
        int digitCount = 0;
        boolean allSame = true;
        int firstDigit = -1;
        for (int i = 0; i < candidate.length(); i++) {
            char ch = candidate.charAt(i);
            if (ch >= '0' && ch <= '9') {
                int digit = ch - '0';
                if (firstDigit < 0) {
                    firstDigit = digit;
                } else if (digit != firstDigit) {
                    allSame = false;
                }
                digitCount++;
            }
        }
        if (digitCount < 13 || digitCount > 19 || allSame) {
            return false;
        }
        int sum = 0;
        boolean doubleDigit = false;
        for (int i = candidate.length() - 1; i >= 0; i--) {
            char ch = candidate.charAt(i);
            if (ch < '0' || ch > '9') {
                continue;
            }
            int digit = ch - '0';
            if (doubleDigit) {
                digit *= 2;
                if (digit > 9) {
                    digit -= 9;
                }
            }
            sum += digit;
            doubleDigit = !doubleDigit;
        }
        return sum % 10 == 0;
    }

    /** Enforces E.164 digit bounds (7-15) and clean separator usage to skip dates or expressions. */
    private static boolean isValidInternationalPhone(String candidate) {
        int digits = 0;
        int openParens = 0;
        int closeParens = 0;
        boolean prevSeparator = false;
        for (int i = 1; i < candidate.length(); i++) {
            char ch = candidate.charAt(i);
            if (ch >= '0' && ch <= '9') {
                digits++;
                prevSeparator = false;
            } else if (ch == '(') {
                openParens++;
                prevSeparator = false;
            } else if (ch == ')') {
                closeParens++;
                prevSeparator = false;
            } else if (ch == ' ' || ch == '-') {
                if (prevSeparator) {
                    return false;
                }
                prevSeparator = true;
            } else {
                return false;
            }
        }
        return digits >= 7 && digits <= 15 && openParens == closeParens && openParens <= 1;
    }

    @FunctionalInterface
    private interface CandidatePredicate {
        boolean test(String candidate);
    }

    /**
     * User-supplied redaction rule evaluated after built-in rules.
     *
     * @param name non-blank diagnostic rule name
     * @param pattern non-null compiled regex pattern
     * @param replacement non-blank replacement marker
     */
    public record CustomRule(String name, Pattern pattern, String replacement) {
        /** Rejects blank names/replacements and null patterns. */
        public CustomRule {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("name cannot be blank");
            }
            Objects.requireNonNull(pattern, "pattern");
            Objects.requireNonNull(replacement, "replacement");
            if (replacement.isBlank()) {
                throw new IllegalArgumentException("replacement cannot be blank");
            }
        }
    }

    /**
     * Immutable rule toggle and replacement configuration for {@link PiiRedactionGuardrail}.
     *
     * @param sanitizeCredentials whether to invoke {@link SensitiveDataSanitizer#sanitize(String)}
     * @param redactApiKeys whether to redact well-known provider API key prefixes
     * @param redactJwt whether to redact JWT tokens
     * @param redactPrivateKeys whether to redact PEM private key blocks
     * @param redactEmails whether to redact email addresses
     * @param redactChinaPhones whether to redact China mobile numbers
     * @param redactInternationalPhones whether to redact E.164 {@code +}-prefixed phone numbers
     * @param redactChinaIdCards whether to redact 18-digit China resident ID card numbers
     * @param redactBankCards whether to redact Luhn-valid bank card numbers
     * @param replacement optional unified replacement overriding category-specific markers;
     *     credential redaction via {@link SensitiveDataSanitizer} always emits {@code [redacted]}
     * @param customRules additional immutable redaction rules
     */
    public record Config(
            boolean sanitizeCredentials,
            boolean redactApiKeys,
            boolean redactJwt,
            boolean redactPrivateKeys,
            boolean redactEmails,
            boolean redactChinaPhones,
            boolean redactInternationalPhones,
            boolean redactChinaIdCards,
            boolean redactBankCards,
            String replacement,
            List<CustomRule> customRules) {

        /** Validates optional replacement and copies custom rules defensively. */
        public Config {
            if (replacement != null && replacement.isBlank()) {
                throw new IllegalArgumentException("replacement cannot be blank");
            }
            customRules = customRules == null ? List.of() : List.copyOf(customRules);
        }

        /** Returns a default configuration with every built-in redaction rule enabled. */
        public static Config defaults() {
            return new Config(true, true, true, true, true, true, true, true, true, null, List.of());
        }

        /** Returns a builder initialized with all built-in rules enabled. */
        public static Builder builder() {
            return new Builder();
        }
    }

    /** Mutable builder for {@link Config}. */
    public static final class Builder {
        private boolean sanitizeCredentials = true;
        private boolean redactApiKeys = true;
        private boolean redactJwt = true;
        private boolean redactPrivateKeys = true;
        private boolean redactEmails = true;
        private boolean redactChinaPhones = true;
        private boolean redactInternationalPhones = true;
        private boolean redactChinaIdCards = true;
        private boolean redactBankCards = true;
        private String replacement;
        private final List<CustomRule> customRules = new ArrayList<>();

        private Builder() {
        }

        /** Enables or disables {@link SensitiveDataSanitizer} credential redaction. */
        public Builder sanitizeCredentials(boolean sanitizeCredentials) {
            this.sanitizeCredentials = sanitizeCredentials;
            return this;
        }

        /** Enables or disables API key prefix redaction. */
        public Builder redactApiKeys(boolean redactApiKeys) {
            this.redactApiKeys = redactApiKeys;
            return this;
        }

        /** Enables or disables JWT redaction. */
        public Builder redactJwt(boolean redactJwt) {
            this.redactJwt = redactJwt;
            return this;
        }

        /** Enables or disables PEM private key block redaction. */
        public Builder redactPrivateKeys(boolean redactPrivateKeys) {
            this.redactPrivateKeys = redactPrivateKeys;
            return this;
        }

        /** Enables or disables email address redaction. */
        public Builder redactEmails(boolean redactEmails) {
            this.redactEmails = redactEmails;
            return this;
        }

        /** Enables or disables China mobile phone redaction. */
        public Builder redactChinaPhones(boolean redactChinaPhones) {
            this.redactChinaPhones = redactChinaPhones;
            return this;
        }

        /** Enables or disables international E.164 phone redaction. */
        public Builder redactInternationalPhones(boolean redactInternationalPhones) {
            this.redactInternationalPhones = redactInternationalPhones;
            return this;
        }

        /** Enables or disables China 18-digit resident ID card redaction. */
        public Builder redactChinaIdCards(boolean redactChinaIdCards) {
            this.redactChinaIdCards = redactChinaIdCards;
            return this;
        }

        /** Enables or disables Luhn-verified bank card redaction. */
        public Builder redactBankCards(boolean redactBankCards) {
            this.redactBankCards = redactBankCards;
            return this;
        }

        /** Sets a unified replacement marker for built-in PII rules. */
        public Builder replacement(String replacement) {
            if (replacement != null && replacement.isBlank()) {
                throw new IllegalArgumentException("replacement cannot be blank");
            }
            this.replacement = replacement;
            return this;
        }

        /** Appends a custom redaction rule. */
        public Builder addCustomRule(CustomRule rule) {
            this.customRules.add(Objects.requireNonNull(rule, "rule"));
            return this;
        }

        /** Builds an immutable {@link Config}. */
        public Config build() {
            return new Config(
                    sanitizeCredentials,
                    redactApiKeys,
                    redactJwt,
                    redactPrivateKeys,
                    redactEmails,
                    redactChinaPhones,
                    redactInternationalPhones,
                    redactChinaIdCards,
                    redactBankCards,
                    replacement,
                    customRules);
        }
    }
}
