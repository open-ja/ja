/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.observability.micrometer;

import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionKind;
import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Maps event metadata onto strictly bounded, low-cardinality metric tags and observation keys,
 * alongside OpenTelemetry {@code gen_ai.*} semantic convention attribute names.
 *
 * <p>Identities, prompts, raw tool arguments, exception messages, URLs, file names, contract IDs,
 * and unlisted tool names are never emitted on Meter tags; unknown values collapse to {@code other}.
 *
 * @author kongweiguang
 */
public final class LowCardinalityTags {

    public static final String GEN_AI_SYSTEM = "gen_ai.system";
    public static final String GEN_AI_REQUEST_MODEL = "gen_ai.request.model";
    public static final String GEN_AI_OPERATION_NAME = "gen_ai.operation.name";
    /** Span-only high-cardinality attribute; never attach to Meter tags. */
    public static final String GEN_AI_USAGE_INPUT_TOKENS = "gen_ai.usage.input_tokens";
    /** Span-only high-cardinality attribute; never attach to Meter tags. */
    public static final String GEN_AI_USAGE_OUTPUT_TOKENS = "gen_ai.usage.output_tokens";
    public static final String GEN_AI_RESPONSE_FINISH_REASONS = "gen_ai.response.finish_reasons";
    public static final String GEN_AI_TOOL_NAME = "gen_ai.tool.name";
    /** Span-only high-cardinality attribute; never attach to Meter tags. */
    public static final String GEN_AI_TOOL_CALL_ID = "gen_ai.tool.call.id";

    public static final String OTHER = "other";
    public static final String SUCCESS = "success";
    public static final String ERROR = "error";
    public static final String CANCELLED = "cancelled";
    public static final String DENIED = "denied";
    public static final String EXPIRED = "expired";
    public static final String UNKNOWN = "unknown";

    private static final Set<String> KNOWN_APIS = Set.of(
            "openai-completions", "openai-responses", "anthropic-messages", "google-gemini", "mock");
    private static final Set<String> KNOWN_KINDS = Set.of(
            "input", "output", "reasoning", "cache_read", "cache_write", "total");
    private static final Set<String> KNOWN_STRATEGIES = Set.of(
            "native_json_schema", "tool_fallback", "auto");
    private static final Set<String> KNOWN_REASONS = Set.of(
            "schema_violation", "json_syntax", "decode_error", "empty");
    private static final Set<String> KNOWN_COMPACTION_TRIGGERS = Set.of("manual", "threshold", "overflow");
    private static final Set<String> KNOWN_COMPACTION_STRATEGIES = Set.of(
            "default", "deterministic", "model", "summary", "sliding_window", "truncate", "custom");
    private static final Set<String> KNOWN_COMPACTION_SKIP_REASONS = Set.of(
            "disabled", "below_threshold", "nothing_to_compact", "no_safe_boundary",
            "already_compacted", "no_token_gain");
    private static final Set<String> KNOWN_ESTIMATE_SOURCES = Set.of(
            "heuristic", "calibrated", "provider_plus_delta");
    private static final Set<String> KNOWN_OPERATION_NAMES = Set.of(
            "chat", "execute_tool", "invoke_agent", "compaction");
    private static final Set<String> KNOWN_FINISH_REASONS = Set.of(
            "stop", "length", "tool_calls", "content_filter", "error", "aborted");
    private static final Set<String> KNOWN_LOOP_GUARD_ACTIONS = Set.of(
            "self_correct", "warn", "terminate", "pause");

    private final Set<String> allowedProviders;
    private final Set<String> allowedModels;
    private final Set<String> allowedToolNames;

    public LowCardinalityTags() {
        this(JaObservabilityOptions.defaults());
    }

    public LowCardinalityTags(JaObservabilityOptions options) {
        JaObservabilityOptions effective =
                options == null ? JaObservabilityOptions.defaults() : options;
        this.allowedProviders = effective.allowedProviders();
        this.allowedModels = effective.allowedModels();
        this.allowedToolNames = effective.allowedToolNames();
    }

    public static LowCardinalityTags defaults() {
        return new LowCardinalityTags(JaObservabilityOptions.defaults());
    }

    public static LowCardinalityTags of(JaObservabilityOptions options) {
        return new LowCardinalityTags(options);
    }

    public String provider(String raw) {
        return allowlisted(raw, allowedProviders);
    }

    public String model(String raw) {
        return allowlisted(raw, allowedModels);
    }

    public String tool(String raw) {
        return allowlisted(raw, allowedToolNames);
    }

    /** Normalizes a protocol API identifier to the fixed low-cardinality vocabulary. */
    public String api(String raw) {
        String canonical = canonical(raw, '-');
        if (canonical == null) {
            return OTHER;
        }
        String mapped = switch (canonical) {
            case "openai-completions", "completions", "chat-completions", "openai-chat-completions" ->
                    "openai-completions";
            case "openai-responses", "responses" -> "openai-responses";
            case "anthropic-messages", "messages" -> "anthropic-messages";
            case "google-gemini", "gemini" -> "google-gemini";
            case "mock" -> "mock";
            default -> canonical;
        };
        return KNOWN_APIS.contains(mapped) ? mapped : OTHER;
    }

    /** Normalizes an OTel {@code gen_ai.operation.name} value into the bounded vocabulary. */
    public String operationName(String raw) {
        return inSet(raw, KNOWN_OPERATION_NAMES, OTHER);
    }

    /** Normalizes a provider stop/finish reason for {@code gen_ai.response.finish_reasons}. */
    public String finishReason(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return UNKNOWN;
        }
        String mapped = switch (canonical) {
            case "stop", "end_turn", "completed", "complete", "stop_sequence" -> "stop";
            case "length", "max_tokens", "truncated" -> "length";
            case "tool_calls", "tool_use", "function_call" -> "tool_calls";
            case "content_filter", "safety", "refusal" -> "content_filter";
            case "error", "failed" -> "error";
            case "aborted", "abort", "cancelled", "canceled" -> "aborted";
            default -> canonical;
        };
        return KNOWN_FINISH_REASONS.contains(mapped) ? mapped : OTHER;
    }

    /** Normalizes an arbitrary outcome label into success/error/cancelled/denied/expired/other. */
    public String outcome(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        String exact = switch (canonical) {
            case "success", "succeeded", "completed", "complete", "ok", "done" -> SUCCESS;
            case "error", "failed", "failure", "fail", "exception", "timeout", "timed_out" -> ERROR;
            case "cancelled", "canceled", "cancel", "aborted", "abort" -> CANCELLED;
            case "denied", "deny", "rejected", "reject" -> DENIED;
            case "expired", "expire", "expiration" -> EXPIRED;
            default -> null;
        };
        if (exact != null) {
            return exact;
        }
        if (containsAny(canonical, "cancel", "abort")) {
            return CANCELLED;
        }
        if (containsAny(canonical, "deny", "denied", "reject")) {
            return DENIED;
        }
        if (canonical.contains("expir")) {
            return EXPIRED;
        }
        if (containsAny(canonical, "fail", "error", "exception")) {
            return ERROR;
        }
        return containsAny(canonical, "success", "complet") ? SUCCESS : OTHER;
    }

    /** Normalizes a token kind into one of the six bounded Usage dimensions. */
    public String kind(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        String mapped = switch (canonical.replace("_", "")) {
            case "input", "inputtokens" -> "input";
            case "output", "outputtokens" -> "output";
            case "reasoning", "reasoningtokens" -> "reasoning";
            case "cacheread", "cachereadtokens" -> "cache_read";
            case "cachewrite", "cachewritetokens" -> "cache_write";
            case "total", "totaltokens" -> "total";
            default -> canonical;
        };
        return KNOWN_KINDS.contains(mapped) ? mapped : OTHER;
    }

    /** Normalizes a structured-output strategy into the fixed bounded vocabulary. */
    public String strategy(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        String mapped = switch (canonical) {
            case "native_json_schema", "nativejsonschema", "native", "json_schema" -> "native_json_schema";
            case "tool_fallback", "toolfallback", "fallback" -> "tool_fallback";
            case "auto" -> "auto";
            default -> canonical;
        };
        return KNOWN_STRATEGIES.contains(mapped) ? mapped : OTHER;
    }

    public String compactionTrigger(String raw) {
        return inSet(raw, KNOWN_COMPACTION_TRIGGERS, UNKNOWN);
    }

    /** Normalizes a compaction strategy identifier into a bounded vocabulary. */
    public String compactionStrategy(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return UNKNOWN;
        }
        String mapped = switch (canonical) {
            case "default", "default_compaction", "defaultcompactionstrategy" -> "default";
            case "deterministic", "heuristic" -> "deterministic";
            case "model", "model_summary", "llm", "llm_summary", "summarizer" -> "model";
            case "summary" -> "summary";
            case "sliding_window", "slidingwindow" -> "sliding_window";
            case "truncate", "truncation" -> "truncate";
            case "custom" -> "custom";
            default -> canonical;
        };
        return KNOWN_COMPACTION_STRATEGIES.contains(mapped) ? mapped : OTHER;
    }

    public String compactionStatus(CompactionStatus status) {
        if (status == null) {
            return UNKNOWN;
        }
        return switch (status) {
            case APPLIED -> "applied";
            case SKIPPED -> "skipped";
            case FAILED -> "failed";
            case CANCELLED -> "cancelled";
            default -> OTHER;
        };
    }

    public String compactionSkipReason(String raw) {
        return inSet(raw, KNOWN_COMPACTION_SKIP_REASONS, UNKNOWN);
    }

    public String estimateSource(String raw) {
        return inSet(raw, KNOWN_ESTIMATE_SOURCES, UNKNOWN);
    }

    /** Buckets a free-form validation reason so arbitrary provider text never becomes a tag. */
    public String reason(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        if (KNOWN_REASONS.contains(canonical)) {
            return canonical;
        }
        if (containsAny(canonical, "schema", "required", "violation")) {
            return "schema_violation";
        }
        if (containsAny(canonical, "decode", "deserial", "type_mismatch")) {
            return "decode_error";
        }
        if ((canonical.contains("json") && containsAny(canonical, "syntax", "parse", "malformed"))
                || canonical.contains("syntax")) {
            return "json_syntax";
        }
        return (canonical.equals("empty") || canonical.contains("empty_output") || canonical.equals("blank"))
                ? "empty"
                : OTHER;
    }

    /** Buckets a draft reset diagnostic string so free-form text never explodes cardinality. */
    public String draftResetReason(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        if (containsAny(canonical, "timeout", "timed_out")) {
            return "timeout";
        }
        if (containsAny(canonical, "fallback", "route")) {
            return "model_fallback";
        }
        if (containsAny(canonical, "cancel", "abort")) {
            return "aborted";
        }
        if (containsAny(canonical, "retry", "regenerate")) {
            return "retry";
        }
        return containsAny(canonical, "error", "fail") ? "error" : OTHER;
    }

    /** Normalizes a {@code LoopGuard} intervention action into the bounded vocabulary. */
    public String loopGuardAction(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        if (KNOWN_LOOP_GUARD_ACTIONS.contains(canonical)) {
            return canonical;
        }
        if (canonical.contains("correct")) {
            return "self_correct";
        }
        if (containsAny(canonical, "terminat", "stop", "abort")) {
            return "terminate";
        }
        if (canonical.contains("warn")) {
            return "warn";
        }
        return containsAny(canonical, "pause", "suspend") ? "pause" : OTHER;
    }

    public String suspensionKind(SuspensionKind kind) {
        if (kind == null) {
            return OTHER;
        }
        return switch (kind) {
            case APPROVAL -> "approval";
            case USER_INPUT -> "user_input";
            case CHILD_WAIT -> "child_wait";
            case EXTERNAL_CALL -> "external_call";
            default -> OTHER;
        };
    }

    /** Normalizes an approval or suspension decision string into bounded tags. */
    public String decision(String raw) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return OTHER;
        }
        String exact = switch (canonical) {
            case "approve", "approved", "approval", "allow", "allowed" -> "approve";
            case "answered", "answer", "submitted", "submit" -> "answered";
            case "deny", "denied", "reject", "rejected" -> "deny";
            case "expired", "expire" -> "expired";
            case "cancelled", "canceled", "cancel", "aborted" -> "cancelled";
            default -> null;
        };
        if (exact != null) {
            return exact;
        }
        if (containsAny(canonical, "approv", "allow")) {
            return "approve";
        }
        if (containsAny(canonical, "answer", "submit")) {
            return "answered";
        }
        if (containsAny(canonical, "deny", "denied", "reject")) {
            return "deny";
        }
        if (canonical.contains("expir")) {
            return "expired";
        }
        return containsAny(canonical, "cancel", "abort") ? "cancelled" : OTHER;
    }

    public String decision(SuspensionItem item) {
        return item == null || item.state() == null ? OTHER : decision(item.kind(), item.state());
    }

    public String decision(SuspensionKind kind, ItemState state) {
        if (state == null) {
            return OTHER;
        }
        return switch (state) {
            case ANSWERED -> kind == SuspensionKind.APPROVAL ? "approve" : "answered";
            case DENIED -> "deny";
            case EXPIRED -> "expired";
            case CANCELLED -> "cancelled";
            case PENDING -> OTHER;
            default -> OTHER;
        };
    }

    public String disposition(OutcomeDisposition disposition) {
        if (disposition == null) {
            return OTHER;
        }
        return switch (disposition) {
            case CONFIRM_SUCCEEDED -> "confirm_succeeded";
            case CONFIRM_FAILED -> "confirm_failed";
            case AUTHORIZE_RETRY -> "authorize_retry";
            case TERMINATE_RUN -> "terminate_run";
            default -> OTHER;
        };
    }

    /** Normalizes an ISO 4217 three-letter currency code; blank -> unknown, malformed -> other. */
    public String currency(String raw) {
        String cleaned = clean(raw);
        if (cleaned.isEmpty()) {
            return UNKNOWN;
        }
        if (cleaned.length() != 3) {
            return OTHER;
        }
        for (int index = 0; index < cleaned.length(); index++) {
            char ch = cleaned.charAt(index);
            if (ch < 'a' || ch > 'z') {
                return OTHER;
            }
        }
        return cleaned;
    }

    public Set<String> allowedProviders() {
        return allowedProviders;
    }

    public Set<String> allowedModels() {
        return allowedModels;
    }

    public Set<String> allowedToolNames() {
        return allowedToolNames;
    }

    private static String clean(String raw) {
        return raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
    }

    private static String canonical(String raw, char separator) {
        String cleaned = clean(raw);
        if (cleaned.isEmpty()) {
            return null;
        }
        char replaced = separator == '-' ? '_' : '-';
        return cleaned.replace(replaced, separator).replace(' ', separator);
    }

    private static String inSet(String raw, Set<String> known, String emptyFallback) {
        String canonical = canonical(raw, '_');
        if (canonical == null) {
            return emptyFallback;
        }
        return known.contains(canonical) ? canonical : OTHER;
    }

    private static boolean containsAny(String value, String... needles) {
        for (String needle : needles) {
            if (value.contains(needle)) {
                return true;
            }
        }
        return false;
    }

    private static String allowlisted(String raw, Set<String> allowlist) {
        Objects.requireNonNull(allowlist, "allowlist");
        String normalized = clean(raw);
        return normalized.isEmpty() || !allowlist.contains(normalized) ? OTHER : normalized;
    }
}
