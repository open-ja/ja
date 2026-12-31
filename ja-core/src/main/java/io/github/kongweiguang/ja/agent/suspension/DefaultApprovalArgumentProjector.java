/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.suspension;

import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Default fail-closed argument projector: allowlisted scalar strings are sanitized and bounded,
 * sensitive keys are always redacted, and every other field exposes only its JSON type and length.
 *
 * @author kongweiguang
 */
public final class DefaultApprovalArgumentProjector implements ApprovalArgumentProjector {
    /** Fixed replacement for credential-bearing keys. */
    public static final String REDACTED = "[redacted]";
    /** Maximum displayed length of an allowlisted string value. */
    public static final int MAX_ALLOWLISTED_STRING_LENGTH = 256;
    /** Wildcard tool key for an allowlist applied to tools without a dedicated entry. */
    private static final String WILDCARD_TOOL = "*";
    private static final Set<String> SENSITIVE_KEY_WORDS = Set.of(
            "token", "secret", "secrets", "password", "passwd", "pwd", "apikey",
            "authorization", "credential", "credentials", "privatekey", "secretkey", "cookie");
    private static final DefaultApprovalArgumentProjector STRICT_DEFAULT =
            new DefaultApprovalArgumentProjector(Map.of());

    private final Map<String, Set<String>> allowedFieldsByTool;

    /** Creates a projector with no allowlisted fields, so every non-sensitive value is metadata. */
    public DefaultApprovalArgumentProjector() {
        this(Map.of());
    }

    /**
     * Creates a projector with optional per-tool field allowlists; a {@code "*"} key supplies the
     * fallback allowlist for tools without a dedicated entry.
     *
     * @param allowedFieldsByTool map from tool name to allowed top-level field names
     */
    public DefaultApprovalArgumentProjector(
            Map<String, ? extends Collection<String>> allowedFieldsByTool) {
        Objects.requireNonNull(allowedFieldsByTool, "allowedFieldsByTool");
        LinkedHashMap<String, Set<String>> copy = new LinkedHashMap<>();
        allowedFieldsByTool.forEach((toolName, fields) -> {
            Objects.requireNonNull(toolName, "toolName");
            Objects.requireNonNull(fields, "allowed fields");
            if (toolName.isBlank()) {
                throw new IllegalArgumentException("toolName cannot be blank");
            }
            LinkedHashSet<String> fieldNames = new LinkedHashSet<>();
            for (String field : fields) {
                Objects.requireNonNull(field, "field name");
                if (field.isBlank()) {
                    throw new IllegalArgumentException("field name cannot be blank");
                }
                fieldNames.add(field);
            }
            copy.put(toolName, Collections.unmodifiableSet(fieldNames));
        });
        this.allowedFieldsByTool = Collections.unmodifiableMap(copy);
    }

    /** Returns the shared strict projector with no allowlisted fields. */
    public static DefaultApprovalArgumentProjector strictDefault() {
        return STRICT_DEFAULT;
    }

    /** Creates a strict projector with explicit per-tool field allowlists. */
    public static DefaultApprovalArgumentProjector withAllowedFields(
            Map<String, ? extends Collection<String>> allowedFieldsByTool) {
        return new DefaultApprovalArgumentProjector(allowedFieldsByTool);
    }

    /** Projects arguments preserving field order while enforcing redaction and disclosure rules. */
    @Override
    public Map<String, Object> project(
            ToolCallContext context, AgentTool tool, Map<String, Object> arguments) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(tool, "tool");
        Objects.requireNonNull(arguments, "arguments");
        String toolName = Objects.requireNonNull(tool.definition(), "tool.definition").name();
        Set<String> allowedFields = allowedFields(toolName);
        JsonMaps.Builder projected = JsonMaps.builder();
        for (Map.Entry<String, Object> field : arguments.entrySet()) {
            String name = field.getKey();
            Object value = field.getValue();
            if (isSensitiveKey(name)) {
                projected.put(name, REDACTED);
            } else if (allowedFields.contains(name)) {
                projected.put(name, projectAllowed(value));
            } else {
                projected.put(name, metadata(value));
            }
        }
        return projected.build();
    }

    /** Looks up a definition tool allowlist and falls back to the wildcard entry. */
    private Set<String> allowedFields(String definitionToolName) {
        Set<String> fields = allowedFieldsByTool.get(definitionToolName);
        if (fields == null) {
            fields = allowedFieldsByTool.get(WILDCARD_TOOL);
        }
        return fields == null ? Set.of() : fields;
    }

    /** Sanitizes and bounds allowlisted scalar strings; nested values never expose raw payloads. */
    private static Object projectAllowed(Object value) {
        if (value instanceof String string) {
            String sanitized = SensitiveDataSanitizer.sanitize(string);
            if (sanitized.length() > MAX_ALLOWLISTED_STRING_LENGTH) {
                sanitized = sanitized.substring(0, MAX_ALLOWLISTED_STRING_LENGTH);
            }
            return sanitized;
        }
        if (value instanceof Map<?, ?> || value instanceof Collection<?>) {
            return metadata(value);
        }
        return JsonMaps.copyValue(value);
    }

    /** Builds a metadata-only placeholder carrying JSON type and a safe structural length. */
    private static Map<String, Object> metadata(Object value) {
        return JsonMaps.builder()
                .put("type", typeName(value))
                .put("length", valueLength(value))
                .build();
    }

    /** Returns the JSON type name without inspecting nested values. */
    private static String typeName(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof String) {
            return "string";
        }
        if (value instanceof Number) {
            return "number";
        }
        if (value instanceof Boolean) {
            return "boolean";
        }
        if (value instanceof Collection<?>) {
            return "array";
        }
        if (value instanceof Map<?, ?>) {
            return "object";
        }
        throw JaException.invalidArgument("Unsupported JSON value type: " + value.getClass().getName());
    }

    /** Returns a safe length: character count, textual number length, element count, or field count. */
    private static long valueLength(Object value) {
        if (value == null) {
            return 0L;
        }
        if (value instanceof String string) {
            return string.length();
        }
        if (value instanceof Number number) {
            return JsonMaps.toBigDecimal(number).toString().length();
        }
        if (value instanceof Boolean bool) {
            return bool ? 4L : 5L;
        }
        if (value instanceof Collection<?> array) {
            return array.size();
        }
        if (value instanceof Map<?, ?> object) {
            return object.size();
        }
        throw JaException.invalidArgument("Unsupported JSON value type: " + value.getClass().getName());
    }

    /**
     * Classifies credential-bearing keys using both the shared suffix predicate and word-boundary
     * matching so names such as {@code authorizationHeader} or {@code tokenValue} are redacted,
     * while plural accounting names such as {@code max_tokens} remain metadata.
     */
    private static boolean isSensitiveKey(String key) {
        if (SensitiveDataSanitizer.isSensitiveKeyName(key)) {
            return true;
        }
        List<String> words = keyWords(key);
        for (String word : words) {
            if (SENSITIVE_KEY_WORDS.contains(word)) {
                return true;
            }
        }
        for (int index = 0; index + 1 < words.size(); index++) {
            if (SENSITIVE_KEY_WORDS.contains(words.get(index) + words.get(index + 1))) {
                return true;
            }
        }
        return false;
    }

    /** Splits camelCase and separator-delimited keys into normalized lowercase words. */
    private static List<String> keyWords(String key) {
        List<String> words = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        for (int index = 0; index < key.length(); index++) {
            char c = key.charAt(index);
            if (!Character.isLetterOrDigit(c)) {
                flushWord(current, words);
                continue;
            }
            if (Character.isUpperCase(c)
                    && current.length() > 0
                    && index > 0
                    && Character.isLowerCase(key.charAt(index - 1))) {
                flushWord(current, words);
            }
            current.append(Character.toLowerCase(c));
        }
        flushWord(current, words);
        return words;
    }

    /** Moves one accumulated word into the result list when non-empty. */
    private static void flushWord(StringBuilder current, List<String> words) {
        if (current.length() > 0) {
            words.add(current.toString().toLowerCase(Locale.ROOT));
            current.setLength(0);
        }
    }
}
