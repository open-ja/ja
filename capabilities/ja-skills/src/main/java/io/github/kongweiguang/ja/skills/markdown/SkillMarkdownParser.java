/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.skills.markdown;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLParser;
import io.github.kongweiguang.ja.skills.SkillDescriptor;
import io.github.kongweiguang.ja.skills.SkillDocument;
import io.github.kongweiguang.ja.skills.SkillValidationException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;

/**
 * Parses Agent Skills Markdown with bounded UTF-8 input and Jackson YAML 2.19 frontmatter.
 *
 * @author kongweiguang
 */
public final class SkillMarkdownParser {
    public static final int MAX_FILE_BYTES = 1_048_576;
    public static final int MAX_YAML_TOKENS = 2_048;
    public static final int MAX_YAML_OBJECT_FIELDS = 128;
    public static final int MAX_YAML_ARRAY_ELEMENTS = 256;
    public static final int MAX_YAML_SCALAR_BYTES = 16 * 1024;
    private static final String FRONTMATTER_DELIMITER = "---";
    private static final int MAX_YAML_DEPTH = 20;
    private static final YAMLFactory YAML_FACTORY = createYamlFactory();

    /** Builds the shared thread-safe YAML factory with strict duplicate-key detection enabled. */
    private static YAMLFactory createYamlFactory() {
        YAMLFactory factory = new YAMLFactory();
        factory.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
        return factory;
    }

    /** Creates a parser backed by the shared strict-key streaming YAML factory. */
    public SkillMarkdownParser() {
    }

    /**
     * Parses an in-memory representation after applying the same UTF-8 byte budget as file and stream inputs.
     * Counting encoded bytes rather than UTF-16 units prevents multi-byte content from bypassing the file limit.
     */
    public SkillDocument parse(String sourceId, String location, String markdown) {
        Objects.requireNonNull(markdown, "markdown");
        if (exceedsUtf8Bytes(markdown, MAX_FILE_BYTES)) {
            throw invalid(location, "input exceeds " + MAX_FILE_BYTES + " UTF-8 bytes", null);
        }
        String normalized = normalize(markdown);
        Frontmatter frontmatter = extractFrontmatter(location, normalized);
        ParsedFrontmatter parsed = parseYaml(location, frontmatter.yaml());
        try {
            SkillDescriptor descriptor = new SkillDescriptor(
                    parsed.name(),
                    parsed.description(),
                    sourceId,
                    parsed.tags(),
                    parsed.disableModelInvocation(),
                    location);
            return new SkillDocument(descriptor, frontmatter.body());
        } catch (SkillValidationException error) {
            throw invalid(location, error.getMessage(), error);
        }
    }

    /** Parses a file with a preflight size check and a second bounded read to handle concurrent growth. */
    public SkillDocument parse(String sourceId, Path file) throws IOException {
        Objects.requireNonNull(file, "file");
        Path normalized = file.toAbsolutePath().normalize();
        if (Files.size(normalized) > MAX_FILE_BYTES) {
            throw invalid(normalized.toString(), "file exceeds " + MAX_FILE_BYTES + " bytes", null);
        }
        try (InputStream input = Files.newInputStream(normalized)) {
            return parse(sourceId, normalized.toString(), input);
        }
    }

    /** Reads at most the configured limit plus one byte and rejects malformed UTF-8 instead of replacing it. */
    public SkillDocument parse(String sourceId, String location, InputStream input) throws IOException {
        Objects.requireNonNull(input, "input");
        byte[] bytes = input.readNBytes(MAX_FILE_BYTES + 1);
        if (bytes.length > MAX_FILE_BYTES) {
            throw invalid(location, "input exceeds " + MAX_FILE_BYTES + " bytes", null);
        }
        try {
            String markdown = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
            return parse(sourceId, location, markdown);
        } catch (CharacterCodingException error) {
            throw invalid(location, "input is not valid UTF-8", error);
        }
    }

    /** Normalizes BOM and all common newline conventions before delimiter detection. */
    private static String normalize(String markdown) {
        String withoutBom = markdown.startsWith("\uFEFF") ? markdown.substring(1) : markdown;
        return withoutBom.replace("\r\n", "\n").replace('\r', '\n');
    }

    /** Splits exactly one opening and closing delimiter pair and trims only the Markdown body edges. */
    private static Frontmatter extractFrontmatter(String location, String markdown) {
        int firstLineEnd = markdown.indexOf('\n');
        int openingEnd = firstLineEnd < 0 ? markdown.length() : firstLineEnd;
        if (!markdown.substring(0, openingEnd).equals(FRONTMATTER_DELIMITER) || firstLineEnd < 0) {
            throw invalid(location, "missing opening --- frontmatter delimiter", null);
        }
        int yamlStart = firstLineEnd + 1;
        int cursor = yamlStart;
        while (cursor <= markdown.length()) {
            int lineEnd = markdown.indexOf('\n', cursor);
            if (lineEnd < 0) {
                lineEnd = markdown.length();
            }
            if (markdown.substring(cursor, lineEnd).equals(FRONTMATTER_DELIMITER)) {
                String yaml = markdown.substring(yamlStart, cursor);
                int bodyStart = lineEnd < markdown.length() ? lineEnd + 1 : lineEnd;
                return new Frontmatter(yaml, markdown.substring(bodyStart).trim());
            }
            if (lineEnd == markdown.length()) {
                break;
            }
            cursor = lineEnd + 1;
        }
        throw invalid(location, "missing closing --- frontmatter delimiter", null);
    }

    /**
     * Parses and validates YAML frontmatter in a single streaming pass so DoS bounds, alias
     * rejection, duplicate-key detection, and field extraction never re-parse the input or
     * allocate tree nodes for unknown extension fields.
     */
    private static ParsedFrontmatter parseYaml(String location, String yaml) {
        int depth = 0;
        int tokens = 0;
        boolean sawRootObject = false;
        boolean rootClosed = false;
        String topField = null;
        String name = null;
        String description = null;
        List<String> tags = new ArrayList<>();
        boolean inTagsArray = false;
        boolean disableModelInvocation = false;
        Deque<ContainerState> containers = new ArrayDeque<>();
        try (YAMLParser parser = YAML_FACTORY.createParser(yaml)) {
            JsonToken token;
            while ((token = parser.nextToken()) != null) {
                tokens++;
                if (tokens > MAX_YAML_TOKENS) {
                    throw invalid(location, "YAML token count exceeds " + MAX_YAML_TOKENS, null);
                }
                if (parser.isCurrentAlias()) {
                    throw invalid(location, "YAML aliases are not supported", null);
                }
                if (!sawRootObject) {
                    if (token != JsonToken.START_OBJECT) {
                        throw invalid(location, "frontmatter must be a YAML object", null);
                    }
                    sawRootObject = true;
                }
                switch (token) {
                    case START_OBJECT -> {
                        if (inTagsArray && depth == 2) {
                            throw invalid(
                                    location,
                                    "frontmatter field 'tags' must contain only non-blank strings",
                                    null);
                        }
                        if (depth == 1 && !rootClosed && topField != null) {
                            rejectUnexpectedContainer(location, topField);
                            topField = null;
                        }
                        countArrayElement(containers, location);
                        depth = increaseDepth(location, depth);
                        containers.push(ContainerState.object());
                    }
                    case START_ARRAY -> {
                        if (inTagsArray && depth == 2) {
                            throw invalid(
                                    location,
                                    "frontmatter field 'tags' must contain only non-blank strings",
                                    null);
                        }
                        countArrayElement(containers, location);
                        depth = increaseDepth(location, depth);
                        containers.push(ContainerState.array());
                        if (depth == 2 && !rootClosed && topField != null) {
                            if ("tags".equals(topField)) {
                                inTagsArray = true;
                            } else {
                                rejectUnexpectedContainer(location, topField);
                                topField = null;
                            }
                        }
                    }
                    case END_OBJECT -> {
                        depth--;
                        if (!containers.isEmpty()) {
                            containers.pop();
                        }
                        if (depth == 0) {
                            rootClosed = true;
                        }
                    }
                    case END_ARRAY -> {
                        if (inTagsArray && depth == 2) {
                            inTagsArray = false;
                            topField = null;
                        }
                        depth--;
                        if (!containers.isEmpty()) {
                            containers.pop();
                        }
                    }
                    case FIELD_NAME -> {
                        ContainerState current = containers.peek();
                        if (current != null && current.object) {
                            current.count++;
                            if (current.count > MAX_YAML_OBJECT_FIELDS) {
                                throw invalid(
                                        location,
                                        "YAML object field count exceeds " + MAX_YAML_OBJECT_FIELDS,
                                        null);
                            }
                        }
                        String fieldName = parser.getText();
                        validateScalarBytes(location, fieldName);
                        if (depth == 1 && !rootClosed) {
                            topField = fieldName;
                        }
                    }
                    default -> {
                        if (token.isScalarValue()) {
                            countArrayElement(containers, location);
                            String text = parser.getText();
                            validateScalarBytes(location, text);
                            if (inTagsArray && depth == 2) {
                                if (token != JsonToken.VALUE_STRING || text == null || text.isBlank()) {
                                    throw invalid(
                                            location,
                                            "frontmatter field 'tags' must contain only non-blank strings",
                                            null);
                                }
                                tags.add(text);
                            } else if (depth == 1 && !rootClosed && topField != null) {
                                switch (topField) {
                                    case "name" -> name = requireStringValue(location, "name", token, text);
                                    case "description" ->
                                            description = requireStringValue(location, "description", token, text);
                                    case "tags" -> throw invalid(
                                            location,
                                            "frontmatter field 'tags' must be an array of strings",
                                            null);
                                    case "disable-model-invocation" ->
                                            disableModelInvocation = requireBooleanValue(location, token);
                                    default -> {
                                        // Unknown extension fields remain inert data after budget validation.
                                    }
                                }
                                topField = null;
                            }
                        }
                    }
                }
            }
        } catch (IOException error) {
            throw invalid(location, "invalid YAML frontmatter: " + error.getMessage(), error);
        }
        if (!sawRootObject) {
            throw invalid(location, "frontmatter must be a YAML object", null);
        }
        if (name == null) {
            throw invalid(location, "frontmatter field 'name' must be a non-blank string", null);
        }
        if (description == null) {
            throw invalid(location, "frontmatter field 'description' must be a non-blank string", null);
        }
        List<String> immutableTags = tags.isEmpty() ? List.of() : List.copyOf(tags);
        return new ParsedFrontmatter(name, description.trim(), immutableTags, disableModelInvocation);
    }

    /** Rejects object or array values for scalar frontmatter fields and objects for {@code tags}. */
    private static void rejectUnexpectedContainer(String location, String field) {
        switch (field) {
            case "name", "description" -> throw invalid(
                    location, "frontmatter field '" + field + "' must be a non-blank string", null);
            case "tags" -> throw invalid(
                    location, "frontmatter field 'tags' must be an array of strings", null);
            case "disable-model-invocation" -> throw invalid(
                    location, "frontmatter field 'disable-model-invocation' must be boolean", null);
            default -> {
                // Unknown extension fields remain inert data after budget validation.
            }
        }
    }

    /** Accepts only non-blank string tokens for required textual frontmatter fields. */
    private static String requireStringValue(
            String location, String field, JsonToken token, String value) {
        if (token != JsonToken.VALUE_STRING || value == null || value.isBlank()) {
            throw invalid(location, "frontmatter field '" + field + "' must be a non-blank string", null);
        }
        return value;
    }

    /** Accepts only boolean tokens for {@code disable-model-invocation}. */
    private static boolean requireBooleanValue(String location, JsonToken token) {
        if (token == JsonToken.VALUE_TRUE) {
            return true;
        }
        if (token == JsonToken.VALUE_FALSE) {
            return false;
        }
        throw invalid(location, "frontmatter field 'disable-model-invocation' must be boolean", null);
    }

    /** Increments nesting depth and rejects structures deeper than the streaming safety bound. */
    private static int increaseDepth(String location, int depth) {
        int next = depth + 1;
        if (next > MAX_YAML_DEPTH) {
            throw invalid(location, "YAML nesting exceeds " + MAX_YAML_DEPTH, null);
        }
        return next;
    }

    /** Counts values directly contained by the current array so huge tag lists fail before tree building. */
    private static void countArrayElement(Deque<ContainerState> containers, String location) {
        ContainerState current = containers.peek();
        if (current == null || current.object) {
            return;
        }
        current.count++;
        if (current.count > MAX_YAML_ARRAY_ELEMENTS) {
            throw invalid(location, "YAML array element count exceeds " + MAX_YAML_ARRAY_ELEMENTS, null);
        }
    }

    /** Rejects any YAML scalar token whose UTF-8 representation exceeds the per-scalar budget. */
    private static void validateScalarBytes(String location, String value) {
        if (value != null && exceedsUtf8Bytes(value, MAX_YAML_SCALAR_BYTES)) {
            throw invalid(location, "YAML scalar exceeds " + MAX_YAML_SCALAR_BYTES + " UTF-8 bytes", null);
        }
    }

    /** Counts UTF-8 bytes without allocating an encoded copy and stops as soon as the budget is crossed. */
    private static boolean exceedsUtf8Bytes(String value, int maxBytes) {
        if (value.length() > maxBytes) {
            return true;
        }
        long bytes = 0;
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            if (character < 0x80) {
                bytes += 1;
            } else if (character < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(character)
                    && index + 1 < value.length()
                    && Character.isLowSurrogate(value.charAt(index + 1))) {
                bytes += 4;
                index++;
            } else if (Character.isSurrogate(character)) {
                bytes += 1;
            } else {
                bytes += 3;
            }
            if (bytes > maxBytes) {
                return true;
            }
        }
        return false;
    }

    /** Creates a consistent validation error containing the resource location. */
    private static SkillValidationException invalid(String location, String message, Throwable cause) {
        String detail = "Invalid skill at " + location + ": " + message;
        return cause == null ? new SkillValidationException(detail) : new SkillValidationException(detail, cause);
    }

    /** Internal parsed frontmatter pair. */
    private record Frontmatter(String yaml, String body) {
    }

    /** Validated frontmatter fields extracted in a single streaming pass. */
    private record ParsedFrontmatter(
            String name, String description, List<String> tags, boolean disableModelInvocation) {
    }

    /** Tracks one open YAML object or array with its current field or element count. */
    private static final class ContainerState {
        private final boolean object;
        private int count;

        /** Creates a state for one open container type. */
        private ContainerState(boolean object) {
            this.object = object;
        }

        /** Creates object state whose fields are counted when field names stream in. */
        private static ContainerState object() {
            return new ContainerState(true);
        }

        /** Creates array state whose elements are counted as each value token starts. */
        private static ContainerState array() {
            return new ContainerState(false);
        }
    }
}
