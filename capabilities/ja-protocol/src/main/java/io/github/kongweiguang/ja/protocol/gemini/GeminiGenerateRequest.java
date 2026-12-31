/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.gemini;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable parsed representation of an inbound Google Gemini {@code generateContent} or
 * {@code streamGenerateContent} JSON request payload.
 *
 * <p>Accepts canonical REST camelCase field names (such as {@code systemInstruction},
 * {@code generationConfig}, and {@code inlineData}) as well as snake_case aliases used by some
 * protobuf-JSON clients, while staying strictly free of Jackson types.
 *
 * @author kongweiguang
 * @param contents non-empty ordered list of Gemini content entries
 * @param systemInstruction optional flattened system instruction text
 * @param generationConfig optional generation configuration block
 */
public record GeminiGenerateRequest(
        List<ContentItem> contents,
        String systemInstruction,
        GenerationConfig generationConfig) {

    /** Validates required content entries and freezes list snapshots defensively. */
    public GeminiGenerateRequest {
        Objects.requireNonNull(contents, "contents");
        if (contents.isEmpty()) {
            throw JaException.invalidArgument("Gemini contents must not be empty");
        }
        contents = List.copyOf(contents);
    }

    /**
     * Parses a raw Gemini GenerateContent JSON string using the supplied codec.
     *
     * @param json raw UTF-8 JSON object payload
     * @param codec JSON codec used to parse the payload
     * @return immutable parsed request
     */
    public static GeminiGenerateRequest parse(String json, JsonCodec codec) {
        Objects.requireNonNull(codec, "codec");
        if (json == null || json.isBlank()) {
            throw JaException.invalidArgument("Request JSON cannot be blank");
        }
        Map<String, Object> root = parseRequestObject(json, codec);
        return fromJson(root);
    }

    /**
     * Converts a parsed JSON root object into a {@link GeminiGenerateRequest}, validating required
     * structure and numeric bounds before admission.
     *
     * @param root parsed JSON root object
     * @return immutable parsed request
     */
    public static GeminiGenerateRequest fromJson(Map<String, Object> root) {
        Objects.requireNonNull(root, "root");
        List<ContentItem> contents = parseContents(root.get("contents"));
        String systemInstruction = parseSystemInstruction(
                firstPresent(root, "systemInstruction", "system_instruction"));
        GenerationConfig generationConfig = parseGenerationConfig(
                firstPresent(root, "generationConfig", "generation_config"));
        return new GeminiGenerateRequest(contents, systemInstruction, generationConfig);
    }

    /** Parses raw JSON into an object while normalizing syntax errors as HTTP 400 invalid input. */
    private static Map<String, Object> parseRequestObject(String json, JsonCodec codec) {
        try {
            return codec.parseObject(json);
        } catch (JaException error) {
            throw JaException.invalidArgument("Invalid Gemini request JSON: " + error.getMessage());
        }
    }

    /** Parses the required {@code contents} array of {@code user} and {@code model} turns. */
    private static List<ContentItem> parseContents(Object value) {
        if (!(value instanceof List<?> array) || array.isEmpty()) {
            throw JaException.invalidArgument("Gemini contents must be a non-empty array");
        }
        List<ContentItem> items = new ArrayList<>(array.size());
        for (Object element : array) {
            Map<String, Object> contentObj = requireObject(element, "content");
            String role = optionalString(contentObj, "role");
            if (role == null || role.isBlank()) {
                role = "user";
            } else if (!"user".equals(role) && !"model".equals(role)) {
                throw JaException.invalidArgument("Unsupported Gemini content role: " + role);
            }
            List<Part> parts = parseParts(contentObj.get("parts"));
            items.add(new ContentItem(role, parts));
        }
        return items;
    }

    /** Parses one content entry's ordered {@code parts} array. */
    private static List<Part> parseParts(Object value) {
        if (!(value instanceof List<?> array) || array.isEmpty()) {
            throw JaException.invalidArgument("Gemini content parts must be a non-empty array");
        }
        List<Part> parts = new ArrayList<>(array.size());
        for (Object element : array) {
            parts.add(parsePart(requireObject(element, "part")));
        }
        return parts;
    }

    /** Parses one Gemini part into text, inlineData, fileData, functionCall, or functionResponse. */
    private static Part parsePart(Map<String, Object> partObj) {
        String thoughtSignature = optionalString(
                partObj, "thoughtSignature", "thought_signature");
        Object inlineData = firstPresent(partObj, "inlineData", "inline_data");
        if (inlineData != null) {
            Map<String, Object> inlineObj = requireObject(inlineData, "inlineData");
            String mimeType = requireString(inlineObj, "mimeType", "mime_type");
            String data = requireString(inlineObj, "data", "data");
            return new InlineDataPart(mimeType, data);
        }
        Object fileData = firstPresent(partObj, "fileData", "file_data");
        if (fileData != null) {
            Map<String, Object> fileObj = requireObject(fileData, "fileData");
            String mimeType = optionalString(fileObj, "mimeType", "mime_type");
            String fileUri = requireString(fileObj, "fileUri", "file_uri");
            return new FileDataPart(mimeType, fileUri);
        }
        Object functionCall = firstPresent(partObj, "functionCall", "function_call");
        if (functionCall != null) {
            Map<String, Object> callObj = requireObject(functionCall, "functionCall");
            String id = optionalString(callObj, "id");
            String name = requireString(callObj, "name", "name");
            Object argsValue = callObj.get("args");
            Map<String, Object> args = argsValue == null
                    ? JsonMaps.empty()
                    : requireObject(argsValue, "functionCall.args");
            return new FunctionCallPart(id, name, args, thoughtSignature);
        }
        Object functionResponse = firstPresent(partObj, "functionResponse", "function_response");
        if (functionResponse != null) {
            Map<String, Object> responseObj = requireObject(functionResponse, "functionResponse");
            String id = optionalString(responseObj, "id");
            String name = requireString(responseObj, "name", "name");
            Object payloadValue = responseObj.get("response");
            Map<String, Object> response = payloadValue == null
                    ? JsonMaps.empty()
                    : requireObject(payloadValue, "functionResponse.response");
            return new FunctionResponsePart(id, name, response);
        }
        String text = optionalString(partObj, "text");
        if (text != null) {
            boolean thought = optionalBoolean(partObj, "thought", false);
            return new TextPart(text, thought, thoughtSignature);
        }
        throw JaException.invalidArgument(
                "Gemini part must contain text, inlineData, fileData, functionCall, or functionResponse");
    }

    /** Parses optional {@code systemInstruction} from a plain string or {@code {parts:[...]}} object. */
    private static String parseSystemInstruction(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String string) {
            return string;
        }
        if (value instanceof Map<?, ?> map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> object = (Map<String, Object>) map;
            Object partsValue = object.get("parts");
            if (!(partsValue instanceof List<?> array)) {
                throw JaException.invalidArgument(
                        "Gemini systemInstruction.parts must be an array");
            }
            List<String> texts = new ArrayList<>();
            for (Object element : array) {
                Map<String, Object> partObj = requireObject(element, "systemInstruction.part");
                String text = optionalString(partObj, "text");
                if (text != null && !text.isBlank()) {
                    texts.add(text);
                }
            }
            return texts.isEmpty() ? null : String.join("\n\n", texts);
        }
        throw JaException.invalidArgument("Gemini systemInstruction must be a string or object");
    }

    /** Parses optional {@code generationConfig} parameters and nested {@code thinkingConfig}. */
    private static GenerationConfig parseGenerationConfig(Object value) {
        if (value == null) {
            return null;
        }
        Map<String, Object> config = requireObject(value, "generationConfig");
        Double temperature = optionalDouble(config, "temperature");
        Integer maxOutputTokens = optionalInt(config, "maxOutputTokens", "max_output_tokens");
        Double topP = optionalDouble(config, "topP", "top_p");
        List<String> stopSequences = parseStopSequences(
                firstPresent(config, "stopSequences", "stop_sequences"));
        String responseMimeType = optionalString(
                config, "responseMimeType", "response_mime_type");
        Object schemaValue = firstPresent(config, "responseSchema", "response_schema");
        Map<String, Object> responseSchema = schemaValue == null
                ? null
                : requireObject(schemaValue, "responseSchema");
        ThinkingConfig thinkingConfig = parseThinkingConfig(
                firstPresent(config, "thinkingConfig", "thinking_config"));
        return new GenerationConfig(
                temperature,
                maxOutputTokens,
                topP,
                stopSequences,
                responseMimeType,
                responseSchema,
                thinkingConfig);
    }

    /** Parses optional {@code thinkingConfig} block. */
    private static ThinkingConfig parseThinkingConfig(Object value) {
        if (value == null) {
            return null;
        }
        Map<String, Object> object = requireObject(value, "thinkingConfig");
        Integer budget = optionalInt(object, "thinkingBudget", "thinking_budget");
        Object includeValue = firstPresent(object, "includeThoughts", "include_thoughts");
        Boolean includeThoughts;
        if (includeValue == null) {
            includeThoughts = null;
        } else if (includeValue instanceof Boolean bool) {
            includeThoughts = bool;
        } else {
            throw JaException.invalidArgument("Gemini field 'includeThoughts' must be a boolean");
        }
        return new ThinkingConfig(budget, includeThoughts);
    }

    /** Parses optional {@code stopSequences} string array. */
    private static List<String> parseStopSequences(Object value) {
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> array)) {
            throw JaException.invalidArgument("Gemini stopSequences must be an array");
        }
        List<String> sequences = new ArrayList<>(array.size());
        for (Object element : array) {
            if (!(element instanceof String string)) {
                throw JaException.invalidArgument("Gemini stopSequences elements must be strings");
            }
            sequences.add(string);
        }
        return sequences;
    }

    /** Returns the first present non-null JSON value matching {@code primary} or {@code alias}. */
    private static Object firstPresent(Map<String, Object> object, String primary, String alias) {
        Object value = object.get(primary);
        if (value != null) {
            return value;
        }
        return object.get(alias);
    }

    /** Validates that a JSON value is an object. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> requireObject(Object value, String fieldName) {
        if (value instanceof Map<?, ?> object) {
            return (Map<String, Object>) object;
        }
        throw JaException.invalidArgument("Gemini field '" + fieldName + "' must be an object");
    }

    /** Reads a required non-blank string checking primary and alias field names. */
    private static String requireString(Map<String, Object> object, String primary, String alias) {
        String value = optionalString(object, primary, alias);
        if (value == null || value.isBlank()) {
            throw JaException.invalidArgument("Gemini field '" + primary + "' is required");
        }
        return value;
    }

    /** Reads an optional string field. */
    private static String optionalString(Map<String, Object> object, String key) {
        Object value = object.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof String string) {
            return string;
        }
        throw JaException.invalidArgument("Gemini field '" + key + "' must be a string");
    }

    /** Reads an optional string field checking primary and alias keys. */
    private static String optionalString(Map<String, Object> object, String primary, String alias) {
        Object value = firstPresent(object, primary, alias);
        if (value == null) {
            return null;
        }
        if (value instanceof String string) {
            return string;
        }
        throw JaException.invalidArgument("Gemini field '" + primary + "' must be a string");
    }

    /** Reads an optional exact integer checking primary and alias keys. */
    private static Integer optionalInt(Map<String, Object> object, String primary, String alias) {
        Object value = firstPresent(object, primary, alias);
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            try {
                return JsonMaps.toBigDecimal(number).intValueExact();
            } catch (ArithmeticException error) {
                throw JaException.invalidArgument(
                        "Gemini field '" + primary + "' must be an integer");
            }
        }
        throw JaException.invalidArgument("Gemini field '" + primary + "' must be an integer");
    }

    /** Reads an optional finite double field. */
    private static Double optionalDouble(Map<String, Object> object, String key) {
        return optionalDouble(object, key, key);
    }

    /** Reads an optional finite double field checking primary and alias keys. */
    private static Double optionalDouble(Map<String, Object> object, String primary, String alias) {
        Object value = firstPresent(object, primary, alias);
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        throw JaException.invalidArgument("Gemini field '" + primary + "' must be a number");
    }

    /** Reads an optional boolean field with a fallback default. */
    private static boolean optionalBoolean(Map<String, Object> object, String key, boolean defaultValue) {
        Object value = object.get(key);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Boolean bool) {
            return bool;
        }
        throw JaException.invalidArgument("Gemini field '" + key + "' must be a boolean");
    }

    /**
     * One role-tagged Gemini conversation turn containing ordered parts.
     *
     * @author kongweiguang
     * @param role {@code "user"} or {@code "model"}
     * @param parts immutable ordered content parts
     */
    public record ContentItem(String role, List<Part> parts) {
        /** Validates role and freezes parts defensively. */
        public ContentItem {
            if (role == null || role.isBlank()) {
                throw JaException.invalidArgument("Gemini content role cannot be blank");
            }
            Objects.requireNonNull(parts, "parts");
            parts = List.copyOf(parts);
        }
    }

    /**
     * Sealed union of typed parts inside a Gemini {@link ContentItem}.
     *
     * @author kongweiguang
     */
    public sealed interface Part permits
            TextPart,
            InlineDataPart,
            FileDataPart,
            FunctionCallPart,
            FunctionResponsePart {
    }

    /**
     * Text or thought part.
     *
     * @author kongweiguang
     * @param text visible text or thought content
     * @param thought whether this part represents model thinking
     * @param thoughtSignature optional opaque Gemini replay signature
     */
    public record TextPart(String text, boolean thought, String thoughtSignature) implements Part {
        /** Rejects null text values. */
        public TextPart {
            Objects.requireNonNull(text, "text");
        }
    }

    /**
     * Inline base64 media part ({@code inlineData}).
     *
     * @author kongweiguang
     * @param mimeType media MIME type
     * @param data base64-encoded payload
     */
    public record InlineDataPart(String mimeType, String data) implements Part {
        /** Rejects missing MIME type or payload. */
        public InlineDataPart {
            Objects.requireNonNull(mimeType, "mimeType");
            Objects.requireNonNull(data, "data");
        }
    }

    /**
     * Remote URI media part ({@code fileData}).
     *
     * @author kongweiguang
     * @param mimeType optional MIME type
     * @param fileUri remote URI referencing external media
     */
    public record FileDataPart(String mimeType, String fileUri) implements Part {
        /** Rejects missing file URI. */
        public FileDataPart {
            Objects.requireNonNull(fileUri, "fileUri");
        }
    }

    /**
     * Model function invocation part ({@code functionCall}).
     *
     * @author kongweiguang
     * @param id optional call identifier
     * @param name invoked function name
     * @param args JSON object arguments
     * @param thoughtSignature optional opaque replay signature
     */
    public record FunctionCallPart(
            String id, String name, Map<String, Object> args, String thoughtSignature) implements Part {
        /** Rejects missing function name and defaults null arguments to an empty JSON object. */
        public FunctionCallPart {
            Objects.requireNonNull(name, "name");
            args = args == null ? JsonMaps.empty() : JsonMaps.copyObject(args);
        }
    }

    /**
     * User function result part ({@code functionResponse}).
     *
     * @author kongweiguang
     * @param id optional referenced call identifier
     * @param name invoked function name
     * @param response JSON object response payload
     */
    public record FunctionResponsePart(String id, String name, Map<String, Object> response) implements Part {
        /** Rejects missing function name and defaults null response to an empty JSON object. */
        public FunctionResponsePart {
            Objects.requireNonNull(name, "name");
            response = response == null ? JsonMaps.empty() : JsonMaps.copyObject(response);
        }
    }

    /**
     * Gemini {@code generationConfig} options controlling sampling, output shape, and thinking.
     *
     * @author kongweiguang
     * @param temperature optional sampling temperature
     * @param maxOutputTokens optional positive maximum output token limit
     * @param topP optional nucleus sampling probability
     * @param stopSequences optional immutable list of custom stop sequences
     * @param responseMimeType optional structured response MIME type
     * @param responseSchema optional JSON schema for structured output
     * @param thinkingConfig optional thinking configuration
     */
    public record GenerationConfig(
            Double temperature,
            Integer maxOutputTokens,
            Double topP,
            List<String> stopSequences,
            String responseMimeType,
            Map<String, Object> responseSchema,
            ThinkingConfig thinkingConfig) {
        /** Validates numeric bounds and freezes stop sequences defensively. */
        public GenerationConfig {
            stopSequences = stopSequences == null ? List.of() : List.copyOf(stopSequences);
            responseSchema = responseSchema == null ? null : JsonMaps.copyObject(responseSchema);
            if (temperature != null && (!Double.isFinite(temperature) || temperature < 0.0)) {
                throw JaException.invalidArgument(
                        "Gemini temperature must be finite and non-negative");
            }
            if (maxOutputTokens != null && maxOutputTokens <= 0) {
                throw JaException.invalidArgument("Gemini maxOutputTokens must be positive");
            }
            if (topP != null && (!Double.isFinite(topP) || topP < 0.0 || topP > 1.0)) {
                throw JaException.invalidArgument("Gemini topP must be within [0, 1]");
            }
        }
    }

    /**
     * Gemini {@code thinkingConfig} block inside {@link GenerationConfig}.
     *
     * @author kongweiguang
     * @param thinkingBudget optional thinking token budget ({@code -1} for dynamic, {@code 0} off,
     *     or a positive token limit)
     * @param includeThoughts optional flag controlling whether thoughts are streamed back
     */
    public record ThinkingConfig(Integer thinkingBudget, Boolean includeThoughts) {
        /** Rejects thinking budgets below Gemini's {@code -1} dynamic-budget sentinel. */
        public ThinkingConfig {
            if (thinkingBudget != null && thinkingBudget < -1) {
                throw JaException.invalidArgument("Gemini thinkingBudget cannot be less than -1");
            }
        }
    }
}
