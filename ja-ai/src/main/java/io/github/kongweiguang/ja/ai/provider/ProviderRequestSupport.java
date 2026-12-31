/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.provider;

import io.github.kongweiguang.ja.ai.http.ContextOverflowClassifier;
import io.github.kongweiguang.ja.ai.media.AttachmentPolicy;
import io.github.kongweiguang.ja.ai.media.BasicAttachmentValidator;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.CompatibilityProfile;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ModelRouteSupport;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonLocation;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Shared protocol mapping helpers with strict upstream type checks and explicit tool parse failures.
 *
 * <p>Public so protocol adapters in subpackages (such as {@code provider.google}) reuse identical
 * capability, anonymous-route, attachment, extra-body, and JSON validation rules.
 *
 * @author kongweiguang
 */
public final class ProviderRequestSupport {
    private static final ModelCapabilities PROTOCOL_CEILING = new ModelCapabilities(
            true,
            true,
            true,
            true,
            Set.of(
                    MediaModality.TEXT,
                    MediaModality.IMAGE,
                    MediaModality.PDF,
                    MediaModality.TEXT_DOCUMENT),
            AttachmentLimits.defaults().allowedMimeTypes(),
            AttachmentLimits.defaults());

    private static final Set<String> PROTECTED_PROTOCOL_FIELDS = Set.of(
            "model",
            "messages",
            "input",
            "tools",
            "tool_choice",
            "response_format",
            "stream");

    private static final Set<String> AUTH_HEADERS = Set.of(
            "authorization",
            "proxy-authorization",
            "cookie",
            "set-cookie",
            "x-api-key",
            "x-goog-api-key",
            "api-key",
            "x-auth-token",
            "auth-token");

    private static final Set<String> CREDENTIAL_QUERY_PARAMS = Set.of(
            "key",
            "api-key",
            "apikey",
            "access-token",
            "token");

    /** Prevents instantiation of this static support class. */
    private ProviderRequestSupport() {
    }

    /**
     * Returns the protocol implementation ceiling intersected with the route's model declaration.
     *
     * <p>Protocols may implement more than an individual endpoint or model supports, so effective
     * capabilities can only narrow the caller's declaration and never expand it.
     */
    public static ModelCapabilities effectiveCapabilities(ModelRef model) {
        if (model == null) {
            return ModelCapabilities.textOnly();
        }
        return PROTOCOL_CEILING.intersect(model.capabilities());
    }

    /**
     * Validates request-level capability constraints before credentials or HTTP attempts are touched.
     *
     * <p>Structured-output schemas and every user/tool attachment are checked against the effective
     * capability intersection. Tool results stay text-only in this phase, so attachments there are
     * rejected explicitly instead of being silently dropped by text projection.
     */
    public static void validateRequestConstraints(
            CompletionRequest request, ModelCapabilities capabilities, String providerApi) {
        validateAnonymousRoute(request);
        if (request.responseFormat() != null && !capabilities.nativeJsonSchema()) {
            throw JaException.invalidArgument(
                    "Model " + request.model().model()
                            + " does not support native JSON Schema response format");
        }
        for (Message message : request.messages()) {
            if (message instanceof UserMessage user) {
                validateAttachments(user.content(), capabilities, request);
            } else if (message instanceof ToolResultMessage result) {
                validateAttachments(result.content(), capabilities, request);
                rejectToolResultAttachments(result.content(), providerApi);
            }
        }
        // Direct provider calls bypass higher-level session validation, so every request must
        // enforce encoded-length, count, cumulative-byte, and AttachmentValidator checks before
        // credentials or any HTTP attempt are touched.
        new AttachmentPolicy(capabilities.attachmentLimits())
                .validate(request.messages(), capabilities);
    }

    /** Rejects tool-result attachments because tool results are projected as plain text. */
    public static void rejectToolResultAttachments(
            List<ContentBlock> content, String providerLabel) {
        for (ContentBlock block : content) {
            if (block instanceof AttachmentContent attachment) {
                throw JaException.unsupportedMedia(
                        providerLabel + " tool results support text content only;"
                                + " unsupported attachment modality " + attachment.modality()
                                + (attachment.mimeType() != null
                                        ? " with MIME type " + attachment.mimeType()
                                        : ""));
            }
        }
    }

    /** Rejects any attachment whose modality or MIME type is outside the effective capability set. */
    private static void validateAttachments(
            List<ContentBlock> blocks, ModelCapabilities capabilities, CompletionRequest request) {
        for (ContentBlock block : blocks) {
            if (!(block instanceof AttachmentContent attachment)) {
                continue;
            }
            if (attachment instanceof ImageContent image && image.isUrl()) {
                boolean mimeUnsupported = image.mimeType() != null
                        ? !capabilities.supportsMimeType(image.mimeType())
                        : capabilities.allowedMimeTypes().stream()
                                .noneMatch(BasicAttachmentValidator::isImageMimeType);
                if (!capabilities.supportsModality(MediaModality.IMAGE) || mimeUnsupported) {
                    throw JaException.unsupportedMedia(
                            "Model " + request.model().model()
                                    + " does not support attachment modality " + attachment.modality()
                                    + (image.mimeType() != null
                                            ? " with MIME type " + image.mimeType()
                                            : "")
                                    + " (supported modalities=" + capabilities.inputModalities()
                                    + ", allowed MIME types=" + capabilities.allowedMimeTypes() + ")");
                }
                continue;
            }
            if (!capabilities.supportsModality(attachment.modality())
                    || !capabilities.supportsMimeType(attachment.mimeType())) {
                throw JaException.unsupportedMedia(
                        "Model " + request.model().model()
                                + " does not support attachment modality " + attachment.modality()
                                + " with MIME type " + attachment.mimeType()
                                + " (supported modalities=" + capabilities.inputModalities()
                                + ", allowed MIME types=" + capabilities.allowedMimeTypes() + ")");
            }
        }
    }

    /** Returns a nullable string field or rejects an upstream type mismatch as C0200. */
    public static String string(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonString string) {
            return string.value();
        }
        throw wrongType(key, "string");
    }

    /**
     * Returns a textual field when present as a JSON string, ignoring non-string vendor values.
     *
     * <p>Error-event classification uses this helper so numeric gateway codes such as
     * {@code "code": 400} never mask an upstream overflow failure with a {@code PROTOCOL_ERROR}.
     */
    public static String optionalString(JsonObject object, String key) {
        JsonValue value = object.get(key);
        return value instanceof JsonString string ? string.value() : null;
    }

    /** Returns a boolean field with strict type validation, defaulting absent/null values to false. */
    public static boolean booleanValue(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return false;
        }
        if (value instanceof JsonBoolean jsonBoolean) {
            return jsonBoolean.value();
        }
        throw wrongType(key, "boolean");
    }

    /** Returns whether a JSON object field is present and not JSON null. */
    public static boolean present(JsonObject object, String key) {
        JsonValue value = object.get(key);
        return value != null && !(value instanceof JsonNull);
    }

    /** Returns a long field when present and non-null, otherwise keeping {@code fallback}. */
    public static long longOrDefault(JsonObject object, String key, long fallback) {
        return present(object, key) ? longValue(object, key) : fallback;
    }

    /** Builds a normalized {@link Usage}, defaulting missing total tokens to input plus output. */
    public static Usage finalizeUsage(
            long inputTokens,
            long outputTokens,
            long cacheReadTokens,
            long cacheWriteTokens,
            long reasoningTokens,
            long totalTokens) {
        long total = totalTokens != 0L
                ? totalTokens
                : (inputTokens != 0L || outputTokens != 0L)
                        ? Math.addExact(inputTokens, outputTokens)
                        : 0L;
        return new Usage(
                inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens, reasoningTokens, total);
    }

    /** Promotes a plain STOP reason to TOOL_USE when the stream produced at least one tool call. */
    public static StopReason finalStopReason(StopReason stopReason, boolean hasToolCalls) {
        return stopReason == StopReason.STOP && hasToolCalls ? StopReason.TOOL_USE : stopReason;
    }

    /** Returns a nullable object field or rejects an upstream type mismatch. */
    public static JsonObject object(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonObject nested) {
            return nested;
        }
        throw wrongType(key, "object");
    }

    /** Returns a nullable array field or rejects an upstream type mismatch. */
    public static JsonArray array(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonArray array) {
            return array;
        }
        throw wrongType(key, "array");
    }

    /** Returns a long field, defaulting absent and JSON null values to zero. */
    public static long longValue(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return 0L;
        }
        if (value instanceof JsonNumber number) {
            try {
                return number.value().longValueExact();
            } catch (ArithmeticException error) {
                throw new JaException(
                        io.github.kongweiguang.ja.ai.error.JaErrorCode.PROTOCOL_ERROR,
                        false,
                        null,
                        null,
                        "Upstream field '" + key + "' is not an exact long",
                        error);
            }
        }
        throw wrongType(key, "number");
    }

    /** Returns an array element as an object with strict type checking. */
    public static JsonObject objectAt(JsonArray array, int index) {
        JsonValue value = array.get(index);
        if (value instanceof JsonObject object) {
            return object;
        }
        throw wrongType("[" + index + "]", "object");
    }

    /**
     * Concatenates visible text blocks for providers accepting plain string content.
     *
     * <p>Attachment blocks are never silently filtered: any attachment reaching this text-only
     * projection path fails with {@code UNSUPPORTED_MEDIA} so callers cannot mistake an omitted
     * image or document for a complete prompt.
     */
    public static String text(List<ContentBlock> content) {
        StringBuilder text = new StringBuilder();
        for (ContentBlock block : content) {
            if (block instanceof TextContent textContent) {
                text.append(textContent.text());
            } else if (block instanceof AttachmentContent attachment) {
                throw JaException.unsupportedMedia(
                        "Attachment content cannot be projected to plain text: modality="
                                + attachment.modality()
                                + (attachment.mimeType() != null
                                        ? ", mimeType=" + attachment.mimeType()
                                        : ""));
            }
        }
        return text.toString();
    }

    /** Decodes a text document payload strictly as UTF-8 without echoing body data in failures. */
    public static String decodeTextDocument(DocumentContent document) {
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(document.base64Data());
        } catch (IllegalArgumentException error) {
            throw JaException.invalidAttachment(
                    "Text document payload is not valid base64: " + document.fileName(), error);
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(decoded))
                    .toString();
        } catch (CharacterCodingException error) {
            throw JaException.invalidAttachment(
                    "Text document is not valid UTF-8: " + document.fileName(), error);
        }
    }

    /** Wraps decoded text with an unambiguous document boundary and escaped display metadata. */
    public static String delimitedDocument(DocumentContent document) {
        return "<document filename=\"" + escapeDocumentAttribute(document.fileName())
                + "\" mime=\"" + escapeDocumentAttribute(document.mimeType()) + "\">\n"
                + decodeTextDocument(document) + "\n</document>";
    }

    /** Escapes delimiter-sensitive attribute characters while keeping ordinary names unchanged. */
    private static String escapeDocumentAttribute(String value) {
        StringBuilder escaped = new StringBuilder(value.length());
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            switch (character) {
                case '&' -> escaped.append("&amp;");
                case '"' -> escaped.append("&quot;");
                case '<' -> escaped.append("&lt;");
                case '>' -> escaped.append("&gt;");
                default -> escaped.append(character);
            }
        }
        return escaped.toString();
    }

    /** Renders base system content and non-null named sections in insertion order. */
    public static String renderSystem(SystemMessage message) {
        StringBuilder rendered = new StringBuilder(message.content());
        message.sections().forEach((name, section) -> {
            if (section != null) {
                if (!rendered.isEmpty()) {
                    rendered.append("\n\n");
                }
                rendered.append(section);
            }
        });
        return rendered.toString();
    }

    /** Returns the request's effective prompt caching policy, never null. */
    public static PromptCachePolicy cachePolicy(CompletionRequest request) {
        PromptCachePolicy policy = request.cachePolicy();
        return policy == null ? PromptCachePolicy.off() : policy;
    }

    /** Maps normalized reasoning effort to a thinking token budget shared by Anthropic and Gemini. */
    public static int thinkingBudget(ThinkingLevel level) {
        return switch (level) {
            case OFF -> 0;
            case MINIMAL -> 1_024;
            case LOW -> 2_048;
            case MEDIUM -> 4_096;
            case HIGH -> 8_192;
            default -> throw JaException.invalidArgument("Unsupported thinking level: " + level);
        };
    }

    /**
     * Enforces the authentication-free contract for anonymous routes across headers and endpoint
     * query parameters without echoing caller-supplied secret values.
     */
    public static void validateAnonymousRoute(CompletionRequest request) {
        ModelRef model = request.model();
        if (!model.isAnonymous()) {
            return;
        }
        rejectAuthHeaders(model.compatibility().extraHeaders());
        rejectAuthHeaders(request.headers());
        String rawQuery = model.endpoint().getRawQuery();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return;
        }
        for (String param : rawQuery.split("&", -1)) {
            if (param.isEmpty()) {
                continue;
            }
            int equalsIndex = param.indexOf('=');
            String rawName = equalsIndex < 0 ? param : param.substring(0, equalsIndex);
            String decodedName = ModelRouteSupport.percentDecodeOnce(rawName)
                    .toLowerCase(Locale.ROOT);
            if (isCredentialQueryParam(decodedName)) {
                throw JaException.invalidArgument(
                        "Anonymous model route must not include credential query parameter: "
                                + decodedName);
            }
        }
    }

    /** Rejects any credential-bearing header name on an anonymous route regardless of letter case. */
    private static void rejectAuthHeaders(Map<String, String> headers) {
        for (String name : headers.keySet()) {
            if (isCredentialHeader(name)) {
                throw JaException.invalidArgument(
                        "Anonymous model route must not send authentication header: "
                                + name.toLowerCase(Locale.ROOT));
            }
        }
    }

    /** Returns whether a header name matches explicit auth headers or the shared secret-key predicate. */
    private static boolean isCredentialHeader(String name) {
        if (name == null) {
            return false;
        }
        return AUTH_HEADERS.contains(normalizeCredentialName(name))
                || SensitiveDataSanitizer.isSensitiveKeyName(name);
    }

    /**
     * Returns whether a decoded query parameter name carries a credential on an anonymous route,
     * aligning query classification with header classification and {@link SensitiveDataSanitizer}.
     */
    private static boolean isCredentialQueryParam(String name) {
        if (name == null) {
            return false;
        }
        String normalized = normalizeCredentialName(name);
        return CREDENTIAL_QUERY_PARAMS.contains(normalized)
                || AUTH_HEADERS.contains(normalized)
                || SensitiveDataSanitizer.isSensitiveKeyName(name);
    }

    /** Normalizes header and query names so hyphen and underscore variants classify identically. */
    private static String normalizeCredentialName(String name) {
        return name.toLowerCase(Locale.ROOT).replace('_', '-');
    }

    /**
     * Merges protocol, compatibility, and per-request headers in ascending override order after
     * enforcing anonymous route authentication rules.
     */
    public static Map<String, String> assembleHeaders(
            CompletionRequest request, Map<String, String> protocolHeaders) {
        validateAnonymousRoute(request);
        Map<String, String> headers = new LinkedHashMap<>();
        if (protocolHeaders != null) {
            headers.putAll(protocolHeaders);
        }
        headers.putAll(request.model().compatibility().extraHeaders());
        headers.putAll(request.headers());
        return headers;
    }

    /** Builds standard JSON SSE protocol headers with optional authentication. */
    public static Map<String, String> sseHeaders(
            CompletionRequest request, String credential, String authHeader, String authPrefix) {
        Map<String, String> headers = new LinkedHashMap<>();
        if (!request.model().isAnonymous() && credential != null && !credential.isBlank()) {
            headers.put(authHeader, authPrefix + credential);
        }
        headers.put("Content-Type", "application/json");
        headers.put("Accept", "text/event-stream");
        return headers;
    }

    /**
     * Merges vendor body extensions last while protecting framework-owned protocol fields.
     *
     * <p>Allowing extensions to overwrite core fields could bypass structured-output contracts,
     * attachment validation, or stream assembly, so protected top-level and nested format fields
     * fail before any HTTP request is built. Unrelated parameters such as {@code seed} or
     * {@code top_p} continue to merge normally.
     */
    public static void applyExtraBody(
            JsonObject.Builder builder,
            CompatibilityProfile compatibility,
            JsonCodec codec) {
        applyExtraBody(builder, compatibility, codec, Set.of());
    }

    /**
     * Merges vendor body extensions last while protecting both shared and protocol-specific fields.
     */
    public static void applyExtraBody(
            JsonObject.Builder builder,
            CompatibilityProfile compatibility,
            JsonCodec codec,
            Set<String> extraProtectedFields) {
        if (compatibility.extraBodyParams().isEmpty()) {
            return;
        }
        JsonObject current = builder.build();
        compatibility.extraBodyParams().forEach((key, value) -> {
            if (PROTECTED_PROTOCOL_FIELDS.contains(key) || extraProtectedFields.contains(key)) {
                throw protectedBodyConflict(key);
            }
            JsonValue converted = jsonValue(value, codec);
            if ("text".equals(key)
                    && (containsFormat(converted) || hasNestedField(current, "text", "format"))) {
                throw protectedBodyConflict("text.format");
            }
            if ("output_config".equals(key)
                    && (containsFormat(converted)
                            || hasNestedField(current, "output_config", "format"))) {
                throw protectedBodyConflict("output_config.format");
            }
            builder.put(key, converted);
        });
    }

    /** Builds the stable client error for a compatibility extension attempting a protected overwrite. */
    private static JaException protectedBodyConflict(String field) {
        return JaException.invalidArgument(
                "Compatibility extraBody conflicts with protected protocol field: " + field);
    }

    /** Returns whether an extension value carries a nested protected format field. */
    private static boolean containsFormat(JsonValue value) {
        return value instanceof JsonObject object && object.containsKey("format");
    }

    /** Returns whether the framework already populated a nested protected field. */
    private static boolean hasNestedField(JsonObject object, String parent, String child) {
        JsonValue value = object.get(parent);
        return value instanceof JsonObject nested && nested.containsKey(child);
    }

    /** Converts an extension value through the codec SPI while preserving domain JSON values. */
    public static JsonValue jsonValue(Object value, JsonCodec codec) {
        if (value == null) {
            return JsonNull.INSTANCE;
        }
        if (value instanceof JsonValue jsonValue) {
            return jsonValue;
        }
        return codec.deserialize(codec.serialize(value), JsonValue.class);
    }

    /**
     * Parses complete tool arguments or returns a safe invalid-call diagnostic without raw JSON text.
     *
     * <p>Raw arguments may contain credentials, so failures only retain an error category, a parser
     * location when available, and the raw character length. Partial JSON is never returned as a valid
     * object, preventing accidental tool execution.
     */
    public static ToolCall parseToolCall(String id, String name, String rawArguments, JsonCodec codec) {
        String raw = rawArguments == null ? "" : rawArguments;
        try {
            return ToolCall.of(id, name, parseToolArguments(raw, codec));
        } catch (JaException error) {
            return ToolCall.invalid(id, name, malformedArgumentsMessage(error, raw.length()));
        }
    }

    /**
     * Parses one raw tool-argument object through the strict object boundary.
     *
     * <p>Provider assembly must never canonicalize or re-serialize raw arguments through the
     * lenient mapper first, because duplicate keys and trailing tokens would be silently erased.
     */
    public static JsonObject parseToolArguments(String rawArguments, JsonCodec codec) {
        String raw = rawArguments == null ? "" : rawArguments;
        return codec.parseStrictObject(raw);
    }

    /** Builds a safe malformed-JSON summary from parser location metadata without echoing input text. */
    private static String malformedArgumentsMessage(JaException error, int rawLength) {
        JsonLocation location = jacksonLocation(error);
        if (location != null) {
            return "Malformed JSON object at line " + location.getLineNr()
                    + ", column " + location.getColumnNr()
                    + " (raw length=" + rawLength + ")";
        }
        return "Malformed JSON object (raw length=" + rawLength + ")";
    }

    /** Extracts Jackson source coordinates when the configured codec retained the original parse cause. */
    private static JsonLocation jacksonLocation(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof JacksonException jackson && jackson.getLocation() != null) {
                return jackson.getLocation();
            }
            current = current.getCause() == current ? null : current.getCause();
        }
        return null;
    }

    /** Classifies an upstream error as context overflow when matched, or a non-retryable provider error. */
    public static JaException classifyOverflowOrProviderError(
            String code, String typeOrStatus, String rawMessage, String diagnostic) {
        return ContextOverflowClassifier.classify(null, code, typeOrStatus, rawMessage, null)
                .map(classified -> JaException.of(
                        classified.errorCode(), false, null, null, diagnostic, null))
                .orElseGet(() -> JaException.providerError(diagnostic, false, null, null));
    }

    /** Creates a consistent third-party protocol error for an upstream field type mismatch. */
    public static JaException wrongType(String key, String expected) {
        return JaException.protocolError("Upstream field '" + key + "' must be " + expected);
    }
}
