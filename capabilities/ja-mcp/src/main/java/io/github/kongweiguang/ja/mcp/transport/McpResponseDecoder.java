/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.spi.HttpResponseSpec;
import io.github.kongweiguang.ja.mcp.McpCallResult;
import io.github.kongweiguang.ja.mcp.McpPromptDescriptor;
import io.github.kongweiguang.ja.mcp.McpPromptResult;
import io.github.kongweiguang.ja.mcp.McpResourceContent;
import io.github.kongweiguang.ja.mcp.McpResourceDescriptor;
import io.github.kongweiguang.ja.mcp.McpToolAnnotations;
import io.github.kongweiguang.ja.mcp.McpToolDescriptor;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Decodes MCP JSON-RPC envelopes and content without exposing Jackson or OkHttp types.
 *
 * @author kongweiguang
 */
final class McpResponseDecoder {
    static final String TOOLS_LIST_CHANGED_METHOD = "notifications/tools/list_changed";
    private static final int MAX_ERROR_DIAGNOSTIC_CHARS = McpTransportSupport.MAX_ERROR_CHARS;

    private final JsonCodec codec;

    /** Creates a decoder using the same codec as the request writer. */
    McpResponseDecoder(JsonCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Decodes one buffered JSON or SSE response and selects the response matching the request id. */
    Map<String, Object> decode(HttpResponseSpec response, long requestId) {
        Objects.requireNonNull(response, "response");
        String contentType = response.header("Content-Type");
        String mimeType = mimeType(contentType);
        if ("text/event-stream".equals(mimeType)
                || contentType == null && looksLikeSse(response.body())) {
            return decodeSse(response.body(), requestId);
        }
        if (contentType == null
                || "application/json".equals(mimeType)
                || mimeType != null && mimeType.endsWith("+json")) {
            return decodeJson(response.body(), requestId);
        }
        throw McpTransportException.maybeSent(
                JaException.protocolError("Unsupported MCP response Content-Type: " + contentType));
    }

    /** Extracts an object result or rejects a malformed successful JSON-RPC response. */
    Map<String, Object> resultObject(Map<String, Object> response, String method) {
        Object result = response.get("result");
        if (!(result instanceof Map<?, ?> object)) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP " + method + " response is missing an object result"));
        }
        return asObject(object);
    }

    /** Reads an optional string while distinguishing an absent value from a wrong JSON type. */
    String optionalString(Map<String, Object> object, String field) {
        Object value = object.get(field);
        if (value == null) {
            return null;
        }
        if (value instanceof String string) {
            return string;
        }
        throw JaException.protocolError("MCP field '" + field + "' must be a string");
    }

    /** Converts one advertised tool into the domain descriptor, including optional annotations. */
    McpToolDescriptor toolDescriptor(Object value) {
        if (!(value instanceof Map<?, ?> rawObject)) {
            throw JaException.protocolError("MCP tools/list contains a non-object tool");
        }
        Map<String, Object> object = asObject(rawObject);
        String name = requiredString(object, "name");
        if (name.isBlank()) {
            throw JaException.protocolError("MCP tools/list contains a blank tool name");
        }
        String description = optionalString(object, "description");
        Object schema = object.get("inputSchema");
        if (!(schema instanceof Map<?, ?> inputSchema)) {
            throw JaException.protocolError("MCP tool '" + name + "' is missing an object inputSchema");
        }
        McpToolAnnotations annotations = toolAnnotations(object.get("annotations"), name);
        return new McpToolDescriptor(name, description, asObject(inputSchema), annotations);
    }

    /**
     * Decodes optional standard MCP tool annotations while ignoring unknown extension keys and
     * rejecting non-object payloads or wrong-typed standard fields.
     */
    private McpToolAnnotations toolAnnotations(Object value, String toolName) {
        if (value == null) {
            return McpToolAnnotations.empty();
        }
        if (!(value instanceof Map<?, ?> rawAnnotations)) {
            throw JaException.protocolError(
                    "MCP tool '" + toolName + "' annotations must be an object");
        }
        Map<String, Object> annotations = asObject(rawAnnotations);
        String title = optionalString(annotations, "title");
        Boolean readOnlyHint = optionalHintBoolean(annotations, "readOnlyHint").orElse(null);
        Boolean destructiveHint = optionalHintBoolean(annotations, "destructiveHint").orElse(null);
        Boolean idempotentHint = optionalHintBoolean(annotations, "idempotentHint").orElse(null);
        Boolean openWorldHint = optionalHintBoolean(annotations, "openWorldHint").orElse(null);
        McpToolAnnotations decoded = new McpToolAnnotations(
                title, readOnlyHint, destructiveHint, idempotentHint, openWorldHint);
        return decoded.isEmpty() ? McpToolAnnotations.empty() : decoded;
    }

    /**
     * Converts a tools/call result into model content and bounded metadata without retaining raw payloads.
     *
     * <p>The original MCP result object may contain Base64 image or embedded resource bodies; projecting
     * it immediately prevents those bodies from flowing into ToolResult details, SSE frames, or logs.
     */
    McpCallResult callResult(Map<String, Object> result, String serverId, String toolName) {
        List<ContentBlock> content = new ArrayList<>();
        Object contentValue = result.get("content");
        if (contentValue != null) {
            if (!(contentValue instanceof List<?> array)) {
                throw JaException.protocolError("MCP tools/call content must be an array");
            }
            for (Object block : array) {
                content.add(contentBlock(block));
            }
        }
        if (content.isEmpty() && result.containsKey("structuredContent")) {
            Object structured = result.get("structuredContent");
            if (structured != null) {
                content.add(TextContent.of(codec.toJson(structured)));
            }
        }
        boolean isError = optionalBoolean(result, "isError");
        Map<String, Object> metadata = McpCallResult.safeDetails(serverId, toolName, isError, content);
        return new McpCallResult(content, isError, metadata);
    }

    /** Converts one advertised resource into the domain descriptor. */
    McpResourceDescriptor resourceDescriptor(Object value) {
        if (!(value instanceof Map<?, ?> rawObject)) {
            throw JaException.protocolError("MCP resources/list contains a non-object resource");
        }
        Map<String, Object> object = asObject(rawObject);
        String uri = requiredString(object, "uri");
        if (uri.isBlank()) {
            throw JaException.protocolError("MCP resources/list contains a blank resource uri");
        }
        String name = optionalString(object, "name");
        String description = optionalString(object, "description");
        String mimeType = optionalString(object, "mimeType");
        return new McpResourceDescriptor(uri, name, description, mimeType);
    }

    /** Extracts the primary resource entry returned by {@code resources/read}. */
    McpResourceContent resourceContent(Map<String, Object> result, String requestedUri) {
        Object value = result.get("contents");
        if (!(value instanceof List<?> array) || array.isEmpty()) {
            throw JaException.protocolError("MCP resources/read result is missing a non-empty contents array");
        }
        Object first = array.getFirst();
        if (!(first instanceof Map<?, ?> rawItem)) {
            throw JaException.protocolError("MCP resources/read content entry must be an object");
        }
        Map<String, Object> item = asObject(rawItem);
        String uri = optionalString(item, "uri");
        if (uri == null || uri.isBlank()) {
            uri = requestedUri;
        }
        String mimeType = optionalString(item, "mimeType");
        String text = optionalString(item, "text");
        String blob = optionalString(item, "blob");
        if (text == null && blob == null) {
            throw JaException.protocolError("MCP resource content contains neither text nor blob");
        }
        return new McpResourceContent(uri, mimeType, text, blob);
    }

    /** Converts one advertised prompt into the domain descriptor. */
    McpPromptDescriptor promptDescriptor(Object value) {
        if (!(value instanceof Map<?, ?> rawObject)) {
            throw JaException.protocolError("MCP prompts/list contains a non-object prompt");
        }
        Map<String, Object> object = asObject(rawObject);
        String name = requiredString(object, "name");
        if (name.isBlank()) {
            throw JaException.protocolError("MCP prompts/list contains a blank prompt name");
        }
        String description = optionalString(object, "description");
        List<McpPromptDescriptor.Argument> arguments = new ArrayList<>();
        Object argsValue = object.get("arguments");
        if (argsValue != null) {
            if (!(argsValue instanceof List<?> array)) {
                throw JaException.protocolError("MCP prompt arguments must be an array");
            }
            for (Object item : array) {
                if (!(item instanceof Map<?, ?> rawArgObject)) {
                    throw JaException.protocolError("MCP prompt argument must be an object");
                }
                Map<String, Object> argObject = asObject(rawArgObject);
                String argName = requiredString(argObject, "name");
                String argDesc = optionalString(argObject, "description");
                boolean required = optionalBoolean(argObject, "required");
                arguments.add(new McpPromptDescriptor.Argument(argName, argDesc, required));
            }
        }
        return new McpPromptDescriptor(name, description, arguments);
    }

    /** Converts a {@code prompts/get} result into immutable role-annotated prompt messages. */
    McpPromptResult promptResult(Map<String, Object> result) {
        String description = optionalString(result, "description");
        Object messagesValue = result.get("messages");
        if (!(messagesValue instanceof List<?> array)) {
            throw JaException.protocolError("MCP prompts/get result is missing a messages array");
        }
        List<McpPromptResult.PromptMessage> messages = new ArrayList<>(array.size());
        for (Object item : array) {
            if (!(item instanceof Map<?, ?> rawMessageObject)) {
                throw JaException.protocolError("MCP prompts/get message must be an object");
            }
            Map<String, Object> messageObject = asObject(rawMessageObject);
            String role = requiredString(messageObject, "role");
            Object contentValue = messageObject.get("content");
            List<ContentBlock> blocks = new ArrayList<>();
            if (contentValue instanceof List<?> contentArray) {
                for (Object block : contentArray) {
                    blocks.add(contentBlock(block));
                }
            } else if (contentValue instanceof Map<?, ?> singleBlock) {
                blocks.add(contentBlock(singleBlock));
            } else {
                throw JaException.protocolError("MCP prompts/get message content must be an object or array");
            }
            messages.add(new McpPromptResult.PromptMessage(role, blocks));
        }
        return new McpPromptResult(description, messages);
    }

    /**
     * Scans a buffered SSE response body for {@code notifications/tools/list_changed} events.
     *
     * <p>Used when an injected {@link io.github.kongweiguang.ja.ai.spi.HttpTransport}
     * buffers SSE responses rather than streaming them through {@link OkHttpStreamableTransport}.
     */
    int countToolsListChanged(HttpResponseSpec response) {
        if (response == null) {
            return 0;
        }
        String contentType = response.header("Content-Type");
        String mimeType = mimeType(contentType);
        String body = response.body();
        if (body == null || body.isBlank()) {
            return 0;
        }
        if (!"text/event-stream".equals(mimeType)
                && !(contentType == null && looksLikeSse(body))) {
            return 0;
        }
        int count = 0;
        for (McpSseParser.Event event : McpSseParser.parseAll(body)) {
            if (isToolsListChangedEvent(event.data(), event.eventType())) {
                count++;
            }
        }
        return count;
    }

    /** Returns whether one parsed SSE message event carries {@code notifications/tools/list_changed}. */
    boolean isToolsListChangedEvent(String data, String eventType) {
        if (!eventType.isEmpty() && !"message".equals(eventType)) {
            return false;
        }
        if (data == null || data.isBlank()) {
            return false;
        }
        return containsToolsListChanged(codec.parse(data));
    }

    /** Recognizes {@code notifications/tools/list_changed} in a single object or JSON-RPC batch. */
    static boolean containsToolsListChanged(Object payload) {
        if (payload instanceof List<?> array) {
            for (Object item : array) {
                if (containsToolsListChanged(item)) {
                    return true;
                }
            }
            return false;
        }
        if (!(payload instanceof Map<?, ?> object)) {
            return false;
        }
        if (object.get("id") != null) {
            return false;
        }
        return object.get("method") instanceof String method
                && TOOLS_LIST_CHANGED_METHOD.equals(method);
    }

    /** Returns a MIME type without parameters, normalized for case-insensitive comparison. */
    private static String mimeType(String contentType) {
        if (contentType == null) {
            return null;
        }
        int separator = contentType.indexOf(';');
        return (separator < 0 ? contentType : contentType.substring(0, separator))
                .trim()
                .toLowerCase(Locale.ROOT);
    }

    /** Recognizes an SSE body when a permissive server omits its Content-Type header. */
    private static boolean looksLikeSse(String body) {
        String trimmed = body == null ? "" : body.stripLeading();
        return trimmed.startsWith("data:") || trimmed.startsWith("event:") || trimmed.startsWith(":");
    }

    /** Parses a JSON response or a top-level JSON-RPC batch response. */
    private Map<String, Object> decodeJson(String body, long requestId) {
        if (body == null || body.isBlank()) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP server returned an empty response for request " + requestId));
        }
        Object payload = parsePayload(body);
        Map<String, Object> response = matchingResponse(payload, requestId);
        if (response == null) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP response did not contain request id " + requestId));
        }
        return response;
    }

    /** Parses SSE data lines according to the event-stream line and multiline-data rules. */
    private Map<String, Object> decodeSse(String body, long requestId) {
        final List<McpSseParser.Event> events;
        try {
            events = McpSseParser.parseAll(body);
        } catch (JaException error) {
            throw McpTransportException.maybeSent(error);
        }
        for (McpSseParser.Event event : events) {
            if (!event.eventType().isEmpty() && !"message".equals(event.eventType())) {
                continue;
            }
            if (event.data().isBlank()) {
                continue;
            }
            Map<String, Object> response = matchingResponse(parsePayload(event.data()), requestId);
            if (response != null) {
                return response;
            }
        }
        throw McpTransportException.maybeSent(
                JaException.protocolError("MCP SSE stream ended without a response for request " + requestId));
    }

    /** Parses JSON while marking post-send decode failures as ambiguous transport outcomes. */
    private Object parsePayload(String body) {
        try {
            return codec.parse(body);
        } catch (McpTransportException error) {
            throw error;
        } catch (JaException error) {
            throw McpTransportException.maybeSent(error);
        } catch (RuntimeException error) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("Malformed MCP JSON response", error));
        }
    }

    /** Finds a correlated response in a single object or batch, ignoring unrelated stream messages. */
    private Map<String, Object> matchingResponse(Object payload, long requestId) {
        if (payload instanceof List<?> array) {
            for (Object item : array) {
                Map<String, Object> matched = matchingResponseOrNull(item, requestId);
                if (matched != null) {
                    return matched;
                }
            }
            return null;
        }
        return matchingResponseOrNull(payload, requestId);
    }

    /** Returns a matching response, maps its JSON-RPC error, or returns null for unrelated messages. */
    private Map<String, Object> matchingResponseOrNull(Object payload, long requestId) {
        if (!(payload instanceof Map<?, ?> rawObject)) {
            return null;
        }
        Map<String, Object> object = asObject(rawObject);
        boolean hasResult = object.containsKey("result");
        boolean hasError = object.containsKey("error");
        Object id = object.get("id");
        boolean correlated = idMatches(id, requestId);
        if (!hasResult && !hasError) {
            return correlated ? decodeEnvelope(object, requestId, false) : null;
        }
        // HTTP/SSE parse errors are allowed to use the JSON-RPC null id; stdio never uses this path.
        boolean nullErrorId = hasError && id == null;
        if (!correlated && !nullErrorId) {
            return null;
        }
        return decodeEnvelope(object, requestId, nullErrorId);
    }

    /**
     * Validates one stdio response envelope and maps its JSON-RPC error without losing dispatch state.
     *
     * <p>Unlike HTTP/SSE stream selection, this entry point is strict: every response must have an
     * exact correlated id, including error responses. Validation is shared with HTTP through the
     * private overload below so the two transports cannot drift on envelope or error rules.
     */
    Map<String, Object> decodeEnvelope(Map<String, Object> envelope, long requestId) {
        return decodeEnvelope(envelope, requestId, false);
    }

    /** Applies common envelope rules, with the HTTP-only null-id parse-error exception explicit. */
    private Map<String, Object> decodeEnvelope(
            Map<String, Object> envelope, long requestId, boolean allowNullErrorId) {
        if (envelope == null) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP response envelope is null"));
        }
        if (!(envelope.get("jsonrpc") instanceof String version) || !"2.0".equals(version)) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP response is not a JSON-RPC 2.0 message"));
        }
        boolean hasResult = envelope.containsKey("result");
        boolean hasError = envelope.containsKey("error");
        if (hasResult && hasError) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP JSON-RPC response contains both result and error"));
        }
        if (!hasResult && !hasError) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP JSON-RPC response contains neither result nor error"));
        }
        Object id = envelope.get("id");
        boolean nullErrorId = hasError && id == null;
        if (!idMatches(id, requestId) && !(allowNullErrorId && nullErrorId)) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP response id does not match request " + requestId));
        }
        if (hasError) {
            throw jsonRpcError(envelope.get("error"));
        }
        return envelope;
    }

    /** Compares numeric ids and their canonical string representation without losing precision. */
    static boolean idMatches(Object id, long requestId) {
        if (id instanceof Number number) {
            try {
                return JsonMaps.toBigDecimal(number).compareTo(BigDecimal.valueOf(requestId)) == 0;
            } catch (JaException error) {
                return false;
            }
        }
        return id instanceof String string && string.equals(Long.toString(requestId));
    }

    /**
     * Maps a structured JSON-RPC error to a response-received failure with explicit rejection certainty.
     *
     * <p>Protocol rejection codes are known not to have executed the requested method. Internal,
     * server, and unknown codes remain ambiguous because the server may have performed side effects
     * before reporting the error. Malformed error objects remain post-send decode failures.
     */
    McpTransportException jsonRpcError(Object value) {
        if (!(value instanceof Map<?, ?> rawError)) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP JSON-RPC error is not an object"));
        }
        Map<String, Object> error = asObject(rawError);
        Object codeValue = error.get("code");
        if (!(codeValue instanceof Number number)) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP JSON-RPC error is missing a numeric code"));
        }
        final int code;
        try {
            code = JsonMaps.toBigDecimal(number).intValueExact();
        } catch (ArithmeticException | JaException exception) {
            throw McpTransportException.maybeSent(
                    JaException.protocolError("MCP JSON-RPC error code is not an exact integer", exception));
        }
        final String rawMessage;
        try {
            rawMessage = requiredString(error, "message");
        } catch (JaException exception) {
            throw McpTransportException.maybeSent(exception);
        }
        String message = SensitiveDataSanitizer.sanitizeDiagnostic(
                rawMessage, MAX_ERROR_DIAGNOSTIC_CHARS);
        StringBuilder diagnostic = new StringBuilder("MCP JSON-RPC error ")
                .append(code)
                .append(": ")
                .append(message);
        Object data = error.get("data");
        if (data != null) {
            String rendered = SensitiveDataSanitizer.sanitizeDiagnostic(
                    codec.toJson(data), MAX_ERROR_DIAGNOSTIC_CHARS);
            diagnostic.append("; data=").append(rendered);
        }
        boolean definitiveRejection = switch (code) {
            case -32700, -32600, -32601, -32602 -> true;
            default -> false;
        };
        return McpTransportException.responseReceived(
                JaException.of(
                        JaErrorCode.PROTOCOL_ERROR, false, null, null, diagnostic.toString(), null),
                definitiveRejection);
    }

    /** Converts one MCP content block, using text placeholders for types the shared AI union cannot represent. */
    private ContentBlock contentBlock(Object value) {
        if (!(value instanceof Map<?, ?> rawBlock)) {
            throw JaException.protocolError("MCP content block must be an object");
        }
        Map<String, Object> block = asObject(rawBlock);
        String type = requiredString(block, "type");
        return switch (type) {
            case "text" -> TextContent.of(requiredString(block, "text"));
            case "image" -> new ImageContent(
                    requiredString(block, "data"), requiredString(block, "mimeType"));
            case "audio" -> TextContent.of("[audio " + optionalString(block, "mimeType") + " omitted]");
            case "resource_link" -> resourceLink(block);
            case "resource" -> embeddedResource(block);
            default -> TextContent.of("[unsupported MCP content " + type + "]");
        };
    }

    /** Renders a resource link as model-readable text because the shared content union has no link variant. */
    private ContentBlock resourceLink(Map<String, Object> block) {
        String uri = requiredString(block, "uri");
        String name = optionalString(block, "name");
        return TextContent.of((name == null || name.isBlank() ? uri : name) + ": " + uri);
    }

    /** Converts embedded text and image resources and safely describes unsupported binary resources. */
    private ContentBlock embeddedResource(Map<String, Object> block) {
        Object value = block.get("resource");
        if (!(value instanceof Map<?, ?> rawResource)) {
            throw JaException.protocolError("MCP embedded resource is missing its resource object");
        }
        Map<String, Object> resource = asObject(rawResource);
        String uri = optionalString(resource, "uri");
        String mimeType = optionalString(resource, "mimeType");
        Object text = resource.get("text");
        if (text instanceof String string) {
            return TextContent.of(string);
        }
        Object blob = resource.get("blob");
        if (blob instanceof String string) {
            if (mimeType != null && mimeType.toLowerCase(Locale.ROOT).startsWith("image/")) {
                return new ImageContent(string, mimeType);
            }
            return TextContent.of("[binary resource " + uri + " (" + mimeType + ") omitted]");
        }
        throw JaException.protocolError("MCP embedded resource contains neither text nor blob");
    }

    /** Reads a required string and reports malformed upstream data as a protocol failure. */
    private static String requiredString(Map<String, Object> object, String field) {
        Object value = object.get(field);
        if (!(value instanceof String string)) {
            throw JaException.protocolError("MCP field '" + field + "' must be a string");
        }
        return string;
    }

    /** Reads an optional boolean with a false default as required by MCP CallToolResult. */
    private static boolean optionalBoolean(Map<String, Object> object, String field) {
        return optionalHintBoolean(object, field).orElse(false);
    }

    /**
     * Reads an optional tri-state boolean hint while preserving absent/null distinct from
     * {@code false} and rejecting non-boolean JSON values.
     */
    private static Optional<Boolean> optionalHintBoolean(Map<String, Object> object, String field) {
        Object value = object.get(field);
        if (value == null) {
            return Optional.empty();
        }
        if (value instanceof Boolean bool) {
            return Optional.of(bool);
        }
        throw JaException.protocolError("MCP field '" + field + "' must be a boolean");
    }

    /** Casts a parsed JSON object map to {@code Map<String, Object>} at a single boundary. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> asObject(Map<?, ?> map) {
        return (Map<String, Object>) map;
    }
}
