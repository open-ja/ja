/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.mcp.McpCallResult;
import io.github.kongweiguang.ja.mcp.McpPromptDescriptor;
import io.github.kongweiguang.ja.mcp.McpPromptResult;
import io.github.kongweiguang.ja.mcp.McpResourceContent;
import io.github.kongweiguang.ja.mcp.McpResourceDescriptor;
import io.github.kongweiguang.ja.mcp.McpServerConfig;
import io.github.kongweiguang.ja.mcp.McpServerStatus;
import io.github.kongweiguang.ja.mcp.McpToolDescriptor;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Transport-neutral MCP protocol operations composed with a {@link McpResponseDecoder}.
 *
 * <p>The class deliberately has no client inheritance or transport lifecycle responsibility. Wire
 * clients supply an {@link McpExchange}; this keeps handshake, discovery, pagination, and result
 * projection identical while allowing each transport to retain its own session and I/O policies.
 *
 * @author kongweiguang
 */
final class McpProtocolOperations {
    static final String PROTOCOL_VERSION = "2025-03-26";
    static final Set<String> SUPPORTED_PROTOCOL_VERSIONS =
            Set.of("2025-03-26", "2025-06-18", "2024-11-05");
    static final int MAX_LIST_PAGES = 1_000;

    private final McpResponseDecoder decoder;

    /** Creates operations sharing the decoder used by the owning wire client. */
    McpProtocolOperations(McpResponseDecoder decoder) {
        this.decoder = Objects.requireNonNull(decoder, "decoder");
    }

    /** Performs initialization with no version-notification callback. */
    String initialize(McpExchange exchange, CancellationToken cancellation) {
        return initialize(exchange, ignored -> {
            // The two-argument form is for transports without negotiated-version headers.
        }, cancellation);
    }

    /**
     * Negotiates a supported protocol version, publishes it before the initialized notification,
     * and completes that notification before reporting success.
     *
     * <p>The callback runs only after validation so a transport cannot emit a header for a blank or
     * unsupported server version. The callback is intentionally before the notification because
     * Streamable HTTP requires the negotiated version on that notification.
     */
    String initialize(
            McpExchange exchange,
            Consumer<String> onVersionNegotiated,
            CancellationToken cancellation) {
        Objects.requireNonNull(exchange, "exchange");
        Objects.requireNonNull(onVersionNegotiated, "onVersionNegotiated");
        Objects.requireNonNull(cancellation, "cancellation");
        Map<String, Object> params = JsonMaps.builder()
                .put("protocolVersion", PROTOCOL_VERSION)
                .put("capabilities", JsonMaps.empty())
                .put("clientInfo", JsonMaps.builder()
                        .put("name", "Ja Agent MCP")
                        .put("version", "0.3.7")
                        .build())
                .build();
        Map<String, Object> response = exchange.request("initialize", params, cancellation);
        Map<String, Object> result = decoder.resultObject(response, "initialize");
        String negotiatedVersion = decoder.optionalString(result, "protocolVersion");
        if (negotiatedVersion == null || negotiatedVersion.isBlank()) {
            throw JaException.protocolError("MCP initialize response is missing a protocolVersion");
        }
        if (!SUPPORTED_PROTOCOL_VERSIONS.contains(negotiatedVersion)) {
            throw JaException.protocolError("MCP initialize response returned an unsupported protocolVersion");
        }
        onVersionNegotiated.accept(negotiatedVersion);
        exchange.notify("notifications/initialized", null, cancellation);
        return negotiatedVersion;
    }

    /** Discovers all tools through the shared bounded cursor pagination loop. */
    List<McpToolDescriptor> listTools(McpExchange exchange, CancellationToken cancellation) {
        return paginateList(exchange, "tools/list", "tools", decoder::toolDescriptor, cancellation);
    }

    /**
     * Calls a tool while preserving the existing pre-send versus post-send failure contract.
     *
     * <p>Blank names are definitively unsent. Once the exchange has been invoked, decoder failures
     * are ambiguous unless they already carry a more specific {@link McpTransportException} state.
     */
    McpCallResult callTool(
            McpExchange exchange,
            String serverId,
            String toolName,
            Map<String, Object> arguments,
            CancellationToken cancellation) {
        Objects.requireNonNull(exchange, "exchange");
        Objects.requireNonNull(toolName, "toolName");
        Objects.requireNonNull(arguments, "arguments");
        Objects.requireNonNull(cancellation, "cancellation");
        if (toolName.isBlank()) {
            throw McpTransportException.notSent(
                    JaException.invalidArgument("MCP tool name cannot be blank"));
        }
        final Map<String, Object> params;
        try {
            params = JsonMaps.builder()
                    .put("name", toolName)
                    .put("arguments", arguments)
                    .build();
        } catch (JaException error) {
            throw McpTransportException.notSent(error);
        }
        Map<String, Object> response = exchange.request("tools/call", params, cancellation);
        try {
            return decoder.callResult(
                    decoder.resultObject(response, "tools/call"), serverId, toolName);
        } catch (McpTransportException error) {
            throw error;
        } catch (JaException error) {
            throw McpTransportException.maybeSent(error);
        }
    }

    /** Discovers all resources through the shared bounded cursor pagination loop. */
    List<McpResourceDescriptor> listResources(
            McpExchange exchange, CancellationToken cancellation) {
        return paginateList(
                exchange, "resources/list", "resources", decoder::resourceDescriptor, cancellation);
    }

    /** Reads one resource and projects only its declared content representation. */
    McpResourceContent readResource(
            McpExchange exchange, String uri, CancellationToken cancellation) {
        Objects.requireNonNull(exchange, "exchange");
        Objects.requireNonNull(uri, "uri");
        Objects.requireNonNull(cancellation, "cancellation");
        if (uri.isBlank()) {
            throw JaException.invalidArgument("MCP resource uri cannot be blank");
        }
        Map<String, Object> params = JsonMaps.builder().put("uri", uri).build();
        Map<String, Object> response = exchange.request("resources/read", params, cancellation);
        return decoder.resourceContent(decoder.resultObject(response, "resources/read"), uri);
    }

    /** Discovers all prompts through the shared bounded cursor pagination loop. */
    List<McpPromptDescriptor> listPrompts(McpExchange exchange, CancellationToken cancellation) {
        return paginateList(
                exchange, "prompts/list", "prompts", decoder::promptDescriptor, cancellation);
    }

    /** Resolves one prompt, omitting an empty arguments object as the existing HTTP client does. */
    McpPromptResult getPrompt(
            McpExchange exchange,
            String name,
            Map<String, String> arguments,
            CancellationToken cancellation) {
        Objects.requireNonNull(exchange, "exchange");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(cancellation, "cancellation");
        if (name.isBlank()) {
            throw JaException.invalidArgument("MCP prompt name cannot be blank");
        }
        Map<String, String> safeArgs = arguments == null ? Map.of() : arguments;
        JsonMaps.Builder argBuilder = JsonMaps.builder();
        safeArgs.forEach((key, value) -> argBuilder.put(
                Objects.requireNonNull(key, "prompt argument name"),
                Objects.requireNonNull(value, "prompt argument value")));
        JsonMaps.Builder params = JsonMaps.builder().put("name", name);
        if (!safeArgs.isEmpty()) {
            params.put("arguments", argBuilder.build());
        }
        Map<String, Object> response = exchange.request("prompts/get", params.build(), cancellation);
        return decoder.promptResult(decoder.resultObject(response, "prompts/get"));
    }

    /**
     * Follows cursor pages with cycle detection and a hard page bound.
     *
     * <p>The cursor set is updated before the next request, so a repeated cursor fails locally rather
     * than allowing an infinite sequence of valid-looking responses. The bound still permits a final
     * page at the limit when that page has no continuation.
     */
    <T> List<T> paginateList(
            McpExchange exchange,
            String method,
            String arrayField,
            Function<Object, T> mapper,
            CancellationToken cancellation) {
        Objects.requireNonNull(exchange, "exchange");
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(arrayField, "arrayField");
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(cancellation, "cancellation");
        List<T> items = new ArrayList<>();
        Set<String> cursors = new HashSet<>();
        String cursor = null;
        int pages = 0;
        do {
            cancellation.throwIfCancelled();
            Map<String, Object> params = cursor == null
                    ? JsonMaps.empty()
                    : JsonMaps.builder().put("cursor", cursor).build();
            Map<String, Object> response = exchange.request(method, params, cancellation);
            Map<String, Object> result = decoder.resultObject(response, method);
            Object value = result.get(arrayField);
            if (!(value instanceof List<?> array)) {
                throw JaException.protocolError(
                        "MCP " + method + " result is missing a " + arrayField + " array");
            }
            for (Object item : array) {
                items.add(mapper.apply(item));
            }
            String nextCursor = decoder.optionalString(result, "nextCursor");
            cursor = nextCursor == null || nextCursor.isBlank() ? null : nextCursor;
            if (cursor != null && !cursors.add(cursor)) {
                throw JaException.protocolError(
                        "MCP " + method + " returned a repeated nextCursor");
            }
            pages++;
            if (pages >= MAX_LIST_PAGES && cursor != null) {
                throw JaException.protocolError(
                        "MCP " + method + " exceeded the pagination safety limit");
            }
        } while (cursor != null);
        return List.copyOf(items);
    }

    /** Probes a server using a runnable initializer and a cancellation-aware discovery action. */
    McpServerStatus probe(
            McpServerConfig config,
            Runnable initializeAction,
            Function<CancellationToken, List<McpToolDescriptor>> listToolsAction,
            CancellationToken cancellation) {
        Objects.requireNonNull(initializeAction, "initializeAction");
        return probe(config, ignored -> initializeAction.run(), listToolsAction, cancellation);
    }

    /**
     * Probes initialization and discovery with identical cancellation and redaction behavior for
     * every transport. Ordinary failures become an unavailable status; cancellation remains visible
     * to the caller instead of being converted into a healthy-looking snapshot.
     */
    McpServerStatus probe(
            McpServerConfig config,
            Consumer<CancellationToken> initializeAction,
            Function<CancellationToken, List<McpToolDescriptor>> listToolsAction,
            CancellationToken cancellation) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(initializeAction, "initializeAction");
        Objects.requireNonNull(listToolsAction, "listToolsAction");
        Objects.requireNonNull(cancellation, "cancellation");
        try {
            initializeAction.accept(cancellation);
            List<McpToolDescriptor> tools = Objects.requireNonNull(
                    listToolsAction.apply(cancellation), "listToolsAction result");
            return new McpServerStatus(
                    config.id(), config.endpoint(), true, tools.size(), null, Instant.now());
        } catch (RuntimeException error) {
            if (cancellation.isCancelled()) {
                cancellation.throwIfCancelled();
            }
            if (error instanceof JaException jaException
                    && jaException.errorCode() == JaErrorCode.CANCELLED) {
                throw jaException;
            }
            return new McpServerStatus(
                    config.id(),
                    config.endpoint(),
                    false,
                    0,
                    McpTransportSupport.safeMessage(error),
                    Instant.now());
        }
    }
}
