/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.mcp.McpCallResult;
import io.github.kongweiguang.ja.mcp.McpClient;
import io.github.kongweiguang.ja.mcp.McpPromptClient;
import io.github.kongweiguang.ja.mcp.McpPromptDescriptor;
import io.github.kongweiguang.ja.mcp.McpPromptResult;
import io.github.kongweiguang.ja.mcp.McpRequestContext;
import io.github.kongweiguang.ja.mcp.McpResourceClient;
import io.github.kongweiguang.ja.mcp.McpResourceContent;
import io.github.kongweiguang.ja.mcp.McpResourceDescriptor;
import io.github.kongweiguang.ja.mcp.McpServerConfig;
import io.github.kongweiguang.ja.mcp.McpServerStatus;
import io.github.kongweiguang.ja.mcp.McpToolDescriptor;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MCP client for one fixed local subprocess execution identity over line-delimited stdio.
 *
 * <p>Unlike the multi-tenant {@link StreamableHttpMcpClient}, one instance represents one command,
 * environment, working directory, and process scope. Protocol semantics are composed through
 * {@link McpProtocolOperations} while {@link StdioMcpTransport} retains process, generation, and
 * pinned-session lifecycle state.
 *
 * @author kongweiguang
 */
public final class StdioMcpClient implements McpClient, McpResourceClient, McpPromptClient {
    private static final Logger LOGGER = LoggerFactory.getLogger(StdioMcpClient.class);

    private final McpServerConfig config;
    private final StdioMcpTransport transport;
    private final JacksonJsonCodec codec;
    private final McpProtocolOperations protocol;
    private final boolean ownsTransport;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final List<Runnable> listChangedListeners = new CopyOnWriteArrayList<>();
    private final ExecutorService notificationExecutor;
    private final AutoCloseable transportListChangedRegistration;
    private final AtomicReference<CatalogSnapshot> catalogRef =
            new AtomicReference<>(CatalogSnapshot.EMPTY);

    /** Creates an owned transport with no additional environment, working directory, or revision. */
    public StdioMcpClient(McpServerConfig config, List<String> command) {
        this(config, command, Map.of(), null, null);
    }

    /** Creates an owned transport with an explicit environment and optional working directory. */
    public StdioMcpClient(
            McpServerConfig config,
            List<String> command,
            Map<String, String> environment,
            Path workingDirectory) {
        this(config, command, environment, workingDirectory, null);
    }

    /** Creates an owned transport including an exact optional environment revision fingerprint. */
    public StdioMcpClient(
            McpServerConfig config,
            List<String> command,
            Map<String, String> environment,
            Path workingDirectory,
            String environmentRevision) {
        this(
                config,
                command,
                environment,
                workingDirectory,
                environmentRevision,
                JacksonJsonCodec.shared());
    }

    /** Creates a client around one codec so request, response, and digest canonicalization agree. */
    private StdioMcpClient(
            McpServerConfig config,
            List<String> command,
            Map<String, String> environment,
            Path workingDirectory,
            String environmentRevision,
            JacksonJsonCodec codec) {
        this(
                config,
                new StdioMcpTransport(
                        Objects.requireNonNull(config, "config").id(),
                        command,
                        environment,
                        workingDirectory,
                        config.timeout(),
                        Objects.requireNonNull(codec, "codec"),
                        environmentRevision),
                true,
                codec);
    }

    /**
     * Creates a borrowed-client view without taking ownership of the caller's transport.
     *
     * <p>Closing this client detaches its listeners but deliberately leaves the transport and its
     * subprocess available to the owner.
     */
    public StdioMcpClient(McpServerConfig config, StdioMcpTransport transport) {
        this(config, transport, false, JacksonJsonCodec.shared());
    }

    /** Validates and composes the shared decoder and protocol operations around one transport. */
    private StdioMcpClient(
            McpServerConfig config,
            StdioMcpTransport transport,
            boolean ownsTransport,
            JacksonJsonCodec codec) {
        this.config = Objects.requireNonNull(config, "config");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.codec = Objects.requireNonNull(codec, "codec");
        this.protocol = new McpProtocolOperations(new McpResponseDecoder(codec));
        this.ownsTransport = ownsTransport;
        this.notificationExecutor = Executors.newVirtualThreadPerTaskExecutor();
        this.transportListChangedRegistration =
                this.transport.onToolsListChanged(this::notifyToolsListChangedAsync);
    }

    /** Returns the immutable server policy associated with this fixed process identity. */
    public McpServerConfig config() {
        return config;
    }

    /** Returns the transport's non-secret launch fingerprint for approval-drift detection. */
    @Override
    public String environmentFingerprint() {
        return transport.environmentFingerprint();
    }

    /** Returns whether the currently active subprocess generation is valid and alive. */
    public boolean isAlive() {
        return transport.isAlive();
    }

    /** Performs or joins the single handshake for one acquired subprocess generation. */
    @Override
    public void initialize(CancellationToken cancellation) {
        withInitializedSession(cancellation, session -> null);
    }

    /**
     * Joins the pinned generation's single-flight handshake using shared protocol version checks.
     *
     * <p>The session never acquires a replacement generation, so a failed handshake cannot leak a
     * request into a fresh but uninitialized subprocess.
     */
    void ensureInitialized(
            StdioMcpTransport.StdioSession session, CancellationToken cancellation) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(cancellation, "cancellation");
        session.ensureInitialized(
                (pinned, initCancellation) -> protocol.initialize(
                        exchangeFor(pinned), initCancellation),
                cancellation);
    }

    /** Discovers tools on one pinned session and publishes newer-or-equal catalog snapshots. */
    @Override
    public List<McpToolDescriptor> listTools(CancellationToken cancellation) {
        return withInitializedSession(cancellation, session -> {
            List<McpToolDescriptor> descriptors = protocol.listTools(exchangeFor(session), cancellation);
            recordCatalogSnapshot(session.generationId(), descriptors);
            return descriptors;
        });
    }

    /** Invokes a tool under this client's single fixed execution identity. */
    @Override
    public McpCallResult callTool(
            String toolName, JsonObject arguments, CancellationToken cancellation) {
        try {
            Objects.requireNonNull(toolName, "toolName");
            Objects.requireNonNull(arguments, "arguments");
            Objects.requireNonNull(cancellation, "cancellation");
            McpTransportSupport.requireNonBlank(toolName, "MCP tool name cannot be blank");
            ensureOpen();
            cancellation.throwIfCancelled();
        } catch (JaException error) {
            throw McpTransportException.notSent(error);
        }

        final StdioMcpTransport.StdioSession session;
        try {
            session = transport.acquireSession(cancellation);
            ensureInitialized(session, cancellation);
            verifyNoSchemaDriftBeforeCall(session, toolName, cancellation);
        } catch (JaException error) {
            // No tools/call bytes have been written on any of these paths, regardless of handshake I/O.
            throw McpTransportException.notSent(error);
        } catch (RuntimeException error) {
            throw McpTransportException.notSent(JaException.providerError(
                    "MCP stdio pre-call initialization or drift check failed",
                    false,
                    null,
                    error));
        }
        return protocol.callTool(
                exchangeFor(session), config.id(), toolName, arguments, cancellation);
    }

    /** Delegates the context overload to the fixed process scope without inventing tenant sessions. */
    @Override
    public McpCallResult callTool(
            String toolName,
            JsonObject arguments,
            McpRequestContext context,
            CancellationToken cancellation) {
        return callTool(toolName, arguments, cancellation);
    }

    /** Lists resources after initializing exactly one pinned subprocess session. */
    @Override
    public List<McpResourceDescriptor> listResources(CancellationToken cancellation) {
        return withInitializedSession(
                cancellation, session -> protocol.listResources(exchangeFor(session), cancellation));
    }

    /** Reads one resource after validating input and initializing exactly one pinned session. */
    @Override
    public McpResourceContent readResource(String uri, CancellationToken cancellation) {
        Objects.requireNonNull(uri, "uri");
        McpTransportSupport.requireNonBlank(uri, "MCP resource uri cannot be blank");
        return withInitializedSession(
                cancellation,
                session -> protocol.readResource(exchangeFor(session), uri, cancellation));
    }

    /** Lists prompts after initializing exactly one pinned subprocess session. */
    @Override
    public List<McpPromptDescriptor> listPrompts(CancellationToken cancellation) {
        return withInitializedSession(
                cancellation, session -> protocol.listPrompts(exchangeFor(session), cancellation));
    }

    /** Resolves one prompt after validating arguments and initializing one pinned session. */
    @Override
    public McpPromptResult getPrompt(
            String name, Map<String, String> arguments, CancellationToken cancellation) {
        Map<String, String> safeArguments =
                McpTransportSupport.validatePromptArguments(name, arguments, cancellation);
        return withInitializedSession(
                cancellation,
                session -> protocol.getPrompt(exchangeFor(session), name, safeArguments, cancellation));
    }

    /** Probes initialization and discovery with shared cancellation and sanitized diagnostics. */
    @Override
    public McpServerStatus probe(CancellationToken cancellation) {
        return protocol.probe(config, this::initialize, this::listTools, cancellation);
    }

    /** Registers an asynchronous catalog invalidation callback and returns its removal handle. */
    @Override
    public AutoCloseable onToolsListChanged(Runnable listener) {
        return McpTransportSupport.registerListener(listChangedListeners, listener);
    }

    /**
     * Detaches callbacks and stops notification work before closing only an owned transport.
     *
     * <p>The atomic guard makes repeated close calls harmless and preserves borrowed-process life.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        McpTransportSupport.closeQuietly(
                transportListChangedRegistration,
                LOGGER,
                "Failed to close MCP stdio listener registration: {}");
        listChangedListeners.clear();
        notificationExecutor.shutdownNow();
        if (ownsTransport) {
            try {
                transport.close();
            } catch (RuntimeException error) {
                LOGGER.warn("Failed to close MCP stdio transport for server {}: {}",
                        config.id(), McpTransportSupport.safeMessage(error));
            }
        }
    }

    private <T> T withInitializedSession(
            CancellationToken cancellation, Function<StdioMcpTransport.StdioSession, T> action) {
        Objects.requireNonNull(cancellation, "cancellation");
        ensureOpen();
        cancellation.throwIfCancelled();
        StdioMcpTransport.StdioSession session = transport.acquireSession(cancellation);
        ensureInitialized(session, cancellation);
        return action.apply(session);
    }

    /**
     * Re-discovers on a newer generation before calling a previously observed tool.
     *
     * <p>A changed or missing target is definitively unsent and emits asynchronous invalidation.
     * Identical target schemas may proceed, while changes to any other catalog entry still notify
     * listeners so cached registries cannot remain stale.
     */
    private void verifyNoSchemaDriftBeforeCall(
            StdioMcpTransport.StdioSession session,
            String toolName,
            CancellationToken cancellation) {
        CatalogSnapshot previous = catalogRef.get();
        String previousDigest = previous.descriptorDigests().get(toolName);
        if (previousDigest == null || previous.generationId() == session.generationId()) {
            return;
        }

        List<McpToolDescriptor> discovered = protocol.listTools(exchangeFor(session), cancellation);
        CatalogSnapshot fresh = catalogSnapshot(session.generationId(), discovered);
        catalogRef.updateAndGet(current -> session.generationId() >= current.generationId()
                ? fresh
                : current);

        String freshDigest = fresh.descriptorDigests().get(toolName);
        boolean targetDrifted = freshDigest == null || !previousDigest.equals(freshDigest);
        boolean catalogChanged = !previous.descriptorDigests().equals(fresh.descriptorDigests());
        if (targetDrifted || catalogChanged) {
            notifyToolsListChangedAsync();
        }
        if (targetDrifted) {
            throw McpTransportException.notSent(JaException.protocolError(
                    "MCP tool '" + toolName
                            + "' drifted or vanished after subprocess restart; "
                            + "refresh tools and re-approve"));
        }
    }

    /**
     * Schedules listeners away from the transport stdout pump to prevent re-entrant I/O deadlocks.
     *
     * <p>No synchronous fallback runs after executor rejection; close never runs listeners on stdout.
     */
    private void notifyToolsListChangedAsync() {
        if (closed.get()) {
            return;
        }
        try {
            notificationExecutor.execute(() -> McpTransportSupport.dispatchListeners(
                    listChangedListeners, LOGGER, "MCP stdio list_changed", config.id()));
        } catch (RejectedExecutionException error) {
            if (!closed.get()) {
                LOGGER.warn("MCP stdio list_changed executor rejected a notification for server {}",
                        config.id());
            }
        }
    }

    private void recordCatalogSnapshot(
            long generationId, List<McpToolDescriptor> descriptors) {
        CatalogSnapshot fresh = catalogSnapshot(generationId, descriptors);
        catalogRef.updateAndGet(current -> generationId >= current.generationId() ? fresh : current);
    }

    private CatalogSnapshot catalogSnapshot(
            long generationId, List<McpToolDescriptor> descriptors) {
        Map<String, String> digests = new LinkedHashMap<>();
        for (McpToolDescriptor descriptor : descriptors) {
            digests.put(descriptor.name(), descriptorDigest(descriptor));
        }
        return new CatalogSnapshot(generationId, digests);
    }

    /** Hashes name, description, and recursively key-sorted schema without retaining schema secrets. */
    private String descriptorDigest(McpToolDescriptor descriptor) {
        StringBuilder canonical = new StringBuilder();
        McpTransportSupport.appendLengthPrefixed(canonical, descriptor.name());
        McpTransportSupport.appendLengthPrefixed(canonical, descriptor.description());
        McpTransportSupport.appendLengthPrefixed(canonical, canonicalJson(descriptor.inputSchema()));
        return McpTransportSupport.sha256Hex(
                canonical.toString(), "MCP stdio descriptor drift detection");
    }

    private String canonicalJson(JsonValue value) {
        if (value instanceof JsonObject object) {
            StringBuilder canonical = new StringBuilder("{");
            boolean first = true;
            for (Map.Entry<String, JsonValue> entry : new TreeMap<>(object.fields()).entrySet()) {
                if (!first) {
                    canonical.append(',');
                }
                first = false;
                canonical.append(codec.toJson(JsonValue.of(entry.getKey())))
                        .append(':')
                        .append(canonicalJson(entry.getValue()));
            }
            return canonical.append('}').toString();
        }
        if (value instanceof JsonArray array) {
            StringBuilder canonical = new StringBuilder("[");
            for (int index = 0; index < array.values().size(); index++) {
                if (index > 0) {
                    canonical.append(',');
                }
                canonical.append(canonicalJson(array.values().get(index)));
            }
            return canonical.append(']').toString();
        }
        return codec.toJson(value);
    }

    private static McpExchange exchangeFor(StdioMcpTransport.StdioSession session) {
        return new McpExchange() {
            @Override
            public JsonObject request(
                    String method, JsonObject params, CancellationToken cancellation) {
                return session.sendRequest(method, params, cancellation);
            }

            @Override
            public void notify(
                    String method, JsonObject params, CancellationToken cancellation) {
                session.sendNotification(method, params, cancellation);
            }
        };
    }

    private void ensureOpen() {
        McpTransportSupport.requireOpen(closed, "MCP stdio client is closed");
    }

    /** Immutable catalog identity used to compare descriptors across subprocess generations. */
    private record CatalogSnapshot(long generationId, Map<String, String> descriptorDigests) {
        private static final CatalogSnapshot EMPTY = new CatalogSnapshot(-1L, Map.of());

        /** Takes a defensive snapshot so caller-owned descriptor maps cannot mutate approvals. */
        private CatalogSnapshot {
            descriptorDigests = Map.copyOf(Objects.requireNonNull(
                    descriptorDigests, "descriptorDigests"));
        }
    }
}
