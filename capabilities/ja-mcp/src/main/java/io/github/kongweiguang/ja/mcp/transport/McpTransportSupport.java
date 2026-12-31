/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.mcp.McpServerConfig;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import okhttp3.MediaType;
import okhttp3.RequestBody;
import okio.BufferedSink;
import org.slf4j.Logger;

/**
 * Package-private utilities shared across MCP HTTP and stdio transports and clients.
 *
 * <p>Centralizes one-shot JSON request bodies, SHA-256 canonicalization, listener registration and
 * containment, JSON-RPC envelope builders, bounded diagnostic formatting, validation guards, and
 * dispatch-state failure classification so transport implementations stay focused on protocol and
 * lifecycle mechanics.
 *
 * @author kongweiguang
 */
final class McpTransportSupport {
    static final MediaType JSON_MEDIA_TYPE = MediaType.get("application/json; charset=utf-8");
    static final int MAX_ERROR_CHARS = 256;

    private McpTransportSupport() {
    }

    /**
     * Non-repeatable UTF-8 JSON request body that disables OkHttp's internal HTTP retry/replay path.
     *
     * <p>OkHttp 4.12.0's {@code RetryAndFollowUpInterceptor} retries {@code HTTP 503} responses
     * carrying {@code Retry-After: 0} even when {@code retryOnConnectionFailure(false)} is set,
     * unless {@link #isOneShot()} returns {@code true}. Pre-encoding UTF-8 bytes preserves the
     * exact {@code Content-Length} header while guaranteeing at-most-once transmission.
     */
    static final class OneShotJsonRequestBody extends RequestBody {
        private final byte[] bytes;
        private final AtomicBoolean written = new AtomicBoolean();

        /** Pre-encodes the JSON payload once so length and wire bytes remain identical. */
        OneShotJsonRequestBody(String body) {
            this.bytes = body.getBytes(StandardCharsets.UTF_8);
        }

        /** Returns the UTF-8 JSON media type expected by Streamable HTTP MCP endpoints. */
        @Override
        public MediaType contentType() {
            return JSON_MEDIA_TYPE;
        }

        /** Returns the exact encoded UTF-8 byte length for {@code Content-Length}. */
        @Override
        public long contentLength() {
            return bytes.length;
        }

        /** Marks this body one-shot so OkHttp never replays non-idempotent MCP POST requests. */
        @Override
        public boolean isOneShot() {
            return true;
        }

        /** Writes the encoded payload at most once, failing closed on any unexpected second attempt. */
        @Override
        public void writeTo(BufferedSink sink) throws IOException {
            if (!written.compareAndSet(false, true)) {
                throw new IOException("MCP JSON request body can only be written once");
            }
            sink.write(bytes);
        }
    }

    /** Appends one UTF-8 byte-length-prefixed component to avoid digest boundary collisions. */
    static void appendLengthPrefixed(StringBuilder target, String value) {
        target.append(value.getBytes(StandardCharsets.UTF_8).length)
                .append(':')
                .append(value)
                .append('\n');
    }

    /** Creates a SHA-256 {@link MessageDigest} or fails locally if unavailable in the JDK. */
    static MessageDigest newSha256(String context) {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            throw JaException.internalError("SHA-256 is unavailable for " + context, error);
        }
    }

    /** Returns the lowercase hex SHA-256 digest of UTF-8 {@code value}. */
    static String sha256Hex(String value, String context) {
        return HexFormat.of().formatHex(
                newSha256(context).digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    /** Registers a non-null {@code tools/list_changed} callback and returns its removal handle. */
    static AutoCloseable registerListener(List<Runnable> listeners, Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    /** Invokes each listener independently and logs contained failures without interrupting others. */
    static void dispatchListeners(
            List<Runnable> listeners, Logger logger, String label, String serverId) {
        for (Runnable listener : listeners) {
            try {
                listener.run();
            } catch (RuntimeException error) {
                logger.warn("{} listener failed for server {}: {}",
                        label, serverId, safeMessage(error));
            }
        }
    }

    /** Unwraps asynchronous completion wrappers while retaining the original failure. */
    static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof ExecutionException || current instanceof CompletionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    /** Returns a bounded, sanitized diagnostic message for any throwable. */
    static String safeMessage(Throwable error) {
        if (error == null) {
            return "unknown error";
        }
        Throwable unwrapped = unwrap(error);
        String message = unwrapped.getMessage();
        if (message == null || message.isBlank()) {
            message = unwrapped.getClass().getSimpleName();
        }
        return SensitiveDataSanitizer.sanitizeDiagnostic(message, MAX_ERROR_CHARS);
    }

    /** Closes a nullable handle without masking the caller's primary outcome. */
    static void closeQuietly(AutoCloseable closeable, Logger logger, String message) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception error) {
            logger.warn(message, safeMessage(error));
        }
    }

    /** Converts a duration to positive nanoseconds, saturating extreme values. */
    static long timeoutNanos(Duration timeout) {
        try {
            return Math.max(1L, timeout.toNanos());
        } catch (ArithmeticException error) {
            return Long.MAX_VALUE;
        }
    }

    /** Converts a duration to milliseconds clamped within {@code [1, Integer.MAX_VALUE]}. */
    static long timeoutMillis(Duration timeout) {
        long millis;
        try {
            millis = timeout.toMillis();
        } catch (ArithmeticException error) {
            millis = Integer.MAX_VALUE;
        }
        return Math.max(1L, Math.min(millis, Integer.MAX_VALUE));
    }

    /** Returns remaining nanoseconds before {@code deadlineNanos}, clamped to at least 1 ns. */
    static long remainingNanos(long deadlineNanos) {
        return Math.max(1L, deadlineNanos - System.nanoTime());
    }

    /** Rejects operations after close as definitively not sent. */
    static void requireOpen(AtomicBoolean closed, String message) {
        if (closed.get()) {
            throw McpTransportException.notSent(JaException.invalidArgument(message));
        }
    }

    /** Rejects null or blank string parameters with {@link JaException#invalidArgument(String)}. */
    static void requireNonBlank(String value, String message) {
        if (value.isBlank()) {
            throw JaException.invalidArgument(message);
        }
    }

    /** Validates prompt name and non-null argument map entries before opening a transport session. */
    static Map<String, String> validatePromptArguments(
            String name, Map<String, String> arguments, CancellationToken cancellation) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(cancellation, "cancellation");
        requireNonBlank(name, "MCP prompt name cannot be blank");
        Map<String, String> safeArgs = arguments == null ? Map.of() : arguments;
        safeArgs.forEach((key, value) -> {
            Objects.requireNonNull(key, "prompt argument name");
            Objects.requireNonNull(value, "prompt argument value");
        });
        return safeArgs;
    }

    /** Rejects {@code stdio:} endpoints on HTTP clients before applying the endpoint SSRF policy. */
    static McpEndpointPolicy validateHttpEndpoint(
            McpServerConfig config, McpEndpointPolicy endpointPolicy) {
        Objects.requireNonNull(config, "config");
        McpEndpointPolicy policy = endpointPolicy == null
                ? McpEndpointPolicy.allowAbsoluteHttp()
                : endpointPolicy;
        if ("stdio".equalsIgnoreCase(config.endpoint().getScheme())) {
            throw JaException.invalidArgument(
                    "MCP stdio endpoint cannot be used with StreamableHttpMcpClient; "
                            + "use McpExtension.stdio(...) or StdioMcpClient instead");
        }
        policy.validate(config.endpoint());
        return policy;
    }

    /** Builds a JSON-RPC 2.0 request envelope, omitting {@code params} when {@code null}. */
    static JsonObject buildRequest(long requestId, String method, JsonObject params) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("jsonrpc", "2.0")
                .put("id", requestId)
                .put("method", method);
        if (params != null) {
            builder.put("params", params);
        }
        return builder.build();
    }

    /** Builds a JSON-RPC 2.0 notification envelope, omitting {@code params} when {@code null}. */
    static JsonObject buildNotification(String method, JsonObject params) {
        JsonObject.Builder builder = JsonObject.builder()
                .put("jsonrpc", "2.0")
                .put("method", method);
        if (params != null) {
            builder.put("params", params);
        }
        return builder.build();
    }

    /**
     * Parses only canonical integer JSON-RPC ids, rejecting fractional, overflowing, padded, and
     * signed strings so routing matches {@link McpResponseDecoder#idMatches(JsonValue, long)}.
     */
    static Long optionalCanonicalId(JsonValue value) {
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        try {
            if (value instanceof JsonNumber number) {
                return number.value().longValueExact();
            }
            if (value instanceof JsonString string) {
                long parsed = Long.parseLong(string.value());
                return string.value().equals(Long.toString(parsed)) ? parsed : null;
            }
        } catch (ArithmeticException | NumberFormatException error) {
            return null;
        }
        return null;
    }

    /** Wraps a {@link JaException} according to whether request dispatch had already started. */
    static McpTransportException wrapByDispatch(JaException error, boolean maybeSent) {
        return maybeSent
                ? McpTransportException.maybeSent(error)
                : McpTransportException.notSent(error);
    }

    /** Builds a dispatch-classified cancellation exception honoring the token's reason when set. */
    static McpTransportException cancelledByDispatch(
            CancellationToken cancellation,
            String defaultMessage,
            Throwable cause,
            boolean maybeSent) {
        String reason = cancellation.reason();
        return wrapByDispatch(
                JaException.cancelled(reason == null ? defaultMessage : reason, cause), maybeSent);
    }

    /** Classifies an unwrapped transport/execution failure with dispatch-state semantics. */
    static McpTransportException classifyFailure(
            Throwable cause,
            CancellationToken cancellation,
            boolean maybeSent,
            String failurePrefix,
            UnaryOperator<String> messageDecorator) {
        if (cause instanceof McpTransportException transportError) {
            return transportError;
        }
        if (cause instanceof JaException jaException) {
            return wrapByDispatch(jaException, maybeSent);
        }
        if (cancellation != null && cancellation.isCancelled()) {
            return wrapByDispatch(JaException.cancelled(cancellation.reason(), cause), maybeSent);
        }
        String message = failurePrefix + safeMessage(cause);
        String formatted = messageDecorator == null ? message : messageDecorator.apply(message);
        return wrapByDispatch(JaException.providerError(formatted, true, null, cause), maybeSent);
    }
}
