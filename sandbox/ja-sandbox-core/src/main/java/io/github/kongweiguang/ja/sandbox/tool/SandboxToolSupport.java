/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.tool;

import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolOutcomeUnknownException;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxExtension;
import io.github.kongweiguang.ja.sandbox.SandboxProvider;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Package-private helpers shared across workspace tools to keep cancellation propagation, strict
 * argument validation, handle teardown, and error translation uniform.
 *
 * @author kongweiguang
 */
final class SandboxToolSupport {
    /** Authoritative origin shared by every tool exposed through {@link SandboxExtension}. */
    static final ToolOrigin SANDBOX_ORIGIN = ToolOrigin.extension(SandboxExtension.EXTENSION_NAME);

    private SandboxToolSupport() {
    }

    /** Throws cancellation from either the call context or the explicit execute parameter. */
    static void throwIfCancelled(
            CancellationToken contextCancellation, CancellationToken parameterCancellation) {
        contextCancellation.throwIfCancelled();
        parameterCancellation.throwIfCancelled();
    }

    /** Combines both cancellation tokens safely for adapters that accept one token. */
    static CancellationToken effectiveToken(
            CancellationToken contextCancellation, CancellationToken parameterCancellation) {
        CancellationToken ctx = contextCancellation == null ? CancellationToken.none() : contextCancellation;
        CancellationToken param = parameterCancellation == null ? CancellationToken.none() : parameterCancellation;
        if (ctx == CancellationToken.none()) {
            return param;
        }
        if (param == CancellationToken.none() || ctx == param) {
            return ctx;
        }
        return new CompositeCancellationToken(ctx, param);
    }

    /**
     * Runs a synchronous workspace action inside try-with-resources, propagating cancellations and
     * unknown outcomes while converting recoverable failures to model-correctable errors.
     */
    static CompletionStage<ToolResult> executeSync(
            String toolName,
            SandboxProvider provider,
            ToolCallContext context,
            CancellationToken parameterCancellation,
            Function<Sandbox, ToolResult> action) {
        CancellationToken paramToken = parameterCancellation == null
                ? CancellationToken.none()
                : parameterCancellation;
        CancellationToken combined = effectiveToken(context.cancellation(), paramToken);
        CompletableFuture<ToolResult> future = new CompletableFuture<>();
        Thread.ofVirtual().name("ja-sandbox-" + toolName).start(() -> {
            try {
                throwIfCancelled(context.cancellation(), paramToken);
                Sandbox workspace = provider.acquire(context, combined);
                Throwable primary = null;
                ToolResult result = null;
                try {
                    throwIfCancelled(context.cancellation(), paramToken);
                    result = action.apply(workspace);
                    throwIfCancelled(context.cancellation(), paramToken);
                } catch (Throwable error) {
                    primary = error;
                } finally {
                    try {
                        workspace.close();
                    } catch (Throwable closeError) {
                        if (primary != null && primary != closeError) {
                            primary.addSuppressed(closeError);
                        } else if (primary == null) {
                            primary = closeError;
                        }
                    }
                }
                if (primary != null) {
                    if (isCancellation(primary, context.cancellation(), paramToken)
                            || primary instanceof ToolOutcomeUnknownException) {
                        future.completeExceptionally(primary);
                    } else {
                        future.complete(ToolResult.error(toolName + " failed: " + safeMessage(primary)));
                    }
                } else {
                    future.complete(result);
                }
            } catch (Throwable error) {
                if (isCancellation(error, context.cancellation(), paramToken)
                        || error instanceof ToolOutcomeUnknownException) {
                    future.completeExceptionally(error);
                } else {
                    future.complete(ToolResult.error(toolName + " failed: " + safeMessage(error)));
                }
            }
        });
        return future;
    }

    /** Rejects unexpected JSON fields so direct tool calls respect {@code additionalProperties: false}. */
    static void requireOnlyKeys(Map<String, Object> arguments, Set<String> allowedKeys) {
        for (String key : arguments.keySet()) {
            if (!allowedKeys.contains(key)) {
                throw SandboxException.invalidPath("Unexpected argument field: " + key);
            }
        }
    }

    /** Reads a required non-blank string argument. */
    static String requireString(Map<String, Object> arguments, String key) {
        String value = JsonMaps.getString(arguments, key);
        if (value == null || value.isBlank()) {
            throw SandboxException.invalidPath("Argument '" + key + "' must be a non-blank string");
        }
        return value;
    }

    /** Reads a required string argument which may be empty (such as empty file content). */
    static String requireStringAllowEmpty(Map<String, Object> arguments, String key) {
        String value = JsonMaps.getString(arguments, key);
        if (value == null) {
            throw SandboxException.invalidPath("Argument '" + key + "' is required");
        }
        return value;
    }

    /** Reads a required non-empty string array argument such as {@code argv}. */
    static List<String> requireStringList(Map<String, Object> arguments, String key) {
        List<Object> array = JsonMaps.getList(arguments, key);
        if (array == null || array.isEmpty()) {
            throw SandboxException.invalidPath(
                    "Argument '" + key + "' must be a non-empty array of strings");
        }
        List<String> values = new ArrayList<>(array.size());
        for (Object item : array) {
            if (!(item instanceof String string)) {
                throw SandboxException.invalidPath(
                        "Argument '" + key + "' elements must all be strings");
            }
            values.add(string);
        }
        return List.copyOf(values);
    }

    /** Identifies cancellation exceptions or active cancellation tokens. */
    static boolean isCancellation(
            Throwable error,
            CancellationToken contextCancellation,
            CancellationToken parameterCancellation) {
        if (contextCancellation.isCancelled() || parameterCancellation.isCancelled()) {
            return true;
        }
        return error instanceof JaException ja && ja.errorCode() == JaErrorCode.CANCELLED;
    }

    /** Produces a concise non-null message safe for model consumption. */
    static String safeMessage(Throwable error) {
        String message = error.getMessage();
        return message == null || message.isBlank() ? error.getClass().getSimpleName() : message;
    }

    /** Joins two cancellation tokens without allocating background threads. */
    private static final class CompositeCancellationToken implements CancellationToken {
        private final CancellationToken first;
        private final CancellationToken second;

        private CompositeCancellationToken(CancellationToken first, CancellationToken second) {
            this.first = Objects.requireNonNull(first, "first");
            this.second = Objects.requireNonNull(second, "second");
        }

        @Override
        public boolean isCancelled() {
            return first.isCancelled() || second.isCancelled();
        }

        @Override
        public String reason() {
            if (first.isCancelled()) {
                return first.reason();
            }
            if (second.isCancelled()) {
                return second.reason();
            }
            return null;
        }

        @Override
        public AutoCloseable onCancel(Runnable callback) {
            Objects.requireNonNull(callback, "callback");
            AutoCloseable firstReg = first.onCancel(callback);
            AutoCloseable secondReg = second.onCancel(callback);
            return () -> {
                Exception firstError = null;
                try {
                    firstReg.close();
                } catch (Exception error) {
                    firstError = error;
                }
                try {
                    secondReg.close();
                } catch (Exception error) {
                    if (firstError == null) {
                        throw error;
                    }
                    firstError.addSuppressed(error);
                }
                if (firstError != null) {
                    throw firstError;
                }
            };
        }
    }
}
