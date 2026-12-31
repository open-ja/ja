/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import io.github.kongweiguang.ja.agent.tool.ToolOutcomeUnknownException;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.command.CommandExecutor;
import io.github.kongweiguang.ja.sandbox.command.CommandRequest;
import io.github.kongweiguang.ja.sandbox.command.CommandResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Kubernetes Pod Exec-backed {@link CommandExecutor} wrapping working-directory confinement and
 * optional {@code JA_EXECUTION_KEY} propagation strictly via POSIX positional parameters.
 *
 * <p>Timeouts, exec WebSocket disconnects, and transport failures after dispatch are mapped cleanly
 * to {@link ToolOutcomeUnknownException} and taint the owning {@link KubernetesSandboxSession} so
 * it is destroyed instead of reused.
 *
 * @author kongweiguang
 */
public final class KubernetesCommandExecutor implements CommandExecutor {
    public static final String EXECUTION_KEY_ENV = "JA_EXECUTION_KEY";

    static final String WORK_DIR_ESCAPE_SENTINEL = "__JA_SANDBOX_WORK_DIR_ESCAPE__";

    /** Constant POSIX wrapper: verifies cwd stays inside workspace root, then execs raw {@code argv}. */
    static final String EXEC_WRAPPER_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "shift 2\n"
                    + "real=$(readlink -f -- \"$target\" 2>/dev/null) || { echo \""
                    + WORK_DIR_ESCAPE_SENTINEL + "\" >&2; exit 45; }\n"
                    + "case \"$real\" in \"$root\"|\"$root\"/*) ;; *) echo \""
                    + WORK_DIR_ESCAPE_SENTINEL + "\" >&2; exit 45 ;; esac\n"
                    + "cd -- \"$real\"\n"
                    + "exec \"$@\"\n";

    /** Variant exporting {@code JA_EXECUTION_KEY} strictly from positional parameter {@code $3}. */
    static final String EXEC_WRAPPER_WITH_KEY_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "key=\"$3\"\n"
                    + "shift 3\n"
                    + "real=$(readlink -f -- \"$target\" 2>/dev/null) || { echo \""
                    + WORK_DIR_ESCAPE_SENTINEL + "\" >&2; exit 45; }\n"
                    + "case \"$real\" in \"$root\"|\"$root\"/*) ;; *) echo \""
                    + WORK_DIR_ESCAPE_SENTINEL + "\" >&2; exit 45 ;; esac\n"
                    + "cd -- \"$real\"\n"
                    + "export JA_EXECUTION_KEY=\"$key\"\n"
                    + "exec \"$@\"\n";

    private static final int EXIT_ESCAPE = 45;

    private final String namespace;
    private final String podName;
    private final String containerName;
    private final KubernetesSandboxOptions options;
    private final SandboxPolicy policy;
    private final KubernetesExecTransport transport;
    private final Runnable onTaint;

    KubernetesCommandExecutor(
            String namespace,
            String podName,
            String containerName,
            KubernetesSandboxOptions options,
            KubernetesExecTransport transport,
            Runnable onTaint) {
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        this.podName = Objects.requireNonNull(podName, "podName");
        this.containerName = Objects.requireNonNull(containerName, "containerName");
        this.options = Objects.requireNonNull(options, "options");
        this.policy = options.policy();
        this.transport = Objects.requireNonNull(transport, "transport");
        this.onTaint = Objects.requireNonNull(onTaint, "onTaint");
    }

    /** Dispatches {@code request.argv()} inside the sandbox Pod on a virtual thread. */
    @Override
    public CompletionStage<CommandResult> execute(
            CommandRequest request, CancellationToken cancellation) {
        Objects.requireNonNull(request, "request");
        CancellationToken token = cancellation == null ? CancellationToken.none() : cancellation;
        CompletableFuture<CommandResult> future = new CompletableFuture<>();
        Thread.ofVirtual()
                .name("ja-k8s-cmd")
                .start(() -> runCommand(request, token, future));
        return future;
    }

    private void runCommand(
            CommandRequest request,
            CancellationToken token,
            CompletableFuture<CommandResult> future) {
        boolean dispatched = false;
        String executionKey = request.executionKey();
        try {
            token.throwIfCancelled();
            String workDir = KubernetesSandboxFiles.resolvePodPath(
                    options.workspaceRoot(), request.workingDirectory());
            if (executionKey != null && executionKey.indexOf('\0') >= 0) {
                throw new IllegalArgumentException("executionKey cannot contain NUL byte");
            }
            Duration timeout = effectiveTimeout(request.timeout(), policy.commandTimeout());
            List<String> argv = buildWrappedArgv(workDir, executionKey, request.argv());

            dispatched = true;
            KubernetesExecTransport.KubernetesExecResult result = transport.exec(
                    namespace,
                    podName,
                    containerName,
                    argv,
                    new byte[0],
                    timeout,
                    policy.maxCommandOutputBytes(),
                    token);

            if (token.isCancelled()) {
                onTaint.run();
                String reason = token.reason();
                future.completeExceptionally(
                        JaException.cancelled(reason == null ? "Command execution cancelled" : reason));
                return;
            }
            if (result.timedOut()) {
                onTaint.run();
                future.completeExceptionally(new ToolOutcomeUnknownException(
                        "Kubernetes command timed out after " + result.duration().toMillis()
                                + " ms; Pod side effects may be incomplete"
                                + keySuffix(executionKey)));
                return;
            }
            if (result.disconnected()) {
                onTaint.run();
                future.completeExceptionally(new ToolOutcomeUnknownException(
                        "Kubernetes Pod Exec disconnected during command execution; outcome is unknown"
                                + keySuffix(executionKey)));
                return;
            }
            if (result.exitCode() == EXIT_ESCAPE
                    && result.stderrUtf8().contains(WORK_DIR_ESCAPE_SENTINEL)) {
                future.completeExceptionally(SandboxException.accessDenied(
                        "Working directory escapes workspace root or failed confinement check: " + workDir));
                return;
            }
            future.complete(new CommandResult(
                    result.exitCode(),
                    result.stdoutUtf8(),
                    result.stderrUtf8(),
                    false,
                    result.truncated(),
                    result.duration()));
        } catch (ToolOutcomeUnknownException error) {
            if (dispatched) {
                onTaint.run();
            }
            future.completeExceptionally(error);
        } catch (JaException error) {
            if (dispatched) {
                onTaint.run();
            }
            if (error.errorCode() == JaErrorCode.CANCELLED) {
                future.completeExceptionally(error);
                return;
            }
            if (error instanceof SandboxException
                    && (error.errorCode() == JaErrorCode.INTERNAL_ERROR
                            || error.errorCode() == JaErrorCode.TOOL_TIMEOUT)) {
                future.completeExceptionally(new ToolOutcomeUnknownException(
                        "Kubernetes Pod Exec transport failure during command execution; outcome is unknown"
                                + keySuffix(executionKey),
                        error));
                return;
            }
            future.completeExceptionally(error);
        } catch (UncheckedIOException error) {
            if (dispatched) {
                onTaint.run();
            }
            future.completeExceptionally(new ToolOutcomeUnknownException(
                    "Kubernetes Pod Exec I/O failure during command execution; outcome is unknown"
                            + keySuffix(executionKey),
                    error));
        } catch (RuntimeException error) {
            if (dispatched) {
                onTaint.run();
            }
            future.completeExceptionally(error);
        } catch (Error error) {
            if (dispatched) {
                onTaint.run();
            }
            future.completeExceptionally(error);
            throw error;
        }
    }

    private List<String> buildWrappedArgv(
            String workDir, String executionKey, List<String> commandArgv) {
        List<String> argv = new ArrayList<>(commandArgv.size() + 8);
        argv.add("sh");
        argv.add("-c");
        if (executionKey != null) {
            argv.add(EXEC_WRAPPER_WITH_KEY_SCRIPT);
            argv.add("--");
            argv.add(workDir);
            argv.add(options.workspaceRoot());
            argv.add(executionKey);
        } else {
            argv.add(EXEC_WRAPPER_SCRIPT);
            argv.add("--");
            argv.add(workDir);
            argv.add(options.workspaceRoot());
        }
        argv.addAll(commandArgv);
        return argv;
    }

    static Duration effectiveTimeout(Duration requested, Duration policyCeiling) {
        if (requested == null) {
            return policyCeiling;
        }
        return requested.compareTo(policyCeiling) <= 0 ? requested : policyCeiling;
    }

    private static String keySuffix(String executionKey) {
        return executionKey == null ? "" : " (executionKey=" + executionKey + ")";
    }
}
