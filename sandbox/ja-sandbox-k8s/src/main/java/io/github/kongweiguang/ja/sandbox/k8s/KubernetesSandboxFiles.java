/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.sandbox.PosixSandboxFileSupport;
import io.github.kongweiguang.ja.sandbox.SandboxFiles;
import io.github.kongweiguang.ja.sandbox.file.DirectoryListing;
import io.github.kongweiguang.ja.sandbox.file.FileContent;
import io.github.kongweiguang.ja.sandbox.file.FileInfo;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Kubernetes Pod-backed {@link SandboxFiles} implementation delegating POSIX scripts (including
 * the bounded {@code find}-based {@link PosixSandboxFileSupport#LIST_SCRIPT}), path confinement,
 * and CRUD orchestration to {@link PosixSandboxFileSupport} over Pod Exec.
 *
 * @author kongweiguang
 */
public final class KubernetesSandboxFiles implements SandboxFiles {
    static final String STAT_SCRIPT = PosixSandboxFileSupport.STAT_SCRIPT;
    static final String LIST_SCRIPT = PosixSandboxFileSupport.LIST_SCRIPT;
    static final String READ_SCRIPT = PosixSandboxFileSupport.READ_SCRIPT;
    static final String WRITE_SCRIPT = PosixSandboxFileSupport.WRITE_SCRIPT;
    static final String DELETE_SCRIPT = PosixSandboxFileSupport.DELETE_SCRIPT;

    private static final String LABEL = "Kubernetes";
    private static final List<String> EMPTY_PREFIX = List.of();

    private final String namespace;
    private final String podName;
    private final String containerName;
    private final KubernetesSandboxOptions options;
    private final KubernetesExecTransport transport;
    private final PosixSandboxFileSupport support;

    KubernetesSandboxFiles(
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
        this.transport = Objects.requireNonNull(transport, "transport");
        this.support = new PosixSandboxFileSupport(
                LABEL,
                options.workspaceRoot(),
                options.policy(),
                this::execRaw,
                error -> error.errorCode() != JaErrorCode.CANCELLED,
                Objects.requireNonNull(onTaint, "onTaint"));
    }

    @Override
    public List<FileInfo> list(String path, CancellationToken cancellation) {
        return listWithMetadata(path, cancellation).entries();
    }

    @Override
    public DirectoryListing listWithMetadata(String path, CancellationToken cancellation) {
        return support.listWithMetadata(path, cancellation);
    }

    @Override
    public FileContent read(String path, CancellationToken cancellation) {
        return support.read(path, cancellation);
    }

    @Override
    public FileInfo write(String path, FileContent content, CancellationToken cancellation) {
        return support.write(path, content, cancellation);
    }

    @Override
    public boolean delete(String path, CancellationToken cancellation) {
        return support.delete(path, cancellation);
    }

    @Override
    public Optional<FileInfo> stat(String path, CancellationToken cancellation) {
        return support.stat(path, cancellation);
    }

    static String resolvePodPath(String workspaceRoot, String logicalPath) {
        return PosixSandboxFileSupport.resolvePath(workspaceRoot, logicalPath, LABEL);
    }

    static String normalizeLogicalPath(String logicalPath) {
        return PosixSandboxFileSupport.normalizeLogicalPath(logicalPath, LABEL);
    }

    private PosixSandboxFileSupport.ExecOutcome execRaw(
            boolean interactiveStdin,
            String scriptLiteral,
            byte[] stdin,
            int maxOutputBytes,
            CancellationToken token,
            String... args) {
        List<String> argv = PosixSandboxFileSupport.buildShellArgv(EMPTY_PREFIX, scriptLiteral, args);
        KubernetesExecTransport.KubernetesExecResult result = transport.exec(
                namespace,
                podName,
                containerName,
                argv,
                stdin,
                options.policy().commandTimeout(),
                maxOutputBytes,
                token);
        return new PosixSandboxFileSupport.ExecOutcome(
                result.exitCode(),
                result.stdout(),
                result.stdoutUtf8(),
                result.stderrUtf8(),
                result.timedOut(),
                result.disconnected(),
                result.truncated(),
                result.duration(),
                null);
    }
}
