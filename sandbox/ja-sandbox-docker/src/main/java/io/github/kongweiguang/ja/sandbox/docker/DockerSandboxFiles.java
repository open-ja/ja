/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.docker;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.sandbox.PosixSandboxFileSupport;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxFiles;
import io.github.kongweiguang.ja.sandbox.file.DirectoryListing;
import io.github.kongweiguang.ja.sandbox.file.FileContent;
import io.github.kongweiguang.ja.sandbox.file.FileInfo;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Container-backed {@link SandboxFiles} implementation delegating POSIX scripts, confinement, and
 * CRUD orchestration to {@link PosixSandboxFileSupport} over {@code docker exec}.
 *
 * <p><strong>Isolation boundary:</strong> Only files accessed through this port reside inside the
 * container; host JVM {@code @JaTool} code is never moved into containers.
 *
 * @author kongweiguang
 */
public final class DockerSandboxFiles implements SandboxFiles {
    static final String STAT_SCRIPT = PosixSandboxFileSupport.STAT_SCRIPT;
    static final String LIST_SCRIPT = PosixSandboxFileSupport.LIST_SCRIPT;
    static final String READ_SCRIPT = PosixSandboxFileSupport.READ_SCRIPT;
    static final String WRITE_SCRIPT = PosixSandboxFileSupport.WRITE_SCRIPT;
    static final String DELETE_SCRIPT = PosixSandboxFileSupport.DELETE_SCRIPT;

    private static final String LABEL = "Docker";

    private final DockerSandboxOptions options;
    private final DockerCliRunner cliRunner;
    private final List<String> execPrefix;
    private final List<String> interactiveExecPrefix;
    private final PosixSandboxFileSupport support;

    DockerSandboxFiles(
            String containerId, DockerSandboxOptions options, DockerCliRunner cliRunner) {
        this(containerId, options, cliRunner, null);
    }

    DockerSandboxFiles(
            String containerId,
            DockerSandboxOptions options,
            DockerCliRunner cliRunner,
            Runnable onTaint) {
        String safeId = DockerSandboxOptions.requireSafeCliToken(containerId, "containerId");
        this.options = Objects.requireNonNull(options, "options");
        this.cliRunner = Objects.requireNonNull(cliRunner, "cliRunner");
        this.execPrefix = List.of(options.dockerBinary(), "exec", safeId);
        this.interactiveExecPrefix = List.of(options.dockerBinary(), "exec", "-i", safeId);
        this.support = new PosixSandboxFileSupport(
                LABEL,
                options.workspaceDir(),
                options.policy(),
                this::execRaw,
                DockerSandboxFiles::isAmbiguousTransportFailure,
                onTaint);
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

    static String resolveContainerPath(String workspaceDir, String logicalPath) {
        return PosixSandboxFileSupport.resolvePath(workspaceDir, logicalPath, LABEL);
    }

    static String normalizeLogicalPath(String logicalPath) {
        return PosixSandboxFileSupport.normalizeLogicalPath(logicalPath, LABEL);
    }

    static String parentContainerPath(String workspaceDir, String normalizedLogical) {
        return PosixSandboxFileSupport.parentAbsolutePath(workspaceDir, normalizedLogical, LABEL);
    }

    static DirectoryListing parseListing(String parentLogical, String output, int maxListEntries) {
        return PosixSandboxFileSupport.parseListing(parentLogical, output, maxListEntries, LABEL);
    }

    static void validateRepresentableListingName(String name) {
        PosixSandboxFileSupport.validateRepresentableListingName(name, LABEL);
    }

    private PosixSandboxFileSupport.ExecOutcome execRaw(
            boolean interactiveStdin,
            String scriptLiteral,
            byte[] stdin,
            int maxOutputBytes,
            CancellationToken token,
            String... args) {
        List<String> argv = PosixSandboxFileSupport.buildShellArgv(
                interactiveStdin ? interactiveExecPrefix : execPrefix, scriptLiteral, args);
        DockerCliRunner.DockerCliResult result = cliRunner.run(
                argv, stdin, options.policy().commandTimeout(), maxOutputBytes, token);
        return new PosixSandboxFileSupport.ExecOutcome(
                result.exitCode(),
                result.stdout(),
                result.stdoutUtf8(),
                result.stderrUtf8(),
                result.timedOut(),
                DockerCommandExecutor.isDaemonDisconnect(result),
                result.truncated(),
                result.duration(),
                result.hasStdinError() ? result.stdinError() : null);
    }

    private static boolean isAmbiguousTransportFailure(JaException error) {
        if (error.errorCode() == JaErrorCode.CANCELLED || !(error instanceof SandboxException)) {
            return false;
        }
        return error.errorCode() == JaErrorCode.INTERNAL_ERROR
                || error.errorCode() == JaErrorCode.TOOL_TIMEOUT;
    }
}
