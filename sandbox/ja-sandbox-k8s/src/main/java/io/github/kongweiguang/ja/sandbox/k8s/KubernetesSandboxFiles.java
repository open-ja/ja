/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import io.github.kongweiguang.ja.agent.tool.ToolOutcomeUnknownException;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxFiles;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.file.DirectoryListing;
import io.github.kongweiguang.ja.sandbox.file.FileContent;
import io.github.kongweiguang.ja.sandbox.file.FileInfo;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * Kubernetes Pod-backed {@link SandboxFiles} implementation enforcing strict path confinement and
 * positional-argument POSIX execution ({@code sh -c '...' -- "$@"}) over Pod Exec.
 *
 * <p>No user-controlled path or content is ever interpolated into shell script text. File contents
 * travel over raw stdin/stdout streams, and {@code readlink -f} enforces workspace confinement
 * against symlink escapes inside the Pod.
 *
 * @author kongweiguang
 */
public final class KubernetesSandboxFiles implements SandboxFiles {
    private static final int EXIT_NOT_FOUND = 44;
    private static final int EXIT_ESCAPE = 45;
    private static final int EXIT_WRONG_TYPE = 46;
    private static final int EXIT_TOO_LARGE = 47;
    private static final int EXIT_NOT_EMPTY = 48;
    private static final int EXIT_BYTE_MISMATCH = 49;

    static final String STAT_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "if [ ! -e \"$target\" ] && [ ! -L \"$target\" ]; then exit 44; fi\n"
                    + "real=$(readlink -f -- \"$target\" 2>/dev/null) || exit 45\n"
                    + "case \"$real\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "if [ -d \"$target\" ]; then kind=D; size=0; elif [ -p \"$target\" ] || [ ! -f \"$target\" ]; then exit 46; else kind=F; size=$(stat -L -c %s -- \"$target\" 2>/dev/null || wc -c < \"$target\" | tr -d ' '); fi\n"
                    + "mtime=$(stat -c %Y -- \"$target\" 2>/dev/null || date -r \"$target\" +%s 2>/dev/null || echo 0)\n"
                    + "printf '%s\\t%s\\t%s\\n' \"$kind\" \"$size\" \"$mtime\"\n";

    static final String LIST_SCRIPT =
            "set -eu\n"
                    + "dir=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "max_list=\"$3\"\n"
                    + "max_scan=\"$4\"\n"
                    + "if [ ! -e \"$dir\" ] && [ ! -L \"$dir\" ]; then exit 44; fi\n"
                    + "if [ ! -d \"$dir\" ]; then exit 46; fi\n"
                    + "real_dir=$(readlink -f -- \"$dir\" 2>/dev/null) || exit 45\n"
                    + "case \"$real_dir\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "prefix=\"${real_dir%/}\"\n"
                    + "scanned=0\n"
                    + "accepted=0\n"
                    + "truncated=0\n"
                    + "for entry in \"$prefix\"/* \"$prefix\"/.[!.]* \"$prefix\"/..?*; do\n"
                    + "  [ -e \"$entry\" ] || [ -L \"$entry\" ] || continue\n"
                    + "  if [ \"$scanned\" -ge \"$max_scan\" ] || [ \"$accepted\" -ge \"$max_list\" ]; then\n"
                    + "    truncated=1\n"
                    + "    break\n"
                    + "  fi\n"
                    + "  scanned=$((scanned + 1))\n"
                    + "  real_entry=$(readlink -f -- \"$entry\" 2>/dev/null) || continue\n"
                    + "  case \"$real_entry\" in \"$root\"|\"$root\"/*) ;; *) continue ;; esac\n"
                    + "  [ -e \"$entry\" ] || continue\n"
                    + "  name=${entry##*/}\n"
                    + "  if [ -d \"$entry\" ]; then\n"
                    + "    kind=D; size=0\n"
                    + "  else\n"
                    + "    kind=F; size=$(stat -c %s -- \"$real_entry\" 2>/dev/null || wc -c < \"$real_entry\" | tr -d ' ' || echo 0)\n"
                    + "  fi\n"
                    + "  mtime=$(stat -c %Y -- \"$entry\" 2>/dev/null || date -r \"$entry\" +%s 2>/dev/null || echo 0)\n"
                    + "  printf '%s\\t%s\\t%s\\t%s\\0' \"$kind\" \"$size\" \"$mtime\" \"$name\"\n"
                    + "  accepted=$((accepted + 1))\n"
                    + "done\n"
                    + "printf 'META\\t%s\\t%s\\0' \"$scanned\" \"$truncated\"\n";

    static final String READ_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "max_bytes=\"$3\"\n"
                    + "if [ ! -e \"$target\" ] && [ ! -L \"$target\" ]; then exit 44; fi\n"
                    + "if [ -d \"$target\" ]; then exit 46; fi\n"
                    + "if [ -p \"$target\" ] || [ ! -f \"$target\" ]; then exit 46; fi\n"
                    + "real_target=$(readlink -f -- \"$target\" 2>/dev/null) || exit 45\n"
                    + "case \"$real_target\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "size=$(stat -L -c %s -- \"$target\" 2>/dev/null || wc -c < \"$target\" | tr -d ' ')\n"
                    + "if [ \"$size\" -gt \"$max_bytes\" ]; then exit 47; fi\n"
                    + "cat -- \"$target\"\n";

    static final String WRITE_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "parent=\"$3\"\n"
                    + "expected_bytes=\"$4\"\n"
                    + "if [ -d \"$target\" ]; then exit 46; fi\n"
                    + "probe=\"$parent\"\n"
                    + "while [ ! -e \"$probe\" ] && [ ! -L \"$probe\" ] && [ \"$probe\" != \"/\" ] && [ \"$probe\" != \".\" ]; do\n"
                    + "  next=${probe%/*}\n"
                    + "  if [ \"$next\" = \"$probe\" ]; then break; fi\n"
                    + "  probe=${next:-/}\n"
                    + "done\n"
                    + "real_probe=$(readlink -f -- \"$probe\" 2>/dev/null) || exit 45\n"
                    + "case \"$real_probe\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "mkdir -p -- \"$parent\"\n"
                    + "real_parent=$(readlink -f -- \"$parent\" 2>/dev/null) || exit 45\n"
                    + "case \"$real_parent\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "if [ -L \"$target\" ]; then\n"
                    + "  real_target=$(readlink -f -- \"$target\" 2>/dev/null) || exit 45\n"
                    + "  case \"$real_target\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "fi\n"
                    + "tmp=$(mktemp \"$parent/.ja-tmp-XXXXXX\")\n"
                    + "trap 'rm -f -- \"$tmp\"' EXIT\n"
                    + "cat > \"$tmp\"\n"
                    + "written=$(wc -c < \"$tmp\" | tr -d ' ')\n"
                    + "if [ \"$written\" != \"$expected_bytes\" ]; then exit 49; fi\n"
                    + "mv -f -- \"$tmp\" \"$target\"\n"
                    + "trap - EXIT\n"
                    + "size=$(wc -c < \"$target\" | tr -d ' ')\n"
                    + "mtime=$(stat -c %Y -- \"$target\" 2>/dev/null || date -r \"$target\" +%s 2>/dev/null || echo 0)\n"
                    + "printf 'F\\t%s\\t%s\\n' \"$size\" \"$mtime\"\n";

    static final String DELETE_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "parent=\"$3\"\n"
                    + "real_parent=$(readlink -f -- \"$parent\" 2>/dev/null) || exit 45\n"
                    + "case \"$real_parent\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "if [ ! -e \"$target\" ] && [ ! -L \"$target\" ]; then exit 44; fi\n"
                    + "if [ -L \"$target\" ]; then\n"
                    + "  real_target=$(readlink -f -- \"$target\" 2>/dev/null) || exit 45\n"
                    + "  case \"$real_target\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "  rm -- \"$target\"\n"
                    + "  exit 0\n"
                    + "fi\n"
                    + "if [ -d \"$target\" ]; then rmdir -- \"$target\" || exit 48; else rm -- \"$target\"; fi\n";

    private final String namespace;
    private final String podName;
    private final String containerName;
    private final KubernetesSandboxOptions options;
    private final SandboxPolicy policy;
    private final KubernetesExecTransport transport;
    private final Runnable onTaint;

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
        this.policy = options.policy();
        this.transport = Objects.requireNonNull(transport, "transport");
        this.onTaint = Objects.requireNonNull(onTaint, "onTaint");
    }

    /** Lists direct entries inside {@code path} sorted deterministically by logical path. */
    @Override
    public List<FileInfo> list(String path, CancellationToken cancellation) {
        return listWithMetadata(path, cancellation).entries();
    }

    /** Lists direct entries inside {@code path} with scan and truncation metadata. */
    @Override
    public DirectoryListing listWithMetadata(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path);
        String target = resolvePodPath(options.workspaceRoot(), logical);
        List<String> argv = execArgv(
                LIST_SCRIPT,
                target,
                options.workspaceRoot(),
                Integer.toString(policy.maxListEntries()),
                Integer.toString(policy.maxScannedEntries()));
        KubernetesExecTransport.KubernetesExecResult result = runReadOnly(
                argv, policy.maxCommandOutputBytes(), token);
        if (result.exitCode() != 0) {
            throw mapExitFailure("list", logical, result);
        }
        if (result.truncated()) {
            throw SandboxException.ioFailure(
                    "Kubernetes workspace directory listing truncated for '" + displayPath(logical) + "'",
                    null);
        }
        return parseListing(logical, result.stdoutUtf8(), policy.maxListEntries());
    }

    /** Reads the complete payload of a confined regular file enforcing {@code maxReadBytes}. */
    @Override
    public FileContent read(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path);
        if (logical.isEmpty()) {
            throw SandboxException.invalidPath("Cannot read workspace root directory as a file");
        }
        String target = resolvePodPath(options.workspaceRoot(), logical);
        int outputCap = cappedOutputBytes(policy.maxReadBytes());
        List<String> argv = execArgv(
                READ_SCRIPT,
                target,
                options.workspaceRoot(),
                Long.toString(policy.maxReadBytes()));
        KubernetesExecTransport.KubernetesExecResult result = runReadOnly(argv, outputCap, token);
        if (result.exitCode() != 0) {
            throw mapExitFailure("read", logical, result);
        }
        byte[] bytes = result.stdout();
        if (result.truncated() || bytes.length > policy.maxReadBytes()) {
            throw SandboxException.limitExceeded(
                    "File '" + logical + "' exceeds maxReadBytes (" + policy.maxReadBytes() + ")");
        }
        return FileContent.ofBytes(bytes, detectMimeType(logical));
    }

    /** Writes raw payload bytes atomically over Pod Exec stdin after verifying confinement. */
    @Override
    public FileInfo write(String path, FileContent content, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        Objects.requireNonNull(content, "content");
        if (content.sizeBytes() > policy.maxWriteBytes()) {
            throw SandboxException.limitExceeded(
                    "Payload size (" + content.sizeBytes()
                            + " bytes) exceeds maxWriteBytes (" + policy.maxWriteBytes() + ")");
        }
        String logical = normalizeLogicalPath(path);
        if (logical.isEmpty()) {
            throw SandboxException.invalidPath("Cannot write directly to workspace root");
        }
        String target = resolvePodPath(options.workspaceRoot(), logical);
        String parent = parentPodPath(options.workspaceRoot(), logical);
        byte[] payload = content.content();
        List<String> argv = execArgv(
                WRITE_SCRIPT,
                target,
                options.workspaceRoot(),
                parent,
                Integer.toString(payload.length));
        KubernetesExecTransport.KubernetesExecResult result = runMutating(
                "write", logical, argv, payload, token);
        if (result.exitCode() != 0) {
            throw mapExitFailure("write", logical, result);
        }
        return parseStatLine(logical, result.stdoutUtf8());
    }

    /** Deletes a confined file, symlink, or empty directory; missing targets return {@code false}. */
    @Override
    public boolean delete(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path);
        if (logical.isEmpty()) {
            throw SandboxException.accessDenied("Cannot delete workspace root directory");
        }
        String target = resolvePodPath(options.workspaceRoot(), logical);
        String parent = parentPodPath(options.workspaceRoot(), logical);
        List<String> argv = execArgv(DELETE_SCRIPT, target, options.workspaceRoot(), parent);
        KubernetesExecTransport.KubernetesExecResult result = runMutating(
                "delete", logical, argv, new byte[0], token);
        if (result.exitCode() == EXIT_NOT_FOUND) {
            return false;
        }
        if (result.exitCode() != 0) {
            throw mapExitFailure("delete", logical, result);
        }
        return true;
    }

    /** Returns metadata for a confined entry, or {@link Optional#empty()} when absent. */
    @Override
    public Optional<FileInfo> stat(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path);
        String target = resolvePodPath(options.workspaceRoot(), logical);
        List<String> argv = execArgv(STAT_SCRIPT, target, options.workspaceRoot());
        KubernetesExecTransport.KubernetesExecResult result = runReadOnly(
                argv, policy.maxCommandOutputBytes(), token);
        if (result.exitCode() == EXIT_NOT_FOUND) {
            return Optional.empty();
        }
        if (result.exitCode() != 0) {
            throw mapExitFailure("stat", logical, result);
        }
        return Optional.of(parseStatLine(logical, result.stdoutUtf8()));
    }

    /** Validates and resolves a logical path strictly under {@code workspaceRoot}. */
    static String resolvePodPath(String workspaceRoot, String logicalPath) {
        String normalized = normalizeLogicalPath(logicalPath);
        String resolved = normalized.isEmpty() ? workspaceRoot : workspaceRoot + "/" + normalized;
        if (!resolved.equals(workspaceRoot) && !resolved.startsWith(workspaceRoot + "/")) {
            throw SandboxException.accessDenied("Path escapes Kubernetes workspace root");
        }
        return resolved;
    }

    /** Rejects traversal, absolute, Windows drive/UNC, colon, and NUL-byte workspace paths. */
    static String normalizeLogicalPath(String logicalPath) {
        if (logicalPath != null && logicalPath.indexOf('\0') >= 0) {
            throw SandboxException.invalidPath("Sandbox path cannot contain NUL byte");
        }
        if (logicalPath == null || logicalPath.isEmpty() || ".".equals(logicalPath)) {
            return "";
        }
        String slashPath = logicalPath.replace('\\', '/');
        if (slashPath.startsWith("//?/") || slashPath.startsWith("//./")) {
            throw SandboxException.invalidPath("Device namespace paths are not allowed: " + logicalPath);
        }
        if (hasWindowsDrivePrefix(slashPath) || slashPath.startsWith("//") || slashPath.startsWith("/")) {
            throw SandboxException.invalidPath(
                    "Absolute, drive, or UNC paths are not allowed in Kubernetes workspace: " + logicalPath);
        }
        String[] parts = slashPath.split("/", -1);
        List<String> kept = new ArrayList<>(parts.length);
        for (String segment : parts) {
            if ("..".equals(segment)) {
                throw SandboxException.invalidPath(
                        "Parent directory traversal ('..') is not allowed: " + logicalPath);
            }
            if (segment.indexOf(':') >= 0) {
                throw SandboxException.invalidPath(
                        "Colon is not allowed in workspace path segment: " + logicalPath);
            }
            if (!segment.isEmpty() && !".".equals(segment)) {
                kept.add(segment);
            }
        }
        return String.join("/", kept);
    }

    private static String parentPodPath(String workspaceRoot, String normalizedLogical) {
        int lastSlash = normalizedLogical.lastIndexOf('/');
        if (lastSlash < 0) {
            return workspaceRoot;
        }
        return resolvePodPath(workspaceRoot, normalizedLogical.substring(0, lastSlash));
    }

    private List<String> execArgv(String scriptLiteral, String... args) {
        List<String> argv = new ArrayList<>(4 + args.length);
        argv.add("sh");
        argv.add("-c");
        argv.add(scriptLiteral);
        argv.add("--");
        for (String arg : args) {
            argv.add(arg);
        }
        return argv;
    }

    private KubernetesExecTransport.KubernetesExecResult runReadOnly(
            List<String> argv, int maxOutputBytes, CancellationToken token) {
        KubernetesExecTransport.KubernetesExecResult result = transport.exec(
                namespace,
                podName,
                containerName,
                argv,
                new byte[0],
                policy.commandTimeout(),
                maxOutputBytes,
                token);
        if (result.timedOut()) {
            throw SandboxException.commandTimeout(
                    "Kubernetes workspace file operation timed out after "
                            + result.duration().toMillis() + " ms",
                    null);
        }
        if (result.disconnected()) {
            throw SandboxException.ioFailure(
                    "Kubernetes Pod Exec disconnected during read operation", null);
        }
        return result;
    }

    private KubernetesExecTransport.KubernetesExecResult runMutating(
            String operation,
            String logical,
            List<String> argv,
            byte[] stdin,
            CancellationToken token) {
        String target = displayPath(logical);
        KubernetesExecTransport.KubernetesExecResult result;
        try {
            result = transport.exec(
                    namespace,
                    podName,
                    containerName,
                    argv,
                    stdin,
                    policy.commandTimeout(),
                    policy.maxCommandOutputBytes(),
                    token);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.CANCELLED) {
                onTaint.run();
                throw error;
            }
            onTaint.run();
            throw new ToolOutcomeUnknownException(
                    "Kubernetes workspace " + operation + " transport failure for '" + target
                            + "'; outcome is unknown",
                    error);
        } catch (UncheckedIOException error) {
            onTaint.run();
            throw new ToolOutcomeUnknownException(
                    "Kubernetes workspace " + operation + " I/O failure for '" + target
                            + "'; outcome is unknown",
                    error);
        }
        if (result.timedOut()) {
            onTaint.run();
            throw new ToolOutcomeUnknownException(
                    "Kubernetes workspace " + operation + " timed out after "
                            + result.duration().toMillis() + " ms for '" + target
                            + "'; outcome is unknown");
        }
        if (result.disconnected()) {
            onTaint.run();
            throw new ToolOutcomeUnknownException(
                    "Kubernetes Pod Exec disconnected during " + operation + " for '" + target
                            + "'; outcome is unknown");
        }
        return result;
    }

    private static RuntimeException mapExitFailure(
            String operation, String logical, KubernetesExecTransport.KubernetesExecResult result) {
        String target = displayPath(logical);
        switch (result.exitCode()) {
            case EXIT_NOT_FOUND -> {
                return SandboxException.notFound("Path does not exist: " + target);
            }
            case EXIT_ESCAPE -> {
                return SandboxException.accessDenied(
                        "Symbolic link escapes workspace root: " + target);
            }
            case EXIT_WRONG_TYPE -> {
                return SandboxException.invalidPath(
                        "Incompatible file type for " + operation + ": " + target);
            }
            case EXIT_TOO_LARGE -> {
                return SandboxException.limitExceeded("File exceeds maxReadBytes: " + target);
            }
            case EXIT_NOT_EMPTY -> {
                return SandboxException.invalidPath(
                        "Directory is not empty and cannot be deleted: " + target);
            }
            case EXIT_BYTE_MISMATCH -> {
                return SandboxException.ioFailure(
                        "Kubernetes workspace write byte count mismatch for '" + target + "'", null);
            }
            default -> {
                return SandboxException.ioFailure(
                        "Kubernetes workspace " + operation + " failed for '" + target
                                + "' (exitCode=" + result.exitCode() + "): "
                                + summarizeError(result.stderrUtf8()),
                        null);
            }
        }
    }

    private static DirectoryListing parseListing(String parentLogical, String output, int maxListEntries) {
        if (output.isEmpty() || output.charAt(output.length() - 1) != '\0') {
            throw SandboxException.ioFailure(
                    "Incomplete directory listing output from Kubernetes Pod", null);
        }
        List<FileInfo> entries = new ArrayList<>();
        String[] records = output.split("\0");
        boolean metaSeen = false;
        int metaScanned = 0;
        boolean metaTruncated = false;
        boolean localTruncated = false;
        for (String record : records) {
            if (record.isEmpty()) {
                continue;
            }
            if (record.startsWith("META\t")) {
                String[] meta = record.split("\t", -1);
                if (meta.length != 3) {
                    throw SandboxException.ioFailure(
                            "Malformed metadata record from Kubernetes Pod", null);
                }
                metaScanned = parseNonNegativeInt(meta[1], "scannedEntries");
                metaTruncated = "1".equals(meta[2]);
                metaSeen = true;
                continue;
            }
            String[] fields = record.split("\t", 4);
            if (fields.length != 4 || (!"D".equals(fields[0]) && !"F".equals(fields[0]))) {
                throw SandboxException.ioFailure(
                        "Malformed directory listing record from Kubernetes Pod", null);
            }
            boolean isDir = "D".equals(fields[0]);
            long size = isDir ? 0L : parseNonNegativeLong(fields[1], "size");
            long mtimeEpoch = parseNonNegativeLong(fields[2], "mtime");
            String name = fields[3];
            if (name.isEmpty() || ".".equals(name) || "..".equals(name)) {
                continue;
            }
            if (name.indexOf('/') >= 0 || name.indexOf('\\') >= 0 || name.indexOf(':') >= 0) {
                throw SandboxException.invalidPath(
                        "Kubernetes workspace entry name cannot be represented as a logical segment");
            }
            if (entries.size() >= maxListEntries) {
                localTruncated = true;
                continue;
            }
            String entryLogical = parentLogical.isEmpty() ? name : parentLogical + "/" + name;
            entries.add(new FileInfo(entryLogical, isDir, size, Instant.ofEpochSecond(mtimeEpoch)));
        }
        if (!metaSeen) {
            throw SandboxException.ioFailure(
                    "Incomplete directory listing output from Kubernetes Pod (missing metadata record)",
                    null);
        }
        entries.sort(Comparator.comparing(FileInfo::path));
        return new DirectoryListing(entries, metaScanned, metaTruncated || localTruncated);
    }

    private static FileInfo parseStatLine(String logical, String output) {
        String[] fields = output.trim().split("\t", 3);
        if (fields.length != 3) {
            throw SandboxException.ioFailure(
                    "Malformed stat metadata returned from Kubernetes Pod for '" + displayPath(logical) + "'",
                    null);
        }
        boolean isDir = "D".equals(fields[0]);
        long size = isDir ? 0L : parseNonNegativeLong(fields[1], "size");
        long mtimeEpoch = parseNonNegativeLong(fields[2], "mtime");
        return new FileInfo(displayPath(logical), isDir, size, Instant.ofEpochSecond(mtimeEpoch));
    }

    private static int parseNonNegativeInt(String raw, String fieldName) {
        try {
            long value = Long.parseLong(raw.trim());
            if (value < 0L || value > Integer.MAX_VALUE) {
                throw SandboxException.ioFailure(
                        "Invalid " + fieldName + " from Kubernetes Pod: " + raw, null);
            }
            return (int) value;
        } catch (NumberFormatException error) {
            throw SandboxException.ioFailure(
                    "Invalid numeric " + fieldName + " from Kubernetes Pod: " + raw, error);
        }
    }

    private static long parseNonNegativeLong(String raw, String fieldName) {
        try {
            return Math.max(0L, Long.parseLong(raw.trim()));
        } catch (NumberFormatException error) {
            throw SandboxException.ioFailure(
                    "Invalid numeric " + fieldName + " from Kubernetes Pod: " + raw, error);
        }
    }

    private static int cappedOutputBytes(long maxReadBytes) {
        long withHeadroom = maxReadBytes < Integer.MAX_VALUE - 1024L
                ? maxReadBytes + 1024L
                : Integer.MAX_VALUE;
        return (int) Math.min(Integer.MAX_VALUE, withHeadroom);
    }

    private static boolean hasWindowsDrivePrefix(String path) {
        if (path.length() < 2) {
            return false;
        }
        char first = path.charAt(0);
        boolean asciiLetter = (first >= 'A' && first <= 'Z') || (first >= 'a' && first <= 'z');
        return asciiLetter && path.charAt(1) == ':';
    }

    private static String detectMimeType(String logicalPath) {
        String name = logicalPath.toLowerCase(Locale.ROOT);
        if (name.endsWith(".json")) {
            return "application/json";
        }
        if (name.endsWith(".xml")) {
            return "application/xml";
        }
        if (name.endsWith(".md")) {
            return "text/markdown; charset=utf-8";
        }
        if (name.endsWith(".txt")
                || name.endsWith(".java")
                || name.endsWith(".yaml")
                || name.endsWith(".yml")
                || name.endsWith(".properties")
                || name.endsWith(".csv")
                || name.endsWith(".log")
                || name.endsWith(".sql")
                || name.endsWith(".toml")
                || name.endsWith(".sh")
                || name.endsWith(".py")
                || name.endsWith(".js")
                || name.endsWith(".ts")
                || name.endsWith(".html")
                || name.endsWith(".css")) {
            return FileContent.UTF8_TEXT_MIME_TYPE;
        }
        return FileContent.DEFAULT_MIME_TYPE;
    }

    private static CancellationToken safeToken(CancellationToken cancellation) {
        return cancellation == null ? CancellationToken.none() : cancellation;
    }

    private static String displayPath(String logical) {
        return logical == null || logical.isEmpty() ? "." : logical;
    }

    private static String summarizeError(String stderr) {
        if (stderr == null) {
            return "";
        }
        String trimmed = stderr.trim();
        return trimmed.length() > 512 ? trimmed.substring(0, 512) + "..." : trimmed;
    }
}
