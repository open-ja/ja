/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox;

import io.github.kongweiguang.ja.agent.tool.ToolOutcomeUnknownException;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.sandbox.file.DirectoryListing;
import io.github.kongweiguang.ja.sandbox.file.FileContent;
import io.github.kongweiguang.ja.sandbox.file.FileInfo;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Shared POSIX shell scripts, path confinement, output parsing, and CRUD orchestration for
 * container- and pod-backed {@link SandboxFiles} implementations.
 *
 * <p>Every script is a constant literal that accepts user-controlled paths exclusively as quoted
 * positional parameters after {@code --}, eliminating shell interpolation. File payloads travel
 * over raw stdin/stdout streams. Directory enumeration uses bounded {@code find -exec ... \;}
 * with {@code -o -quit} and a status pipe fd rather than unbounded shell glob expansion, ensuring
 * read-only root filesystems remain supported and large directories cannot exhaust memory or argv
 * limits.
 *
 * @author kongweiguang
 */
public final class PosixSandboxFileSupport {
    /** Exit status returned when a target path does not exist. */
    public static final int EXIT_NOT_FOUND = 44;
    /** Exit status returned when confinement or symlink resolution escapes workspace root. */
    public static final int EXIT_ESCAPE = 45;
    /** Exit status returned when entry type (e.g., FIFO, dir, non-regular file) is incompatible. */
    public static final int EXIT_WRONG_TYPE = 46;
    /** Exit status returned when a file exceeds {@link SandboxPolicy#maxReadBytes()}. */
    public static final int EXIT_TOO_LARGE = 47;
    /** Exit status returned when deleting a non-empty directory. */
    public static final int EXIT_NOT_EMPTY = 48;
    /** Exit status returned when stdin byte count does not match the expected payload length. */
    public static final int EXIT_BYTE_MISMATCH = 49;
    /** Exit status returned on internal listing/I/O errors. */
    public static final int EXIT_IO_ERROR = 50;

    /** Fixed POSIX script: unconditionally verifies confinement and prints {@code kind\tsize\tmtime}. */
    public static final String STAT_SCRIPT =
            "set -eu\n"
                    + "target=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "if [ ! -e \"$target\" ] && [ ! -L \"$target\" ]; then exit 44; fi\n"
                    + "real=$(readlink -f -- \"$target\" 2>/dev/null) || exit 45\n"
                    + "case \"$real\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "if [ -d \"$target\" ]; then kind=D; size=0; elif [ -p \"$target\" ] || [ ! -f \"$target\" ]; then exit 46; else kind=F; size=$(stat -L -c %s -- \"$target\" 2>/dev/null || wc -c < \"$target\" | tr -d ' '); fi\n"
                    + "mtime=$(stat -c %Y -- \"$target\" 2>/dev/null || date -r \"$target\" +%s 2>/dev/null || echo 0)\n"
                    + "printf '%s\\t%s\\t%s\\n' \"$kind\" \"$size\" \"$mtime\"\n";

    /**
     * Fixed POSIX script: enumerates raw direct child paths synchronously via {@code find -exec ... \;}
     * (never unbounded {@code {} +} batching or shell glob expansion), stops {@code find}
     * immediately via {@code -o -quit} once the consumer breaks, and propagates producer exit errors
     * through a dedicated status fd without temporary files (supporting read-only root filesystems).
     *
     * <p>The producer performs zero {@code readlink}, confinement, or {@code stat} calls and only
     * streams backslash/newline-escaped raw entry paths across the internal pipe. The consumer
     * enforces {@code max_scan} ({@code $4}) and {@code max_list} ({@code $3}) before unescaping or
     * invoking any metadata syscall on a lookahead entry, preserving trailing newlines when
     * capturing {@code readlink -f} results via sentinel suffixing.
     */
    public static final String LIST_SCRIPT =
            "set -eu\n"
                    + "dir=\"$1\"\n"
                    + "root=\"$2\"\n"
                    + "max_list=\"$3\"\n"
                    + "max_scan=\"$4\"\n"
                    + "if [ ! -e \"$dir\" ] && [ ! -L \"$dir\" ]; then exit 44; fi\n"
                    + "if [ ! -d \"$dir\" ]; then exit 46; fi\n"
                    + "nl='\n'\n"
                    + "bs='\\'\n"
                    + "real_dir_s=$(readlink -f -- \"$dir\" 2>/dev/null && printf x) || exit 45\n"
                    + "real_dir=${real_dir_s%x}\n"
                    + "real_dir=${real_dir%\"$nl\"}\n"
                    + "case \"$real_dir\" in \"$root\"|\"$root\"/*) ;; *) exit 45 ;; esac\n"
                    + "prefix=\"${real_dir%/}\"\n"
                    + "exec 3>&1\n"
                    + "status=$(\n"
                    + "  exec 4>&1\n"
                    + "  {\n"
                    + "    rc=0\n"
                    + "    find \"$prefix/.\" ! -name . -prune \\( -exec sh -c '\n"
                    + "      trap \"\" PIPE\n"
                    + "      entry=\"$1\"\n"
                    + "      nl=\"\n\"\n"
                    + "      bs=\"\\\\\"\n"
                    + "      case \"$entry\" in\n"
                    + "        *\"$bs\"*|*\"$nl\"*)\n"
                    + "          rest=\"$entry\"; out=\"\"\n"
                    + "          while :; do\n"
                    + "            case \"$rest\" in\n"
                    + "              *\"$bs\"*) head=${rest%%\"$bs\"*}; out=\"${out}${head}${bs}${bs}\"; rest=${rest#*\"$bs\"} ;;\n"
                    + "              *) out=\"${out}${rest}\"; break ;;\n"
                    + "            esac\n"
                    + "          done\n"
                    + "          rest=\"$out\"; out=\"\"\n"
                    + "          while :; do\n"
                    + "            case \"$rest\" in\n"
                    + "              *\"$nl\"*) head=${rest%%\"$nl\"*}; out=\"${out}${head}${bs}n\"; rest=${rest#*\"$nl\"} ;;\n"
                    + "              *) out=\"${out}${rest}\"; break ;;\n"
                    + "            esac\n"
                    + "          done\n"
                    + "          ;;\n"
                    + "        *) out=\"$entry\" ;;\n"
                    + "      esac\n"
                    + "      printf \"%s\\n\" \"$out\" 2>/dev/null || exit 1\n"
                    + "    ' _ {} \\; -o -quit \\) 3>&- || rc=$?\n"
                    + "    printf 'P:%s\\n' \"$rc\" >&4\n"
                    + "  } | {\n"
                    + "    scanned=0\n"
                    + "    accepted=0\n"
                    + "    truncated=0\n"
                    + "    while IFS= read -r enc; do\n"
                    + "      if [ \"$scanned\" -ge \"$max_scan\" ] || [ \"$accepted\" -ge \"$max_list\" ]; then\n"
                    + "        truncated=1\n"
                    + "        break\n"
                    + "      fi\n"
                    + "      scanned=$((scanned + 1))\n"
                    + "      case \"$enc\" in\n"
                    + "        *\"$bs\"*)\n"
                    + "          rest=\"$enc\"; entry=\"\"\n"
                    + "          while :; do\n"
                    + "            case \"$rest\" in\n"
                    + "              *\"$bs\"*)\n"
                    + "                head=${rest%%\"$bs\"*}\n"
                    + "                tail=${rest#*\"$bs\"}\n"
                    + "                case \"$tail\" in\n"
                    + "                  n*) entry=\"${entry}${head}${nl}\"; rest=${tail#n} ;;\n"
                    + "                  \"$bs\"*) entry=\"${entry}${head}${bs}\"; rest=${tail#\"$bs\"} ;;\n"
                    + "                  *) entry=\"${entry}${head}${bs}${tail}\"; break ;;\n"
                    + "                esac\n"
                    + "                ;;\n"
                    + "              *) entry=\"${entry}${rest}\"; break ;;\n"
                    + "            esac\n"
                    + "          done\n"
                    + "          ;;\n"
                    + "        *) entry=\"$enc\" ;;\n"
                    + "      esac\n"
                    + "      if ! real_entry_s=$(readlink -f -- \"$entry\" 2>/dev/null && printf x); then\n"
                    + "        continue\n"
                    + "      fi\n"
                    + "      real_entry=${real_entry_s%x}\n"
                    + "      real_entry=${real_entry%\"$nl\"}\n"
                    + "      case \"$real_entry\" in \"$root\"|\"$root\"/*) ;; *) continue ;; esac\n"
                    + "      [ -e \"$entry\" ] || continue\n"
                    + "      name=${entry##*/}\n"
                    + "      if [ -d \"$entry\" ]; then\n"
                    + "        kind=D; size=0\n"
                    + "      else\n"
                    + "        kind=F; size=$(stat -c %s -- \"$real_entry\" 2>/dev/null || wc -c < \"$real_entry\" 2>/dev/null | tr -d ' ' || echo 0)\n"
                    + "      fi\n"
                    + "      mtime=$(stat -c %Y -- \"$entry\" 2>/dev/null || date -r \"$entry\" +%s 2>/dev/null || echo 0)\n"
                    + "      printf '%s\\t%s\\t%s\\t%s\\0' \"$kind\" \"$size\" \"$mtime\" \"$name\" >&3\n"
                    + "      accepted=$((accepted + 1))\n"
                    + "    done\n"
                    + "    exec <&-\n"
                    + "    printf 'C:%s:%s\\n' \"$scanned\" \"$truncated\" >&4\n"
                    + "  }\n"
                    + ") || exit 50\n"
                    + "exec 3>&-\n"
                    + "producer_rc=''\n"
                    + "consumer_seen=0\n"
                    + "scanned=0\n"
                    + "truncated=0\n"
                    + "while IFS= read -r line; do\n"
                    + "  case \"$line\" in\n"
                    + "    P:*) producer_rc=${line#P:} ;;\n"
                    + "    C:*)\n"
                    + "      rest=${line#C:}\n"
                    + "      scanned=${rest%%:*}\n"
                    + "      truncated=${rest#*:}\n"
                    + "      consumer_seen=1\n"
                    + "      ;;\n"
                    + "  esac\n"
                    + "done <<EOF\n"
                    + "$status\n"
                    + "EOF\n"
                    + "if [ \"$consumer_seen\" -ne 1 ] || [ -z \"$producer_rc\" ]; then exit 50; fi\n"
                    + "if [ \"$truncated\" -eq 0 ] && [ \"$producer_rc\" -ne 0 ]; then exit 50; fi\n"
                    + "if [ \"$truncated\" -eq 1 ] && [ \"$producer_rc\" -ne 0 ] && [ \"$producer_rc\" -ne 141 ]; then exit 50; fi\n"
                    + "printf 'META\\t%s\\t%s\\0' \"$scanned\" \"$truncated\"\n";

    /** Fixed POSIX script: verifies confinement, regular-file type, and byte budget before streaming. */
    public static final String READ_SCRIPT =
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

    /**
     * Fixed POSIX script: verifies ancestor confinement, buffers stdin to a sibling temp file,
     * checks exact byte count against {@code $4}, and atomically replaces the target.
     */
    public static final String WRITE_SCRIPT =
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

    /**
     * Fixed POSIX script: verifies parent confinement unconditionally first before inspecting or
     * deleting a confined file, symlink, or empty directory.
     */
    public static final String DELETE_SCRIPT =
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

    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final int MAX_STDERR_CHARS = 512;
    private static final Set<String> TEXT_EXTENSIONS = Set.of(
            ".txt", ".java", ".yaml", ".yml", ".properties", ".csv", ".log",
            ".sql", ".toml", ".sh", ".py", ".js", ".ts", ".html", ".css");

    private final String label;
    private final String workspaceRoot;
    private final SandboxPolicy policy;
    private final RawExec rawExec;
    private final Predicate<JaException> ambiguousFailure;
    private final Runnable onMutatingFailure;

    /** Creates a reusable CRUD helper bound to one backend's workspace root and transport adapter. */
    public PosixSandboxFileSupport(
            String label,
            String workspaceRoot,
            SandboxPolicy policy,
            RawExec rawExec,
            Predicate<JaException> ambiguousFailure,
            Runnable onMutatingFailure) {
        this.label = Objects.requireNonNull(label, "label");
        this.workspaceRoot = Objects.requireNonNull(workspaceRoot, "workspaceRoot");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.rawExec = Objects.requireNonNull(rawExec, "rawExec");
        this.ambiguousFailure = Objects.requireNonNull(ambiguousFailure, "ambiguousFailure");
        this.onMutatingFailure = onMutatingFailure;
    }

    /** Normalized transport outcome consumed by shared CRUD orchestration. */
    public record ExecOutcome(
            int exitCode,
            byte[] stdout,
            String stdoutUtf8,
            String stderrUtf8,
            boolean timedOut,
            boolean disconnected,
            boolean truncated,
            Duration duration,
            String stdinError) {
        /** Defensively clones raw stdout bytes so callers cannot mutate shared snapshots. */
        public ExecOutcome {
            stdout = stdout == null ? EMPTY_BYTES : stdout.clone();
            stdoutUtf8 = stdoutUtf8 == null ? "" : stdoutUtf8;
            stderrUtf8 = stderrUtf8 == null ? "" : stderrUtf8;
            duration = duration == null ? Duration.ZERO : duration;
        }

        /** Returns a defensive copy of the raw stdout bytes. */
        @Override
        public byte[] stdout() {
            return stdout.clone();
        }

        /** Returns whether stdin delivery reported an error during a mutating execution. */
        public boolean hasStdinError() {
            return stdinError != null && !stdinError.isEmpty();
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof ExecOutcome that)) {
                return false;
            }
            return exitCode == that.exitCode
                    && timedOut == that.timedOut
                    && disconnected == that.disconnected
                    && truncated == that.truncated
                    && Arrays.equals(stdout, that.stdout)
                    && stdoutUtf8.equals(that.stdoutUtf8)
                    && stderrUtf8.equals(that.stderrUtf8)
                    && duration.equals(that.duration)
                    && Objects.equals(stdinError, that.stdinError);
        }

        @Override
        public int hashCode() {
            int result = Integer.hashCode(exitCode);
            result = 31 * result + Arrays.hashCode(stdout);
            result = 31 * result + stdoutUtf8.hashCode();
            result = 31 * result + stderrUtf8.hashCode();
            result = 31 * result + Boolean.hashCode(timedOut);
            result = 31 * result + Boolean.hashCode(disconnected);
            result = 31 * result + Boolean.hashCode(truncated);
            result = 31 * result + duration.hashCode();
            return 31 * result + Objects.hashCode(stdinError);
        }

        @Override
        public String toString() {
            return "ExecOutcome[exitCode=" + exitCode
                    + ", stdoutBytes=" + stdout.length
                    + ", timedOut=" + timedOut
                    + ", disconnected=" + disconnected
                    + ", truncated=" + truncated
                    + ", hasStdinError=" + hasStdinError() + "]";
        }
    }

    /** Low-level transport callback invoked with a constant script and positional arguments. */
    @FunctionalInterface
    public interface RawExec {
        /** Executes one POSIX shell script with optional stdin and output cap. */
        ExecOutcome exec(
                boolean interactiveStdin,
                String scriptLiteral,
                byte[] stdin,
                int maxOutputBytes,
                CancellationToken token,
                String... args);
    }

    /** Lists direct entries inside {@code path} along with explicit scan and truncation metadata. */
    public DirectoryListing listWithMetadata(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path, label);
        String target = toAbsolutePath(workspaceRoot, logical, label);
        ExecOutcome result = runReadOnly(
                LIST_SCRIPT,
                policy.maxCommandOutputBytes(),
                token,
                target,
                workspaceRoot,
                Integer.toString(policy.maxListEntries()),
                Integer.toString(policy.maxScannedEntries()));
        if (result.exitCode() != 0) {
            throw mapExitFailure("list", logical, result.exitCode(), result.stderrUtf8(), label);
        }
        if (result.truncated()) {
            throw SandboxException.ioFailure(
                    label + " workspace directory listing truncated for '" + displayPath(logical) + "'",
                    null);
        }
        return parseListing(logical, result.stdoutUtf8(), policy.maxListEntries(), label);
    }

    /** Reads a regular file enforcing {@link SandboxPolicy#maxReadBytes()} remotely and locally. */
    public FileContent read(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path, label);
        if (logical.isEmpty()) {
            throw SandboxException.invalidPath("Cannot read workspace root directory as a file");
        }
        String target = toAbsolutePath(workspaceRoot, logical, label);
        ExecOutcome result = runReadOnly(
                READ_SCRIPT,
                cappedOutputBytes(policy.maxReadBytes()),
                token,
                target,
                workspaceRoot,
                Long.toString(policy.maxReadBytes()));
        if (result.exitCode() != 0) {
            throw mapExitFailure("read", logical, result.exitCode(), result.stderrUtf8(), label);
        }
        byte[] bytes = result.stdout();
        if (result.truncated() || bytes.length > policy.maxReadBytes()) {
            throw SandboxException.limitExceeded(
                    "File '" + logical + "' exceeds maxReadBytes (" + policy.maxReadBytes() + ")");
        }
        return FileContent.ofBytes(bytes, detectMimeType(logical));
    }

    /** Writes raw payload bytes atomically over stdin, creating missing parent directories. */
    public FileInfo write(String path, FileContent content, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        Objects.requireNonNull(content, "content");
        if (content.sizeBytes() > policy.maxWriteBytes()) {
            throw SandboxException.limitExceeded(
                    "Payload size (" + content.sizeBytes()
                            + " bytes) exceeds maxWriteBytes (" + policy.maxWriteBytes() + ")");
        }
        String logical = normalizeLogicalPath(path, label);
        if (logical.isEmpty()) {
            throw SandboxException.invalidPath("Cannot write directly to workspace root");
        }
        String target = toAbsolutePath(workspaceRoot, logical, label);
        String parent = parentAbsolutePath(workspaceRoot, logical, label);
        byte[] payload = content.content();
        ExecOutcome result = runMutating(
                "write",
                logical,
                true,
                WRITE_SCRIPT,
                payload,
                token,
                target,
                workspaceRoot,
                parent,
                Integer.toString(payload.length));
        if (result.hasStdinError()) {
            if (isDeterministicFileExit(result.exitCode())) {
                throw mapExitFailure("write", logical, result.exitCode(), result.stderrUtf8(), label);
            }
            if (result.exitCode() == 0) {
                throw new ToolOutcomeUnknownException(
                        label + " workspace write encountered stdin error for '" + logical
                                + "' despite exitCode=0; outcome is unknown: " + result.stdinError());
            }
            throw SandboxException.ioFailure(
                    label + " workspace write failed sending stdin for '" + logical
                            + "' (exitCode=" + result.exitCode() + "): " + result.stdinError(),
                    null);
        }
        if (result.exitCode() != 0) {
            throw mapExitFailure("write", logical, result.exitCode(), result.stderrUtf8(), label);
        }
        return parseStatLine(logical, result.stdoutUtf8(), label);
    }

    /** Deletes a confined file, symlink, or empty directory; missing targets return {@code false}. */
    public boolean delete(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path, label);
        if (logical.isEmpty()) {
            throw SandboxException.accessDenied("Cannot delete workspace root directory");
        }
        String target = toAbsolutePath(workspaceRoot, logical, label);
        String parent = parentAbsolutePath(workspaceRoot, logical, label);
        ExecOutcome result = runMutating(
                "delete", logical, false, DELETE_SCRIPT, EMPTY_BYTES, token, target, workspaceRoot, parent);
        if (result.exitCode() == EXIT_NOT_FOUND) {
            return false;
        }
        if (result.exitCode() != 0) {
            throw mapExitFailure("delete", logical, result.exitCode(), result.stderrUtf8(), label);
        }
        return true;
    }

    /** Returns metadata for a confined entry, or {@link Optional#empty()} when absent. */
    public Optional<FileInfo> stat(String path, CancellationToken cancellation) {
        CancellationToken token = safeToken(cancellation);
        token.throwIfCancelled();
        String logical = normalizeLogicalPath(path, label);
        String target = toAbsolutePath(workspaceRoot, logical, label);
        ExecOutcome result = runReadOnly(
                STAT_SCRIPT, policy.maxCommandOutputBytes(), token, target, workspaceRoot);
        if (result.exitCode() == EXIT_NOT_FOUND) {
            return Optional.empty();
        }
        if (result.exitCode() != 0) {
            throw mapExitFailure("stat", logical, result.exitCode(), result.stderrUtf8(), label);
        }
        return Optional.of(parseStatLine(logical, result.stdoutUtf8(), label));
    }

    private ExecOutcome runReadOnly(
            String scriptLiteral, int maxOutputBytes, CancellationToken token, String... args) {
        ExecOutcome result = rawExec.exec(false, scriptLiteral, EMPTY_BYTES, maxOutputBytes, token, args);
        if (result.timedOut()) {
            throw SandboxException.commandTimeout(
                    label + " workspace file operation timed out after "
                            + result.duration().toMillis() + " ms",
                    null);
        }
        if (result.disconnected()) {
            throw SandboxException.ioFailure(
                    label + " workspace exec disconnected during read operation", null);
        }
        return result;
    }

    /** Classifies post-dispatch timeout, disconnect, and transport failures as unknown outcome. */
    private ExecOutcome runMutating(
            String operation,
            String logical,
            boolean interactiveStdin,
            String scriptLiteral,
            byte[] stdin,
            CancellationToken token,
            String... args) {
        String target = displayPath(logical);
        ExecOutcome result;
        try {
            result = rawExec.exec(
                    interactiveStdin, scriptLiteral, stdin, policy.maxCommandOutputBytes(), token, args);
        } catch (JaException error) {
            if (onMutatingFailure != null) {
                onMutatingFailure.run();
            }
            if (ambiguousFailure.test(error)) {
                throw new ToolOutcomeUnknownException(
                        label + " workspace " + operation + " transport failure for '" + target
                                + "'; outcome is unknown",
                        error);
            }
            throw error;
        } catch (UncheckedIOException error) {
            if (onMutatingFailure != null) {
                onMutatingFailure.run();
            }
            throw new ToolOutcomeUnknownException(
                    label + " workspace " + operation + " I/O failure for '" + target
                            + "'; outcome is unknown",
                    error);
        }
        if (result.timedOut()) {
            if (onMutatingFailure != null) {
                onMutatingFailure.run();
            }
            throw new ToolOutcomeUnknownException(
                    label + " workspace " + operation + " timed out after "
                            + result.duration().toMillis() + " ms for '" + target
                            + "'; outcome is unknown");
        }
        if (result.disconnected()) {
            if (onMutatingFailure != null) {
                onMutatingFailure.run();
            }
            throw new ToolOutcomeUnknownException(
                    label + " connection lost during " + operation + " for '" + target
                            + "' (exitCode=" + result.exitCode() + "); outcome is unknown: "
                            + summarizeError(result.stderrUtf8()));
        }
        return result;
    }

    /** Resolves and confines a logical workspace path strictly under {@code workspaceRoot}. */
    public static String resolvePath(String workspaceRoot, String logicalPath, String label) {
        return toAbsolutePath(workspaceRoot, normalizeLogicalPath(logicalPath, label), label);
    }

    /** Validates and normalizes a workspace-logical path to a forward-slash relative string. */
    public static String normalizeLogicalPath(String logicalPath, String label) {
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
                    "Absolute, drive, or UNC paths are not allowed in " + label + " workspace: " + logicalPath);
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

    /** Computes the parent directory in Java so scripts never strip trailing newlines via {@code dirname}. */
    public static String parentAbsolutePath(
            String workspaceRoot, String normalizedLogical, String label) {
        int lastSlash = normalizedLogical.lastIndexOf('/');
        return lastSlash < 0
                ? workspaceRoot
                : toAbsolutePath(workspaceRoot, normalizedLogical.substring(0, lastSlash), label);
    }

    /** Builds a {@code sh -c <script> -- <args...>} invocation appended after {@code prefix}. */
    public static List<String> buildShellArgv(
            List<String> prefix, String scriptLiteral, String... args) {
        List<String> argv = new ArrayList<>(prefix.size() + 4 + args.length);
        argv.addAll(prefix);
        argv.add("sh");
        argv.add("-c");
        argv.add(scriptLiteral);
        argv.add("--");
        for (String arg : args) {
            argv.add(arg);
        }
        return argv;
    }

    /** Returns whether {@code exitCode} corresponds to a deterministic script validation failure. */
    public static boolean isDeterministicFileExit(int exitCode) {
        return exitCode >= EXIT_NOT_FOUND && exitCode <= EXIT_BYTE_MISMATCH;
    }

    /** Maps a non-zero POSIX script exit status onto the appropriate {@link SandboxException}. */
    public static RuntimeException mapExitFailure(
            String operation, String logical, int exitCode, String stderrUtf8, String label) {
        String target = displayPath(logical);
        return switch (exitCode) {
            case EXIT_NOT_FOUND -> SandboxException.notFound("Path does not exist: " + target);
            case EXIT_ESCAPE -> SandboxException.accessDenied(
                    "Symbolic link escapes workspace root: " + target);
            case EXIT_WRONG_TYPE -> SandboxException.invalidPath(
                    "Incompatible file type for " + operation + ": " + target);
            case EXIT_TOO_LARGE -> SandboxException.limitExceeded(
                    "File exceeds maxReadBytes: " + target);
            case EXIT_NOT_EMPTY -> SandboxException.invalidPath(
                    "Directory is not empty and cannot be deleted: " + target);
            case EXIT_BYTE_MISMATCH -> SandboxException.ioFailure(
                    label + " workspace write byte count mismatch for '" + target
                            + "'; target file was not overwritten",
                    null);
            case EXIT_IO_ERROR -> SandboxException.ioFailure(
                    label + " workspace " + operation + " failed for '" + target
                            + "': " + summarizeError(stderrUtf8),
                    null);
            default -> SandboxException.ioFailure(
                    label + " workspace " + operation + " failed for '" + target
                            + "' (exitCode=" + exitCode + "): " + summarizeError(stderrUtf8),
                    null);
        };
    }

    /** Decodes the lossless NUL-delimited listing emitted by {@link #LIST_SCRIPT}. */
    public static DirectoryListing parseListing(
            String parentLogical, String output, int maxListEntries, String label) {
        if (output.isEmpty() || output.charAt(output.length() - 1) != '\0') {
            throw SandboxException.ioFailure(
                    "Incomplete directory listing output from " + label + " (missing NUL-terminated metadata)",
                    null);
        }
        List<FileInfo> entries = new ArrayList<>();
        int rawEntries = 0;
        boolean metaSeen = false;
        int metaScanned = 0;
        boolean metaTruncated = false;
        boolean localTruncated = false;
        for (String record : output.split("\0")) {
            if (record.isEmpty()) {
                continue;
            }
            if (metaSeen) {
                throw SandboxException.ioFailure(
                        "Unexpected record after metadata trailer in " + label + " directory listing",
                        null);
            }
            if (record.startsWith("META\t")) {
                String[] meta = record.split("\t", -1);
                if (meta.length != 3 || (!"0".equals(meta[2]) && !"1".equals(meta[2]))) {
                    throw SandboxException.ioFailure(
                            "Malformed metadata record from " + label, null);
                }
                metaScanned = parseNonNegativeInt(meta[1], "scannedEntries", label);
                metaTruncated = "1".equals(meta[2]);
                metaSeen = true;
                continue;
            }
            String[] fields = record.split("\t", 4);
            if (fields.length != 4 || (!"D".equals(fields[0]) && !"F".equals(fields[0]))) {
                throw SandboxException.ioFailure(
                        "Malformed directory listing record from " + label, null);
            }
            boolean isDir = "D".equals(fields[0]);
            long size = isDir ? 0L : parseNonNegativeLong(fields[1], "size", label);
            long mtimeEpoch = parseNonNegativeLong(fields[2], "mtime", label);
            String name = fields[3];
            if (name.isEmpty() || ".".equals(name) || "..".equals(name)) {
                continue;
            }
            validateRepresentableListingName(name, label);
            rawEntries++;
            if (entries.size() >= maxListEntries) {
                localTruncated = true;
                continue;
            }
            String entryLogical = parentLogical.isEmpty() ? name : parentLogical + "/" + name;
            entries.add(new FileInfo(entryLogical, isDir, size, Instant.ofEpochSecond(mtimeEpoch)));
        }
        if (!metaSeen) {
            throw SandboxException.ioFailure(
                    "Incomplete directory listing output from " + label + " (missing metadata record)",
                    null);
        }
        if (metaScanned < rawEntries) {
            throw SandboxException.ioFailure(
                    "Inconsistent " + label + " directory listing metadata: scannedEntries="
                            + metaScanned + " < entries=" + rawEntries,
                    null);
        }
        entries.sort(Comparator.comparing(FileInfo::path));
        return new DirectoryListing(entries, metaScanned, metaTruncated || localTruncated);
    }

    /** Rejects POSIX names that would alias another slash-separated workspace path. */
    public static void validateRepresentableListingName(String name, String label) {
        if (name.indexOf('\\') >= 0
                || name.indexOf(':') >= 0
                || name.indexOf('\0') >= 0
                || name.indexOf('/') >= 0) {
            throw SandboxException.invalidPath(
                    label + " workspace entry name cannot be represented unambiguously as a workspace logical path");
        }
    }

    /** Parses a single {@code kind\tsize\tmtime} line emitted by {@link #STAT_SCRIPT} or {@link #WRITE_SCRIPT}. */
    public static FileInfo parseStatLine(String logical, String output, String label) {
        String[] fields = output.trim().split("\t", 3);
        if (fields.length != 3) {
            throw SandboxException.ioFailure(
                    "Malformed stat metadata returned from " + label + " for '"
                            + displayPath(logical) + "'",
                    null);
        }
        boolean isDir = "D".equals(fields[0]);
        long size = isDir ? 0L : parseNonNegativeLong(fields[1], "size", label);
        long mtimeEpoch = parseNonNegativeLong(fields[2], "mtime", label);
        return new FileInfo(displayPath(logical), isDir, size, Instant.ofEpochSecond(mtimeEpoch));
    }

    /** Computes an integer output buffer cap with modest headroom above {@code maxReadBytes}. */
    public static int cappedOutputBytes(long maxReadBytes) {
        return (int) Math.min(
                Integer.MAX_VALUE,
                maxReadBytes < Integer.MAX_VALUE - 1024L ? maxReadBytes + 1024L : Integer.MAX_VALUE);
    }

    /** Infers a media type hint from the file extension for known text and structured formats. */
    public static String detectMimeType(String logicalPath) {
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
        int dot = name.lastIndexOf('.');
        if (dot >= 0 && TEXT_EXTENSIONS.contains(name.substring(dot))) {
            return FileContent.UTF8_TEXT_MIME_TYPE;
        }
        return FileContent.DEFAULT_MIME_TYPE;
    }

    /** Returns a non-null cancellation token defaulting to {@link CancellationToken#none()}. */
    public static CancellationToken safeToken(CancellationToken cancellation) {
        return cancellation == null ? CancellationToken.none() : cancellation;
    }

    /** Renders empty logical paths as {@code "."} for user-facing metadata and diagnostics. */
    public static String displayPath(String logical) {
        return logical == null || logical.isEmpty() ? "." : logical;
    }

    /** Trims and bounds stderr excerpts appended to workspace error messages. */
    public static String summarizeError(String stderr) {
        if (stderr == null) {
            return "";
        }
        String trimmed = stderr.trim();
        return trimmed.length() > MAX_STDERR_CHARS
                ? trimmed.substring(0, MAX_STDERR_CHARS) + "..."
                : trimmed;
    }

    private static String toAbsolutePath(String workspaceRoot, String normalizedLogical, String label) {
        String resolved = normalizedLogical.isEmpty()
                ? workspaceRoot
                : workspaceRoot + "/" + normalizedLogical;
        if (!resolved.equals(workspaceRoot) && !resolved.startsWith(workspaceRoot + "/")) {
            throw SandboxException.accessDenied("Path escapes " + label + " workspace root");
        }
        return resolved;
    }

    private static int parseNonNegativeInt(String raw, String fieldName, String label) {
        try {
            long value = Long.parseLong(raw.trim());
            if (value < 0L || value > Integer.MAX_VALUE) {
                throw SandboxException.ioFailure(
                        "Invalid " + fieldName + " from " + label + ": " + raw, null);
            }
            return (int) value;
        } catch (NumberFormatException error) {
            throw SandboxException.ioFailure(
                    "Invalid numeric " + fieldName + " from " + label + ": " + raw, error);
        }
    }

    private static long parseNonNegativeLong(String raw, String fieldName, String label) {
        try {
            return Math.max(0L, Long.parseLong(raw.trim()));
        } catch (NumberFormatException error) {
            throw SandboxException.ioFailure(
                    "Invalid numeric " + fieldName + " from " + label + ": " + raw, error);
        }
    }

    private static boolean hasWindowsDrivePrefix(String path) {
        if (path.length() < 2) {
            return false;
        }
        char first = path.charAt(0);
        boolean asciiLetter = (first >= 'A' && first <= 'Z') || (first >= 'a' && first <= 'z');
        return asciiLetter && path.charAt(1) == ':';
    }
}
