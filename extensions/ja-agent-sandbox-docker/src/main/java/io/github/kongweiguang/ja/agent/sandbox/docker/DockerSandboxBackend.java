/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.docker;

import io.github.kongweiguang.ja.agent.workspace.WorkspaceException;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxBackend;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxCreateRequest;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSession;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSessionIdentity;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxState;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link SandboxBackend} provisioning hardened Docker containers via the {@code docker} CLI.
 *
 * <p>Preserves every historical Docker hardening flag ({@code --cap-drop=ALL},
 * {@code --security-opt=no-new-privileges:true}, {@code --network}, {@code --pids-limit},
 * {@code --cpus}, {@code --memory}, optional {@code --read-only} + bounded {@code tmpfs} mounts,
 * and {@code ja.*} isolation labels) while delegating locking, quotas, idle TTL, and policy drift
 * checks to {@code ManagedSandboxWorkspaceProvider}.
 *
 * @author kongweiguang
 */
public final class DockerSandboxBackend implements SandboxBackend {
    public static final String BACKEND_TYPE = "docker";

    private static final Logger LOG = LoggerFactory.getLogger(DockerSandboxBackend.class);
    private static final String KEEP_ALIVE_SCRIPT = "trap 'exit 0' TERM INT; while :; do sleep 3600; done";
    private static final String LIST_FORMAT =
            "{{.ID}}\t{{.Names}}\t{{.Label \"ja.namespace\"}}\t{{.Label \"ja.owner\"}}\t{{.Label \"ja.session.hash\"}}\t{{.State}}";
    private static final int NAME_HASH_HEX_LENGTH = 32;
    private static final int EPHEMERAL_HASH_HEX_LENGTH = 24;
    private static final int INSTANCE_ID_LENGTH = 8;
    private static final int CONTAINER_ID_MAX_OUTPUT_BYTES = 4096;
    private static final Pattern SAFE_CONTAINER_ID = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$");

    private final DockerSandboxOptions options;
    private final DockerCliRunner cliRunner;
    private final String providerInstanceId;
    private final AtomicLong containerCounter = new AtomicLong();
    private final Object pendingLock = new Object();
    private final Set<String> pendingCreateRemovals = new LinkedHashSet<>();

    /** Creates a backend backed by {@link ProcessDockerCliRunner}. */
    public DockerSandboxBackend(DockerSandboxOptions options) {
        this(options, new ProcessDockerCliRunner());
    }

    /** Creates a backend backed by a caller-supplied {@link DockerCliRunner}. */
    public DockerSandboxBackend(DockerSandboxOptions options, DockerCliRunner cliRunner) {
        this.options = Objects.requireNonNull(options, "options");
        this.cliRunner = Objects.requireNonNull(cliRunner, "cliRunner");
        this.providerInstanceId = newInstanceId();
    }

    /** Returns {@value #BACKEND_TYPE}. */
    @Override
    public String backendType() {
        return BACKEND_TYPE;
    }

    /** Returns the immutable sandbox options governing this backend. */
    public DockerSandboxOptions options() {
        return options;
    }

    /** Returns the unique instance identifier embedded in owned container names and labels. */
    String providerInstanceId() {
        return providerInstanceId;
    }

    /**
     * Launches a detached, hardened container for {@code request} and returns a live session.
     *
     * <p>When {@code docker run} fails ambiguously (timeout, daemon disconnect, nonzero exit, or
     * truncated output), cleanup targets only the unique container name generated for this attempt
     * and keeps that name in {@code pendingCreateRemovals} until removal or absence is confirmed.
     */
    @Override
    public SandboxSession create(SandboxCreateRequest request) {
        Objects.requireNonNull(request, "request");
        String sessionHash = SandboxSessionIdentity.sessionHash(request.sessionKey());
        String containerName = options.reuseContainer()
                ? reusableContainerName(sessionHash)
                : ephemeralContainerName(sessionHash);
        String containerId = createContainer(containerName, sessionHash, CancellationToken.none());
        SandboxState state = new SandboxState(
                BACKEND_TYPE,
                containerId,
                null,
                Instant.now(),
                request.policyFingerprint(),
                Map.of(
                        "sessionHash", sessionHash,
                        "namespace", options.namespace(),
                        "owner", providerInstanceId));
        return openSession(state);
    }

    /** Reattaches to an existing container only after verifying {@code .State.Running == true}. */
    @Override
    public SandboxSession resume(SandboxState state) {
        Objects.requireNonNull(state, "state");
        if (!BACKEND_TYPE.equals(state.backendType())) {
            throw WorkspaceException.invalidPath(
                    "Unsupported sandbox backend type for Docker resume: " + state.backendType());
        }
        String containerId = DockerSandboxOptions.requireSafeCliToken(state.sandboxId(), "containerId");
        if (!isContainerRunning(containerId)) {
            throw WorkspaceException.notFound("Docker sandbox container is not running: " + containerId);
        }
        return openSession(state);
    }

    /**
     * Force-removes the container identified by {@code state}.
     *
     * <p>Throws when removal or absence cannot be confirmed so the lifecycle manager retains quota
     * capacity and retries later.
     */
    @Override
    public void destroy(SandboxState state) {
        Objects.requireNonNull(state, "state");
        String containerId = state.sandboxId();
        if (containerId == null || containerId.isBlank() || containerId.startsWith("-")) {
            return;
        }
        if (!removeContainerForCapacity(containerId)) {
            throw WorkspaceException.ioFailure(
                    "Failed to confirm removal of Docker sandbox container '" + containerId + "'",
                    null);
        }
    }

    /** Probes Docker daemon reachability via {@code docker info --format {{.ServerVersion}}}. */
    @Override
    public boolean healthCheck() {
        try {
            List<String> argv = List.of(
                    options.dockerBinary(), "info", "--format", "{{.ServerVersion}}");
            DockerCliRunner.DockerCliResult result = cliRunner.run(
                    argv,
                    new byte[0],
                    options.policy().commandTimeout(),
                    CONTAINER_ID_MAX_OUTPUT_BYTES,
                    CancellationToken.none());
            return !result.timedOut() && result.exitCode() == 0;
        } catch (RuntimeException error) {
            LOG.debug("Docker sandbox health check failed", error);
            return false;
        }
    }

    /** Reports ambiguous create container names still awaiting confirmed deletion or absence. */
    @Override
    public int pendingCleanupCount() {
        synchronized (pendingLock) {
            return pendingCreateRemovals.size();
        }
    }

    /** Retries removal or absence confirmation for ambiguous create container names. */
    @Override
    public void reapPendingCleanups() {
        List<String> snapshot;
        synchronized (pendingLock) {
            if (pendingCreateRemovals.isEmpty()) {
                return;
            }
            snapshot = List.copyOf(pendingCreateRemovals);
        }
        List<String> confirmed = new ArrayList<>();
        for (String name : snapshot) {
            if (removeContainerForCapacity(name)) {
                confirmed.add(name);
            }
        }
        if (!confirmed.isEmpty()) {
            synchronized (pendingLock) {
                pendingCreateRemovals.removeAll(confirmed);
            }
        }
    }

    /**
     * Lists managed containers matching {@code ja.managed=true} and optional {@code namespaceFilter}.
     */
    List<ManagedContainerInfo> listManagedContainers(String namespaceFilter) {
        List<String> argv = new ArrayList<>();
        argv.add(options.dockerBinary());
        argv.add("ps");
        argv.add("-a");
        argv.add("--filter");
        argv.add("label=ja.managed=true");
        if (namespaceFilter != null) {
            String validatedNamespace = DockerSandboxOptions.validateNamespace(namespaceFilter);
            argv.add("--filter");
            argv.add("label=ja.namespace=" + validatedNamespace);
        }
        argv.add("--format");
        argv.add(LIST_FORMAT);

        DockerCliRunner.DockerCliResult result = cliRunner.run(
                argv,
                new byte[0],
                options.policy().commandTimeout(),
                options.policy().maxCommandOutputBytes(),
                CancellationToken.none());
        if (result.timedOut()) {
            throw WorkspaceException.commandTimeout("Timed out listing managed Docker sandbox containers", null);
        }
        if (result.exitCode() != 0) {
            throw WorkspaceException.ioFailure(
                    "Failed to list managed Docker sandbox containers (exitCode="
                            + result.exitCode() + "): " + summarizeError(result.stderrUtf8()),
                    null);
        }
        return parseManagedContainers(result.stdoutUtf8());
    }

    /** Force-removes containers owned by {@code ownerId} within this backend's namespace. */
    Set<String> removeOwnedContainers(String ownerId) {
        String validatedOwner = DockerSandboxOptions.requireSafeCliToken(ownerId, "ownerId");
        List<String> argv = List.of(
                options.dockerBinary(),
                "ps",
                "-a",
                "-q",
                "--filter",
                "label=ja.managed=true",
                "--filter",
                "label=ja.namespace=" + options.namespace(),
                "--filter",
                "label=ja.owner=" + validatedOwner);

        DockerCliRunner.DockerCliResult result = cliRunner.run(
                argv,
                new byte[0],
                options.policy().commandTimeout(),
                options.policy().maxCommandOutputBytes(),
                CancellationToken.none());
        if (result.timedOut()) {
            throw WorkspaceException.commandTimeout(
                    "Timed out querying owned Docker sandbox containers for owner '" + validatedOwner + "'",
                    null);
        }
        if (result.exitCode() != 0) {
            throw WorkspaceException.ioFailure(
                    "Failed to query owned Docker sandbox containers for owner '" + validatedOwner
                            + "' (exitCode=" + result.exitCode() + "): " + summarizeError(result.stderrUtf8()),
                    null);
        }

        List<String> containerIds = parseContainerIds(result.stdoutUtf8());
        Set<String> removedIds = new HashSet<>();
        for (String containerId : containerIds) {
            if (removeContainerInternal(containerId, false)) {
                removedIds.add(containerId);
            }
        }
        if (!removedIds.isEmpty()) {
            synchronized (pendingLock) {
                pendingCreateRemovals.removeAll(removedIds);
            }
        }
        return removedIds;
    }

    private DockerSandboxSession openSession(SandboxState state) {
        String containerId = state.sandboxId();
        DockerWorkspaceFiles files = new DockerWorkspaceFiles(containerId, options, cliRunner);
        DockerSandboxSession[] holder = new DockerSandboxSession[1];
        Runnable onTaint = () -> {
            DockerSandboxSession current = holder[0];
            if (current != null) {
                current.markTainted();
            }
        };
        DockerCommandExecutor commands = options.policy().allowCommands()
                ? new DockerCommandExecutor(containerId, options, cliRunner, onTaint)
                : null;
        DockerSandboxSession session = new DockerSandboxSession(
                state, files, commands, () -> destroy(state));
        holder[0] = session;
        return session;
    }

    private String createContainer(
            String containerName, String sessionHash, CancellationToken cancellation) {
        DockerSecurityPolicy security = options.securityPolicy();
        List<String> argv = new ArrayList<>();
        argv.add(options.dockerBinary());
        argv.add("run");
        argv.add("-d");
        argv.add("--name");
        argv.add(containerName);
        argv.add("--network");
        argv.add(options.networkMode());
        argv.add("--cpus");
        argv.add(options.cpus());
        argv.add("--memory");
        argv.add(options.memory());
        argv.add("--cap-drop=ALL");
        argv.add("--security-opt=no-new-privileges:true");
        argv.add("--pids-limit=" + security.pidsLimit());
        argv.add("--workdir");
        argv.add(options.workspaceDir());
        if (security.readOnlyRootfs()) {
            argv.add("--read-only");
            argv.add("--tmpfs");
            argv.add(options.workspaceDir() + ":rw,nosuid,nodev,size=" + security.workspaceTmpfsBytes());
            argv.add("--tmpfs");
            argv.add("/tmp:rw,nosuid,nodev,size=" + security.temporaryDirectoryBytes());
        }
        if (security.containerUser() != null) {
            argv.add("--user");
            argv.add(security.containerUser());
        }
        for (Map.Entry<String, String> entry : options.env().entrySet()) {
            argv.add("--env");
            argv.add(entry.getKey() + "=" + entry.getValue());
        }
        argv.add("--label");
        argv.add("ja.managed=true");
        argv.add("--label");
        argv.add("ja.namespace=" + options.namespace());
        argv.add("--label");
        argv.add("ja.owner=" + providerInstanceId);
        argv.add("--label");
        argv.add("ja.session.hash=" + sessionHash);
        argv.add(options.image());
        argv.add("sh");
        argv.add("-c");
        argv.add(KEEP_ALIVE_SCRIPT);

        DockerCliRunner.DockerCliResult result;
        try {
            result = cliRunner.run(
                    argv,
                    new byte[0],
                    options.policy().commandTimeout(),
                    CONTAINER_ID_MAX_OUTPUT_BYTES,
                    cancellation);
        } catch (RuntimeException error) {
            recordAmbiguousCreateCleanup(containerName);
            throw error;
        }
        if (result.timedOut()) {
            recordAmbiguousCreateCleanup(containerName);
            throw WorkspaceException.commandTimeout(
                    "Timed out creating Docker sandbox container '" + containerName + "'", null);
        }
        if (DockerCommandExecutor.isDaemonDisconnect(result)) {
            recordAmbiguousCreateCleanup(containerName);
            throw WorkspaceException.ioFailure(
                    "Docker daemon connection lost while creating sandbox container '" + containerName
                            + "' (exitCode=" + result.exitCode() + "): "
                            + summarizeError(result.stderrUtf8()),
                    null);
        }
        if (result.exitCode() != 0) {
            recordAmbiguousCreateCleanup(containerName);
            throw WorkspaceException.ioFailure(
                    "Failed to create Docker sandbox container '" + containerName
                            + "' (exitCode=" + result.exitCode() + "): "
                            + summarizeError(result.stderrUtf8()),
                    null);
        }
        if (result.truncated()) {
            recordAmbiguousCreateCleanup(containerName);
            throw WorkspaceException.ioFailure(
                    "Docker returned truncated container ID output for '" + containerName + "'",
                    null);
        }
        String returnedId = result.stdoutUtf8().trim();
        if (returnedId.isEmpty()) {
            return containerName;
        }
        if (!SAFE_CONTAINER_ID.matcher(returnedId).matches()) {
            recordAmbiguousCreateCleanup(containerName);
            throw WorkspaceException.ioFailure(
                    "Docker returned an invalid container identifier for '" + containerName + "'",
                    null);
        }
        return returnedId;
    }

    private void recordAmbiguousCreateCleanup(String containerName) {
        if (!removeContainerForCapacity(containerName)) {
            synchronized (pendingLock) {
                pendingCreateRemovals.add(containerName);
            }
        }
    }

    private boolean isContainerRunning(String containerId) {
        try {
            List<String> argv = List.of(
                    options.dockerBinary(), "inspect", "-f", "{{.State.Running}}", containerId);
            DockerCliRunner.DockerCliResult result = cliRunner.run(
                    argv,
                    new byte[0],
                    options.policy().commandTimeout(),
                    CONTAINER_ID_MAX_OUTPUT_BYTES,
                    CancellationToken.none());
            return !result.timedOut()
                    && !result.truncated()
                    && result.exitCode() == 0
                    && "true".equals(result.stdoutUtf8().trim());
        } catch (RuntimeException error) {
            LOG.warn("Failed to inspect Docker sandbox container {} liveness", containerId, error);
            return false;
        }
    }

    private boolean removeContainerForCapacity(String containerId) {
        return removeContainerInternal(containerId, true);
    }

    private boolean removeContainerInternal(String containerId, boolean allowAlreadyMissing) {
        if (containerId == null || containerId.isBlank() || containerId.startsWith("-")) {
            return false;
        }
        try {
            List<String> argv = List.of(options.dockerBinary(), "rm", "-f", containerId);
            DockerCliRunner.DockerCliResult result = cliRunner.run(
                    argv,
                    new byte[0],
                    options.policy().commandTimeout(),
                    options.policy().maxCommandOutputBytes(),
                    CancellationToken.none());
            if (result.timedOut() || result.exitCode() != 0) {
                String summary = summarizeError(result.stderrUtf8());
                LOG.warn(
                        "Failed to remove Docker sandbox container {} (exitCode={}, timedOut={}): {}",
                        containerId,
                        result.exitCode(),
                        result.timedOut(),
                        summary);
                if (!allowAlreadyMissing || result.timedOut()) {
                    return false;
                }
                return isMissingContainerMessage(result) || confirmAbsentByInspect(containerId);
            }
            return true;
        } catch (RuntimeException error) {
            LOG.warn("Error removing Docker sandbox container {}", containerId, error);
            return false;
        }
    }

    private boolean confirmAbsentByInspect(String containerIdOrName) {
        try {
            List<String> argv = List.of(options.dockerBinary(), "inspect", containerIdOrName);
            DockerCliRunner.DockerCliResult result = cliRunner.run(
                    argv,
                    new byte[0],
                    options.policy().commandTimeout(),
                    CONTAINER_ID_MAX_OUTPUT_BYTES,
                    CancellationToken.none());
            return !result.timedOut()
                    && result.exitCode() != 0
                    && isMissingContainerMessage(result);
        } catch (RuntimeException error) {
            LOG.warn(
                    "Failed to inspect Docker sandbox container {} for absence confirmation",
                    containerIdOrName,
                    error);
            return false;
        }
    }

    private static boolean isMissingContainerMessage(DockerCliRunner.DockerCliResult result) {
        String stderr = result.stderrUtf8().toLowerCase(Locale.ROOT);
        if (stderr.contains("no such container") || stderr.contains("no such object")) {
            return true;
        }
        String stdout = result.stdoutUtf8().toLowerCase(Locale.ROOT);
        return stdout.contains("no such container") || stdout.contains("no such object");
    }

    private static List<ManagedContainerInfo> parseManagedContainers(String output) {
        if (output == null || output.isBlank()) {
            return List.of();
        }
        List<ManagedContainerInfo> containers = new ArrayList<>();
        for (String rawLine : output.split("\\R")) {
            if (rawLine.isBlank()) {
                continue;
            }
            String[] fields = rawLine.split("\t", -1);
            if (fields.length != 6) {
                throw WorkspaceException.ioFailure(
                        "Malformed docker ps output line for managed container listing", null);
            }
            boolean running = "running".equalsIgnoreCase(fields[5].trim());
            containers.add(new ManagedContainerInfo(
                    fields[0].trim(),
                    fields[1].trim(),
                    fields[2].trim(),
                    fields[3].trim(),
                    fields[4].trim(),
                    running));
        }
        return List.copyOf(containers);
    }

    private static List<String> parseContainerIds(String output) {
        if (output == null || output.isBlank()) {
            return List.of();
        }
        List<String> ids = new ArrayList<>();
        for (String rawLine : output.split("\\R")) {
            String trimmed = rawLine.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            if (!SAFE_CONTAINER_ID.matcher(trimmed).matches()) {
                throw WorkspaceException.ioFailure(
                        "Docker returned an invalid container identifier while querying owned containers",
                        null);
            }
            ids.add(trimmed);
        }
        return List.copyOf(ids);
    }

    private String reusableContainerName(String sessionHash) {
        String suffix = Long.toHexString(containerCounter.incrementAndGet());
        return options.containerPrefix()
                + providerInstanceId
                + "-"
                + sessionHash.substring(0, NAME_HASH_HEX_LENGTH)
                + "-"
                + suffix;
    }

    private String ephemeralContainerName(String sessionHash) {
        String suffix = Long.toHexString(containerCounter.incrementAndGet());
        return options.containerPrefix()
                + providerInstanceId
                + "-"
                + sessionHash.substring(0, EPHEMERAL_HASH_HEX_LENGTH)
                + "-"
                + suffix;
    }

    private static String newInstanceId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, INSTANCE_ID_LENGTH);
    }

    private static String summarizeError(String stderr) {
        if (stderr == null) {
            return "";
        }
        String trimmed = stderr.trim();
        return trimmed.length() > 512 ? trimmed.substring(0, 512) + "..." : trimmed;
    }
}
