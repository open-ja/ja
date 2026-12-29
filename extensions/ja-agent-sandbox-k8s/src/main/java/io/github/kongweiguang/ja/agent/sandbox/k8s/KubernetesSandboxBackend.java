/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodCondition;
import io.fabric8.kubernetes.api.model.PodStatus;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.ResourceNotFoundException;
import io.fabric8.kubernetes.client.http.HttpRequest;
import io.fabric8.kubernetes.client.http.HttpResponse;
import io.github.kongweiguang.ja.agent.workspace.WorkspaceException;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxBackend;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxCreateRequest;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSession;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSessionIdentity;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxState;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link SandboxBackend} isolating tenant workspaces inside hardened Kubernetes Pods via Fabric8.
 *
 * <p>Accepts either standalone options (creating and owning a default {@link KubernetesClient}) or
 * a caller-supplied {@link KubernetesClient} whose lifecycle remains strictly caller-owned and is
 * never closed by {@link #close()}.
 *
 * @author kongweiguang
 */
public final class KubernetesSandboxBackend implements SandboxBackend {
    public static final String BACKEND_TYPE = "k8s";

    private static final Logger LOG = LoggerFactory.getLogger(KubernetesSandboxBackend.class);
    private static final int INSTANCE_ID_LENGTH = 8;

    private final KubernetesClient client;
    private final KubernetesSandboxOptions options;
    private final KubernetesExecTransport execTransport;
    private final boolean ownsClient;
    private final String ownerId;
    private final AtomicLong podCounter = new AtomicLong();
    private final Object pendingLock = new Object();
    private final Set<String> pendingCreateCleanups = new LinkedHashSet<>();

    /** Creates a backend with a framework-owned default {@link KubernetesClient}. */
    public KubernetesSandboxBackend(KubernetesSandboxOptions options) {
        this(
                new KubernetesClientBuilder().build(),
                Objects.requireNonNull(options, "options"),
                true);
    }

    /** Creates a backend using a caller-owned {@link KubernetesClient} (not closed on {@link #close()}). */
    public KubernetesSandboxBackend(KubernetesClient client, KubernetesSandboxOptions options) {
        this(
                Objects.requireNonNull(client, "client"),
                Objects.requireNonNull(options, "options"),
                false);
    }

    private KubernetesSandboxBackend(
            KubernetesClient client, KubernetesSandboxOptions options, boolean ownsClient) {
        this(client, options, new Fabric8ExecTransport(client), ownsClient, newOwnerId());
    }

    KubernetesSandboxBackend(
            KubernetesClient client,
            KubernetesSandboxOptions options,
            KubernetesExecTransport execTransport,
            boolean ownsClient,
            String ownerId) {
        this.client = Objects.requireNonNull(client, "client");
        this.options = Objects.requireNonNull(options, "options");
        this.execTransport = Objects.requireNonNull(execTransport, "execTransport");
        this.ownsClient = ownsClient;
        this.ownerId = Objects.requireNonNull(ownerId, "ownerId");
    }

    /** Returns {@value #BACKEND_TYPE}. */
    @Override
    public String backendType() {
        return BACKEND_TYPE;
    }

    /** Returns the immutable options governing Pod creation and hardening. */
    public KubernetesSandboxOptions options() {
        return options;
    }

    /** Returns the unique instance identifier stamped onto {@code ja.owner}. */
    String ownerId() {
        return ownerId;
    }

    /**
     * Provisions a hardened sandbox Pod, waits until Ready within {@code startupTimeout}, and
     * cleans up (or queues for deferred cleanup) if creation or readiness fails.
     */
    @Override
    public SandboxSession create(SandboxCreateRequest request) {
        Objects.requireNonNull(request, "request");
        String suffix = Long.toHexString(podCounter.incrementAndGet());
        Pod podSpec = KubernetesPodSpecBuilder.build(options, ownerId, request, suffix);
        String podName = podSpec.getMetadata().getName();
        String namespace = options.namespace();

        try {
            client.pods().inNamespace(namespace).resource(podSpec).create();
            Pod readyPod = waitForReady(namespace, podName);
            if (readyPod == null) {
                throw WorkspaceException.commandTimeout(
                        "Timed out waiting for Kubernetes sandbox Pod '" + podName + "' to become Ready",
                        null);
            }
            if (!isPodReady(readyPod)) {
                String phase = readyPod.getStatus() == null ? "Unknown" : readyPod.getStatus().getPhase();
                throw WorkspaceException.ioFailure(
                        "Kubernetes sandbox Pod '" + podName + "' entered terminal phase '" + phase + "'",
                        null);
            }
        } catch (RuntimeException error) {
            recordAmbiguousCreateCleanup(namespace, podName);
            if (error instanceof WorkspaceException workspaceError) {
                throw workspaceError;
            }
            throw WorkspaceException.ioFailure(
                    "Failed to create Kubernetes sandbox Pod '" + podName + "' in namespace '" + namespace + "'",
                    error);
        }

        String sessionHash = SandboxSessionIdentity.sessionHash(request.sessionKey());
        SandboxState state = new SandboxState(
                BACKEND_TYPE,
                podName,
                null,
                Instant.now(),
                request.policyFingerprint(),
                Map.of(
                        "namespace", namespace,
                        "container", KubernetesPodSpecBuilder.CONTAINER_NAME,
                        "owner", ownerId,
                        "sessionHash", sessionHash));
        return openSession(state, namespace);
    }

    /** Reattaches to an existing Pod only when it still exists and reports Ready state. */
    @Override
    public SandboxSession resume(SandboxState state) {
        Objects.requireNonNull(state, "state");
        if (!BACKEND_TYPE.equals(state.backendType())) {
            throw WorkspaceException.invalidPath(
                    "Unsupported sandbox backend type for Kubernetes resume: " + state.backendType());
        }
        String namespace = state.metadata().getOrDefault("namespace", options.namespace());
        String podName = state.sandboxId();
        Pod pod;
        try {
            pod = client.pods().inNamespace(namespace).withName(podName).get();
        } catch (RuntimeException error) {
            throw WorkspaceException.ioFailure(
                    "Failed to query Kubernetes sandbox Pod '" + podName + "' for resume", error);
        }
        if (pod == null) {
            throw WorkspaceException.notFound(
                    "Kubernetes sandbox Pod does not exist: " + podName);
        }
        if (!isPodReady(pod)) {
            throw WorkspaceException.notFound(
                    "Kubernetes sandbox Pod is not Ready: " + podName);
        }
        return openSession(state, namespace);
    }

    /**
     * Deletes the sandbox Pod idempotently, treating HTTP 404 as confirmed absence.
     *
     * <p>Non-404 API failures propagate so {@code ManagedSandboxWorkspaceProvider} retains quota
     * capacity and retries deletion later.
     */
    @Override
    public void destroy(SandboxState state) {
        Objects.requireNonNull(state, "state");
        String namespace = state.metadata().getOrDefault("namespace", options.namespace());
        String podName = state.sandboxId();
        if (!deletePodQuietly(namespace, podName)) {
            throw WorkspaceException.ioFailure(
                    "Failed to delete Kubernetes sandbox Pod '" + podName + "' in namespace '" + namespace + "'",
                    null);
        }
    }

    /** Probes Kubernetes API server reachability via an uncached {@code /version} HTTP 2xx check. */
    @Override
    public boolean healthCheck() {
        try {
            String base = client.getMasterUrl().toString();
            String url = base.endsWith("/") ? base + "version" : base + "/version";
            HttpRequest request = client.getHttpClient()
                    .newHttpRequestBuilder()
                    .uri(url)
                    .build();
            long timeoutMs = Math.max(1_000L, Math.min(5_000L, options.startupTimeout().toMillis()));
            HttpResponse<String> response = client.getHttpClient()
                    .sendAsync(request, String.class)
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
            return response != null && response.isSuccessful();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            LOG.debug("Kubernetes sandbox health check interrupted", interrupted);
            return false;
        } catch (ExecutionException | TimeoutException | RuntimeException error) {
            LOG.debug("Kubernetes sandbox health check failed", error);
            return false;
        }
    }

    /** Reports Pods from failed or timed-out creates still awaiting confirmed deletion. */
    @Override
    public int pendingCleanupCount() {
        synchronized (pendingLock) {
            return pendingCreateCleanups.size();
        }
    }

    /** Retries deletion for Pods left behind by failed or timed-out create attempts. */
    @Override
    public void reapPendingCleanups() {
        List<String> snapshot;
        synchronized (pendingLock) {
            if (pendingCreateCleanups.isEmpty()) {
                return;
            }
            snapshot = List.copyOf(pendingCreateCleanups);
        }
        List<String> confirmed = new ArrayList<>();
        for (String podName : snapshot) {
            if (deletePodQuietly(options.namespace(), podName)) {
                confirmed.add(podName);
            }
        }
        if (!confirmed.isEmpty()) {
            synchronized (pendingLock) {
                pendingCreateCleanups.removeAll(confirmed);
            }
        }
    }

    /** Closes the {@link KubernetesClient} only when constructed and owned by this backend. */
    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }

    private Pod waitForReady(String namespace, String podName) {
        long timeoutMillis = Math.max(1L, options.startupTimeout().toMillis());
        try {
            return client.pods()
                    .inNamespace(namespace)
                    .withName(podName)
                    .waitUntilCondition(KubernetesSandboxBackend::isReadyOrTerminal, timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (KubernetesClientException error) {
            // Re-check direct get once so mock/transient watch errors don't hide an already-ready Pod.
            Pod pod = client.pods().inNamespace(namespace).withName(podName).get();
            if (pod != null && isPodReady(pod)) {
                return pod;
            }
            throw error;
        }
    }

    private KubernetesSandboxSession openSession(SandboxState state, String namespace) {
        String podName = state.sandboxId();
        String containerName = state.metadata().getOrDefault(
                "container", KubernetesPodSpecBuilder.CONTAINER_NAME);
        KubernetesSandboxSession[] holder = new KubernetesSandboxSession[1];
        Runnable onTaint = () -> {
            KubernetesSandboxSession current = holder[0];
            if (current != null) {
                current.markTainted();
            }
        };
        KubernetesWorkspaceFiles files = new KubernetesWorkspaceFiles(
                namespace, podName, containerName, options, execTransport, onTaint);
        KubernetesCommandExecutor commands = options.policy().allowCommands()
                ? new KubernetesCommandExecutor(
                        namespace, podName, containerName, options, execTransport, onTaint)
                : null;
        KubernetesSandboxSession session = new KubernetesSandboxSession(
                state, files, commands, () -> destroy(state));
        holder[0] = session;
        return session;
    }

    private void recordAmbiguousCreateCleanup(String namespace, String podName) {
        if (!deletePodQuietly(namespace, podName)) {
            synchronized (pendingLock) {
                pendingCreateCleanups.add(podName);
            }
        }
    }

    private boolean deletePodQuietly(String namespace, String podName) {
        try {
            client.pods()
                    .inNamespace(namespace)
                    .withName(podName)
                    .withGracePeriod(options.gracePeriodSeconds())
                    .delete();
            return true;
        } catch (ResourceNotFoundException absent) {
            return true;
        } catch (KubernetesClientException error) {
            if (error.getCode() == 404) {
                return true;
            }
            LOG.warn(
                    "Failed to delete Kubernetes sandbox Pod '{}' in namespace '{}' (code={})",
                    podName,
                    namespace,
                    error.getCode(),
                    error);
            return false;
        } catch (RuntimeException error) {
            LOG.warn(
                    "Error deleting Kubernetes sandbox Pod '{}' in namespace '{}'",
                    podName,
                    namespace,
                    error);
            return false;
        }
    }

    static boolean isReadyOrTerminal(Pod pod) {
        if (pod == null || pod.getStatus() == null) {
            return false;
        }
        String phase = pod.getStatus().getPhase();
        if ("Failed".equals(phase) || "Succeeded".equals(phase)) {
            return true;
        }
        return isPodReady(pod);
    }

    static boolean isPodReady(Pod pod) {
        if (pod == null || pod.getStatus() == null) {
            return false;
        }
        PodStatus status = pod.getStatus();
        if (!"Running".equals(status.getPhase())) {
            return false;
        }
        List<PodCondition> conditions = status.getConditions();
        if (conditions == null) {
            return false;
        }
        for (PodCondition condition : conditions) {
            if ("Ready".equals(condition.getType()) && "True".equals(condition.getStatus())) {
                return true;
            }
        }
        return false;
    }

    private static String newOwnerId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, INSTANCE_ID_LENGTH);
    }
}
