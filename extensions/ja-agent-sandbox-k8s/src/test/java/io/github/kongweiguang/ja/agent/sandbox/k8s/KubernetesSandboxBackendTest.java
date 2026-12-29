/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodCondition;
import io.fabric8.kubernetes.api.model.PodStatus;
import io.fabric8.kubernetes.api.model.Status;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.VersionInfo;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.workspace.WorkspaceException;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxCreateRequest;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSession;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxState;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Offline unit tests for {@link KubernetesSandboxBackend} backed by Fabric8
 * {@link KubernetesMockServer}.
 *
 * @author kongweiguang
 */
class KubernetesSandboxBackendTest {
    private KubernetesMockServer server;
    private KubernetesClient client;

    @BeforeEach
    void setUp() {
        server = new KubernetesMockServer(false);
        server.init();
        client = server.createClient();
        client.getConfiguration().setRequestRetryBackoffLimit(0);
    }

    @AfterEach
    void tearDown() {
        client.close();
        server.destroy();
    }

    @Test
    void createsResumesAndDestroysReadyPodWithoutClosingCallerOwnedClient() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .startupTimeout(Duration.ofSeconds(5L))
                .build();
        SessionKey key = new SessionKey("tenant-a", "user-1", "session-1");
        SandboxCreateRequest request = new SandboxCreateRequest(
                key, "k8s-sandbox-ws1", options.policy(), "fp-1", Map.of());
        Pod expectedPod = KubernetesPodSpecBuilder.build(options, "owner01", request, "1");
        String podName = expectedPod.getMetadata().getName();
        Pod readyPod = readyPod("sandbox-ns", podName);
        String podPath = "/api/v1/namespaces/sandbox-ns/pods/" + podName;

        server.expect().post()
                .withPath("/api/v1/namespaces/sandbox-ns/pods")
                .andReturn(201, readyPod)
                .once();
        server.expect().get()
                .withPath(podPath)
                .andReturn(200, readyPod)
                .times(2);
        server.expect().delete()
                .withPath(podPath)
                .andReturn(200, new Status())
                .once();

        KubernetesExecTransport noopExec = (ns, pod, c, argv, stdin, timeout, maxBytes, cancel) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        0, new byte[0], new byte[0], false, false, false, Duration.ZERO);
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(
                client, options, noopExec, false, "owner01");

        SandboxSession created = backend.create(request);
        assertEquals(podName, created.state().sandboxId());
        assertEquals("k8s", created.state().backendType());

        // stop() does not destroy the remote Pod.
        created.stop();

        SandboxSession resumed = backend.resume(created.state());
        assertEquals(podName, resumed.state().sandboxId());

        backend.destroy(created.state());
        backend.close();

        // Caller-owned client must remain usable after backend.close().
        server.clearExpectations();
        server.expect().get()
                .withPath("/version")
                .andReturn(200, new VersionInfo.Builder().withMajor("1").withMinor("30").build())
                .once();
        assertNotNull(client.getKubernetesVersion());
    }

    @Test
    void resumeRejectsMissingOrNotReadyPod() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .build();
        SandboxState state = new SandboxState(
                "k8s", "missing-pod", null, Instant.now(), "fp-1", Map.of("namespace", "sandbox-ns"));
        server.expect().get()
                .withPath("/api/v1/namespaces/sandbox-ns/pods/missing-pod")
                .andReturn(404, new Status())
                .once();

        Pod pendingPod = new Pod();
        pendingPod.setMetadata(new ObjectMeta());
        pendingPod.getMetadata().setName("pending-pod");
        pendingPod.setStatus(new PodStatus());
        pendingPod.getStatus().setPhase("Pending");
        server.expect().get()
                .withPath("/api/v1/namespaces/sandbox-ns/pods/pending-pod")
                .andReturn(200, pendingPod)
                .once();

        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);
        assertThrows(WorkspaceException.class, () -> backend.resume(state));

        SandboxState pendingState = new SandboxState(
                "k8s", "pending-pod", null, Instant.now(), "fp-1", Map.of("namespace", "sandbox-ns"));
        assertThrows(WorkspaceException.class, () -> backend.resume(pendingState));
    }

    @Test
    void destroyIsIdempotentOn404AndPropagatesServerErrors() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .build();
        SandboxState state = new SandboxState(
                "k8s", "gone-pod", null, Instant.now(), "fp-1", Map.of("namespace", "sandbox-ns"));
        server.expect().delete()
                .withPath("/api/v1/namespaces/sandbox-ns/pods/gone-pod")
                .andReturn(404, new Status())
                .once();
        server.expect().delete()
                .withPath("/api/v1/namespaces/sandbox-ns/pods/gone-pod")
                .andReturn(500, new Status())
                .always();

        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);
        backend.destroy(state);
        assertThrows(WorkspaceException.class, () -> backend.destroy(state));
    }

    @Test
    void healthCheckReflectsKubernetesApiAvailability() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20").build();
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);

        server.clearExpectations();
        server.expect().get()
                .withPath("/version")
                .andReturn(200, new VersionInfo.Builder().withMajor("1").withMinor("30").build())
                .once();
        assertTrue(backend.healthCheck());

        server.expect().get()
                .withPath("/version")
                .andReturn(500, new Status())
                .always();
        assertFalse(backend.healthCheck());
    }

    @Test
    void tracksPendingCleanupWhenCreateFailsAndDeleteCannotBeConfirmed() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .build();
        SessionKey key = new SessionKey("t1", "u1", "s1");
        SandboxCreateRequest request = new SandboxCreateRequest(
                key, "k8s-sandbox-ws", options.policy(), "fp-1", Map.of());
        String podName = KubernetesPodSpecBuilder.build(options, "owner99", request, "1")
                .getMetadata()
                .getName();

        server.expect().post()
                .withPath("/api/v1/namespaces/sandbox-ns/pods")
                .andReturn(500, new Status())
                .once();
        server.expect().delete()
                .withPath("/api/v1/namespaces/sandbox-ns/pods/" + podName)
                .andReturn(500, new Status())
                .once();
        server.expect().delete()
                .withPath("/api/v1/namespaces/sandbox-ns/pods/" + podName)
                .andReturn(200, new Status())
                .once();

        KubernetesExecTransport noopExec = (ns, pod, c, argv, stdin, timeout, maxBytes, cancel) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        0, new byte[0], new byte[0], false, false, false, Duration.ZERO);
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(
                client, options, noopExec, false, "owner99");

        assertThrows(WorkspaceException.class, () -> backend.create(request));
        assertEquals(1, backend.pendingCleanupCount());

        backend.reapPendingCleanups();
        assertEquals(0, backend.pendingCleanupCount());
    }

    @Test
    void failedSessionDestroyRemainsRetryableUntilConfirmed() {
        SandboxState state = new SandboxState(
                KubernetesSandboxBackend.BACKEND_TYPE,
                "ja-sbx-retry",
                null,
                Instant.EPOCH,
                "fp-1",
                Map.of());
        KubernetesExecTransport noopExec = (ns, pod, c, argv, stdin, timeout, maxBytes, cancel) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        0, new byte[0], new byte[0], false, false, false, Duration.ZERO);
        int[] attempts = {0};
        KubernetesSandboxSession session = new KubernetesSandboxSession(
                state,
                new KubernetesWorkspaceFiles(
                        "sandbox-ns", "ja-sbx-retry", "workspace",
                        KubernetesSandboxOptions.builder("alpine:3.20").namespace("sandbox-ns").build(),
                        noopExec, () -> {}),
                null,
                () -> {
                    attempts[0]++;
                    if (attempts[0] == 1) {
                        throw WorkspaceException.ioFailure("transient api failure", null);
                    }
                });

        assertThrows(WorkspaceException.class, session::destroy);
        assertEquals(1, attempts[0]);
        session.destroy();
        assertEquals(2, attempts[0]);
        // Subsequent call after confirmed destroy is an idempotent no-op.
        session.destroy();
        assertEquals(2, attempts[0]);
    }

    private static Pod readyPod(String namespace, String name) {
        PodCondition ready = new PodCondition();
        ready.setType("Ready");
        ready.setStatus("True");

        PodStatus status = new PodStatus();
        status.setPhase("Running");
        status.setConditions(List.of(ready));

        ObjectMeta meta = new ObjectMeta();
        meta.setName(name);
        meta.setNamespace(namespace);

        Pod pod = new Pod();
        pod.setMetadata(meta);
        pod.setStatus(status);
        return pod;
    }
}
