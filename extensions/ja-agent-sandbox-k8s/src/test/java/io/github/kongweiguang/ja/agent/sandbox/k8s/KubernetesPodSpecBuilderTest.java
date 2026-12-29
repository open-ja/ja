/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.SecurityContext;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.workspace.WorkspacePolicy;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxCreateRequest;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSessionIdentity;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying hardened Pod manifest generation in {@link KubernetesPodSpecBuilder}.
 *
 * @author kongweiguang
 */
class KubernetesPodSpecBuilderTest {
    @Test
    void buildsHardenedPodSpecWithNonSpoofableLabelsAndTenantIsolation() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandboxes")
                .jaNamespace("prod-ns")
                .serviceAccountName("sandbox-runner")
                .cpuLimit("2")
                .memoryLimit("1Gi")
                .cpuRequest("250m")
                .memoryRequest("256Mi")
                .activeDeadlineSeconds(900L)
                .extraLabels(Map.of(
                        "team", "platform",
                        "ja.managed", "false",
                        "ja.owner", "spoofed-owner"))
                .putEnv("MODE", "isolated")
                .build();

        SessionKey hostileKey = new SessionKey("../evil|tenant", "user;1", "sess/alpha");
        String hash = SandboxSessionIdentity.sessionHash(hostileKey);
        SandboxCreateRequest request = new SandboxCreateRequest(
                hostileKey,
                "k8s-sandbox-" + hash,
                WorkspacePolicy.builder().allowCommands(true).build(),
                "fp-1",
                Map.of());

        Pod pod = KubernetesPodSpecBuilder.build(options, "owner123", request, "1");
        String podName = pod.getMetadata().getName();

        assertEquals("sandboxes", pod.getMetadata().getNamespace());
        assertTrue(podName.length() <= 63);
        assertTrue(podName.matches("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"));
        assertFalse(podName.contains("evil"));
        assertFalse(podName.contains(".."));

        Map<String, String> labels = pod.getMetadata().getLabels();
        assertEquals("platform", labels.get("team"));
        assertEquals("true", labels.get("ja.managed"));
        assertEquals("prod-ns", labels.get("ja.namespace"));
        assertEquals("owner123", labels.get("ja.owner"));
        assertTrue(labels.get("ja.workspace").length() <= 63);
        assertTrue(labels.get("ja.session.hash").length() <= 63);

        PodSpec spec = pod.getSpec();
        assertEquals("Never", spec.getRestartPolicy());
        assertEquals(900L, spec.getActiveDeadlineSeconds());
        assertEquals(Boolean.FALSE, spec.getAutomountServiceAccountToken());
        assertEquals("sandbox-runner", spec.getServiceAccountName());
        assertEquals(Boolean.TRUE, spec.getSecurityContext().getRunAsNonRoot());
        assertEquals(1000L, spec.getSecurityContext().getRunAsUser());
        assertEquals("RuntimeDefault", spec.getSecurityContext().getSeccompProfile().getType());
        assertEquals(2, spec.getVolumes().size());
        assertTrue(spec.getVolumes().stream().allMatch(v -> v.getEmptyDir() != null));

        Container container = spec.getContainers().getFirst();
        assertEquals(KubernetesPodSpecBuilder.CONTAINER_NAME, container.getName());
        assertEquals("alpine:3.20", container.getImage());
        assertEquals("/workspace", container.getWorkingDir());
        assertEquals(new Quantity("2"), container.getResources().getLimits().get("cpu"));
        assertEquals(new Quantity("1Gi"), container.getResources().getLimits().get("memory"));
        assertEquals(new Quantity("250m"), container.getResources().getRequests().get("cpu"));
        assertEquals(new Quantity("256Mi"), container.getResources().getRequests().get("memory"));

        SecurityContext sec = container.getSecurityContext();
        assertEquals(Boolean.FALSE, sec.getAllowPrivilegeEscalation());
        assertEquals(Boolean.TRUE, sec.getRunAsNonRoot());
        assertEquals(Boolean.TRUE, sec.getReadOnlyRootFilesystem());
        assertTrue(sec.getCapabilities().getDrop().contains("ALL"));
        assertEquals("RuntimeDefault", sec.getSeccompProfile().getType());
        assertEquals("MODE", container.getEnv().getFirst().getName());
        assertEquals("isolated", container.getEnv().getFirst().getValue());
    }

    @Test
    void derivesDistinctPodNamesAcrossDelimitedTenantIdentities() {
        String hashA = SandboxSessionIdentity.sessionHash(new SessionKey("a|b", "c", "s"));
        String hashB = SandboxSessionIdentity.sessionHash(new SessionKey("a", "b|c", "s"));

        String nameA = KubernetesPodSpecBuilder.buildPodName("ja-sandbox", "owner1", hashA, "1");
        String nameB = KubernetesPodSpecBuilder.buildPodName("ja-sandbox", "owner1", hashB, "1");

        assertNotEquals(nameA, nameB);
    }
}
