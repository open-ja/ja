/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.workspace.WorkspacePolicy;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link KubernetesSandboxOptions} defaults, validation, and digest sensitivity.
 *
 * @author kongweiguang
 */
class KubernetesSandboxOptionsTest {
    @Test
    void enforcesHardenedDefaultsAndDisallowsPrivilegeEscalation() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20").build();

        assertEquals("default", options.namespace());
        assertEquals("alpine:3.20", options.image());
        assertEquals("/workspace", options.workspaceRoot());
        assertFalse(options.automountServiceAccountToken());
        assertFalse(options.allowPrivilegeEscalation());
        assertTrue(options.readOnlyRootFilesystem());
        assertEquals(1000L, options.runAsUser());
        assertEquals(1000L, options.runAsGroup());
        assertEquals("1", options.cpuLimit());
        assertEquals("512Mi", options.memoryLimit());
        assertEquals(3600L, options.activeDeadlineSeconds());
        assertEquals("IfNotPresent", options.imagePullPolicy());
        assertTrue(options.policy().allowCommands());
    }

    @Test
    void rejectsUnsafeIdentityResourceAndPathInputs() {
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("--privileged").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").namespace("BAD_NS").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").runAsUser(0L).build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").runAsGroup(0L).build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").activeDeadlineSeconds(0L).build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").startupTimeout(Duration.ZERO).build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").gracePeriodSeconds(-1L).build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").imagePullPolicy("Sometimes").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").workspaceRoot("relative").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").workspaceRoot("/").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").workspaceRoot("/work/../etc").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20").putEnv("BAD-KEY", "val").build());
        assertThrows(IllegalArgumentException.class,
                () -> KubernetesSandboxOptions.builder("alpine:3.20")
                        .extraLabels(Map.of("team", "a".repeat(64)))
                        .build());
    }

    @Test
    void digestTracksAllOptionsAndToStringRedactsEnvValues() {
        KubernetesSandboxOptions base = KubernetesSandboxOptions.builder("alpine:3.20")
                .putEnv("API_SECRET", "top-secret-token")
                .build();
        assertFalse(base.toString().contains("top-secret-token"));
        assertTrue(base.toString().contains("API_SECRET"));

        assertNotEquals(base.digest(), base.toBuilder().namespace("team-a").build().digest());
        assertNotEquals(base.digest(), base.toBuilder().cpuLimit("2").build().digest());
        assertNotEquals(base.digest(), base.toBuilder().memoryLimit("1Gi").build().digest());
        assertNotEquals(base.digest(), base.toBuilder().runAsUser(2000L).build().digest());
        assertNotEquals(base.digest(), base.toBuilder().activeDeadlineSeconds(600L).build().digest());
        assertNotEquals(
                base.digest(),
                base.toBuilder()
                        .policy(WorkspacePolicy.builder().allowCommands(false).build())
                        .build()
                        .digest());
    }
}
