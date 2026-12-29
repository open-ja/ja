/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.github.kongweiguang.ja.sandbox.backend.InMemorySandboxStateStore;
import io.github.kongweiguang.ja.sandbox.backend.ManagedSandboxProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying {@link KubernetesSandboxProvider} lifecycle option propagation.
 *
 * @author kongweiguang
 */
class KubernetesSandboxProviderTest {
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
    void preservesDestroyOnCloseFalseAndComputesFingerprintWhenOmitted() {
        KubernetesSandboxOptions k8sOptions = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .build();
        ManagedSandboxProvider.Options lifecycleOptions =
                ManagedSandboxProvider.Options.builder()
                        .destroyOnClose(false)
                        .closeBackendOnClose(false)
                        .maxActiveSandboxes(8)
                        .workspaceIdPrefix("custom-k8s-")
                        .build();

        try (ManagedSandboxProvider provider = KubernetesSandboxProvider.create(
                client, k8sOptions, new InMemorySandboxStateStore(), lifecycleOptions)) {
            assertFalse(provider.options().destroyOnClose());
            assertFalse(provider.options().closeBackendOnClose());
            assertEquals(8, provider.options().maxActiveSandboxes());
            assertEquals("custom-k8s-", provider.options().workspaceIdPrefix());
            assertNotNull(provider.options().policyFingerprint());
            assertFalse(provider.options().policyFingerprint().isBlank());
            assertEquals(provider.options().policyFingerprint(), provider.policyFingerprint());
        }
    }

    @Test
    void preservesExplicitPolicyFingerprintAlongsideLifecycleFlags() {
        KubernetesSandboxOptions k8sOptions = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .build();
        ManagedSandboxProvider.Options lifecycleOptions =
                ManagedSandboxProvider.Options.builder()
                        .destroyOnClose(false)
                        .policyFingerprint("explicit-fp")
                        .build();

        try (ManagedSandboxProvider provider = KubernetesSandboxProvider.create(
                client, k8sOptions, new InMemorySandboxStateStore(), lifecycleOptions)) {
            assertFalse(provider.options().destroyOnClose());
            assertTrue(provider.options().closeBackendOnClose());
            assertEquals("explicit-fp", provider.options().policyFingerprint());
        }
    }

    @Test
    void convenienceOverloadWithoutClientPreservesDestroyOnCloseFalse() {
        KubernetesSandboxOptions k8sOptions = KubernetesSandboxOptions.builder("alpine:3.20")
                .namespace("sandbox-ns")
                .build();
        ManagedSandboxProvider.Options lifecycleOptions =
                ManagedSandboxProvider.Options.builder()
                        .destroyOnClose(false)
                        .maxActiveSandboxes(4)
                        .build();

        try (ManagedSandboxProvider provider = KubernetesSandboxProvider.create(
                k8sOptions, new InMemorySandboxStateStore(), lifecycleOptions)) {
            assertFalse(provider.options().destroyOnClose());
            assertTrue(provider.options().closeBackendOnClose());
            assertEquals(4, provider.options().maxActiveSandboxes());
            assertNotNull(provider.options().policyFingerprint());
            assertFalse(provider.options().policyFingerprint().isBlank());
            assertEquals(provider.options().policyFingerprint(), provider.policyFingerprint());
        }
    }
}
