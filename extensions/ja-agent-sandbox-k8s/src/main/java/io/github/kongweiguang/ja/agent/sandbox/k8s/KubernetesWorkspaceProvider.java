/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.github.kongweiguang.ja.agent.workspace.sandbox.InMemorySandboxStateStore;
import io.github.kongweiguang.ja.agent.workspace.sandbox.ManagedSandboxWorkspaceProvider;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSessionIdentity;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxStateStore;
import java.util.Objects;

/**
 * Convenience factory wiring {@link KubernetesSandboxBackend} into
 * {@link ManagedSandboxWorkspaceProvider}.
 *
 * @author kongweiguang
 */
public final class KubernetesWorkspaceProvider {
    private KubernetesWorkspaceProvider() {
    }

    /** Creates a managed provider owning a default {@link KubernetesClient}. */
    public static ManagedSandboxWorkspaceProvider create(KubernetesSandboxOptions options) {
        Objects.requireNonNull(options, "options");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(options);
        return wrap(backend, options, new InMemorySandboxStateStore(), defaultLifecycleOptions(options));
    }

    /** Creates a managed provider reusing a caller-owned {@link KubernetesClient}. */
    public static ManagedSandboxWorkspaceProvider create(
            KubernetesClient client, KubernetesSandboxOptions options) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(options, "options");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);
        return wrap(backend, options, new InMemorySandboxStateStore(), defaultLifecycleOptions(options));
    }

    /** Creates a managed provider with custom {@link SandboxStateStore} and lifecycle options. */
    public static ManagedSandboxWorkspaceProvider create(
            KubernetesClient client,
            KubernetesSandboxOptions options,
            SandboxStateStore stateStore,
            ManagedSandboxWorkspaceProvider.Options lifecycleOptions) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(stateStore, "stateStore");
        Objects.requireNonNull(lifecycleOptions, "lifecycleOptions");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);
        String fingerprint = lifecycleOptions.policyFingerprint() != null
                ? lifecycleOptions.policyFingerprint()
                : computeFingerprint(options);
        ManagedSandboxWorkspaceProvider.Options effective =
                new ManagedSandboxWorkspaceProvider.Options(
                        lifecycleOptions.maxActiveSandboxes(),
                        lifecycleOptions.idleTtl(),
                        lifecycleOptions.reuseSandbox(),
                        lifecycleOptions.workspaceIdPrefix(),
                        lifecycleOptions.labels(),
                        fingerprint,
                        lifecycleOptions.closeBackendOnClose());
        return wrap(backend, options, stateStore, effective);
    }

    private static ManagedSandboxWorkspaceProvider wrap(
            KubernetesSandboxBackend backend,
            KubernetesSandboxOptions options,
            SandboxStateStore stateStore,
            ManagedSandboxWorkspaceProvider.Options lifecycleOptions) {
        return new ManagedSandboxWorkspaceProvider(backend, stateStore, options.policy(), lifecycleOptions);
    }

    private static ManagedSandboxWorkspaceProvider.Options defaultLifecycleOptions(
            KubernetesSandboxOptions options) {
        return ManagedSandboxWorkspaceProvider.Options.builder()
                .workspaceIdPrefix("k8s-sandbox-")
                .policyFingerprint(computeFingerprint(options))
                .closeBackendOnClose(true)
                .build();
    }

    private static String computeFingerprint(KubernetesSandboxOptions options) {
        return SandboxSessionIdentity.sha256Hex("k8s-v1|" + options.digest() + "|" + options.policy().fingerprint());
    }
}
