/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.github.kongweiguang.ja.sandbox.backend.InMemorySandboxStateStore;
import io.github.kongweiguang.ja.sandbox.backend.ManagedSandboxProvider;
import io.github.kongweiguang.ja.sandbox.backend.SandboxSessionIdentity;
import io.github.kongweiguang.ja.sandbox.backend.SandboxStateStore;
import java.util.Objects;

/**
 * Convenience factory wiring {@link KubernetesSandboxBackend} into
 * {@link ManagedSandboxProvider}.
 *
 * @author kongweiguang
 */
public final class KubernetesSandboxProvider {
    private KubernetesSandboxProvider() {
    }

    /** Creates a managed provider owning a default {@link KubernetesClient}. */
    public static ManagedSandboxProvider create(KubernetesSandboxOptions options) {
        Objects.requireNonNull(options, "options");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(options);
        return wrap(backend, options, new InMemorySandboxStateStore(), defaultLifecycleOptions(options));
    }

    /** Creates a managed provider reusing a caller-owned {@link KubernetesClient}. */
    public static ManagedSandboxProvider create(
            KubernetesClient client, KubernetesSandboxOptions options) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(options, "options");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);
        return wrap(backend, options, new InMemorySandboxStateStore(), defaultLifecycleOptions(options));
    }

    /**
     * Creates a managed provider owning a default {@link KubernetesClient} with custom
     * {@link SandboxStateStore} and lifecycle options so shared-store callers need not construct
     * a {@link KubernetesClient} manually.
     */
    public static ManagedSandboxProvider create(
            KubernetesSandboxOptions options,
            SandboxStateStore stateStore,
            ManagedSandboxProvider.Options lifecycleOptions) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(stateStore, "stateStore");
        Objects.requireNonNull(lifecycleOptions, "lifecycleOptions");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(options);
        return wrap(backend, options, stateStore, resolveLifecycleOptions(options, lifecycleOptions));
    }

    /** Creates a managed provider with custom {@link SandboxStateStore} and lifecycle options. */
    public static ManagedSandboxProvider create(
            KubernetesClient client,
            KubernetesSandboxOptions options,
            SandboxStateStore stateStore,
            ManagedSandboxProvider.Options lifecycleOptions) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(stateStore, "stateStore");
        Objects.requireNonNull(lifecycleOptions, "lifecycleOptions");
        KubernetesSandboxBackend backend = new KubernetesSandboxBackend(client, options);
        return wrap(backend, options, stateStore, resolveLifecycleOptions(options, lifecycleOptions));
    }

    private static ManagedSandboxProvider.Options resolveLifecycleOptions(
            KubernetesSandboxOptions options, ManagedSandboxProvider.Options lifecycleOptions) {
        String fingerprint = lifecycleOptions.policyFingerprint() != null
                ? lifecycleOptions.policyFingerprint()
                : computeFingerprint(options);
        return lifecycleOptions.withPolicyFingerprint(fingerprint);
    }

    private static ManagedSandboxProvider wrap(
            KubernetesSandboxBackend backend,
            KubernetesSandboxOptions options,
            SandboxStateStore stateStore,
            ManagedSandboxProvider.Options lifecycleOptions) {
        return new ManagedSandboxProvider(backend, stateStore, options.policy(), lifecycleOptions);
    }

    private static ManagedSandboxProvider.Options defaultLifecycleOptions(
            KubernetesSandboxOptions options) {
        return ManagedSandboxProvider.Options.builder()
                .workspaceIdPrefix("k8s-sandbox-")
                .policyFingerprint(computeFingerprint(options))
                .closeBackendOnClose(true)
                .build();
    }

    private static String computeFingerprint(KubernetesSandboxOptions options) {
        return SandboxSessionIdentity.sha256Hex("k8s-v1|" + options.digest() + "|" + options.policy().fingerprint());
    }
}
