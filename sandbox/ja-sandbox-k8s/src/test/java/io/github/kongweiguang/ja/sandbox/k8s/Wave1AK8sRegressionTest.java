/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.Volume;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.backend.SandboxCreateRequest;
import io.github.kongweiguang.ja.sandbox.command.CommandRequest;
import io.github.kongweiguang.ja.sandbox.command.CommandResult;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for Wave 1B Kubernetes sandbox fixes: exit-code-45 collision with workdir
 * escape sentinel, Pod name suffix preservation, and bounded {@code emptyDir} size limits.
 *
 * @author kongweiguang
 */
class Wave1AK8sRegressionTest {
    @Test
    void exitCode45WithoutSentinelReturnsNormalCommandResult() throws Exception {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("busybox:1.36").build();
        KubernetesExecTransport transport = (ns, pod, container, argv, stdin, timeout, maxBytes, token) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        45,
                        "ok".getBytes(StandardCharsets.UTF_8),
                        "user exit 45".getBytes(StandardCharsets.UTF_8),
                        false,
                        false,
                        false,
                        Duration.ofMillis(5));
        KubernetesCommandExecutor executor = new KubernetesCommandExecutor(
                "default", "pod-1", "sandbox", options, transport, () -> { });
        CommandResult result = executor.execute(
                new CommandRequest(List.of("sh", "-c", "exit 45"), "", null, null),
                CancellationToken.none()).toCompletableFuture().get();
        assertEquals(45, result.exitCode());
    }

    @Test
    void exitCode45WithEscapeSentinelThrowsAccessDenied() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("busybox:1.36").build();
        KubernetesExecTransport transport = (ns, pod, container, argv, stdin, timeout, maxBytes, token) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        45,
                        new byte[0],
                        KubernetesCommandExecutor.WORK_DIR_ESCAPE_SENTINEL.getBytes(StandardCharsets.UTF_8),
                        false,
                        false,
                        false,
                        Duration.ofMillis(5));
        KubernetesCommandExecutor executor = new KubernetesCommandExecutor(
                "default", "pod-1", "sandbox", options, transport, () -> { });
        ExecutionException error = assertThrows(
                ExecutionException.class,
                () -> executor.execute(
                        new CommandRequest(List.of("ls"), "", null, null),
                        CancellationToken.none()).toCompletableFuture().get());
        assertTrue(error.getCause() instanceof SandboxException);
    }

    @Test
    void buildPodNamePreservesUniqueSuffixAndEmptyDirHasSizeLimit() {
        String longPrefix = "very-long-kubernetes-sandbox-prefix-exceeding-limit";
        String name = KubernetesPodSpecBuilder.buildPodName(
                longPrefix, "owner-id-12345", "abcdef0123456789", "uniq99");
        assertTrue(name.length() <= 63, "Pod name too long: " + name);
        assertTrue(name.endsWith("-uniq99"), "Suffix truncated: " + name);

        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("busybox:1.36").build();
        SandboxCreateRequest request = new SandboxCreateRequest(
                new SessionKey("t1", "u1", "s1"), "ws-1", options.policy(), null, Map.of());
        Pod pod = KubernetesPodSpecBuilder.build(options, "owner-1", request, "uniq99");
        for (Volume volume : pod.getSpec().getVolumes()) {
            assertNotNull(volume.getEmptyDir().getSizeLimit(),
                    "Expected emptyDir sizeLimit on volume " + volume.getName());
        }
    }
}
