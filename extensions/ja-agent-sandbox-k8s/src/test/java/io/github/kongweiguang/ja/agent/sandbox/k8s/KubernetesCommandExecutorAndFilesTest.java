/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.tool.ToolOutcomeUnknownException;
import io.github.kongweiguang.ja.agent.workspace.WorkspaceException;
import io.github.kongweiguang.ja.agent.workspace.command.CommandRequest;
import io.github.kongweiguang.ja.agent.workspace.command.CommandResult;
import io.github.kongweiguang.ja.agent.workspace.file.DirectoryListing;
import io.github.kongweiguang.ja.agent.workspace.file.FileContent;
import io.github.kongweiguang.ja.agent.workspace.file.FileInfo;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Unit tests verifying positional-arg safety, path traversal confinement, and
 * {@link ToolOutcomeUnknownException} mapping for Kubernetes Pod files and commands.
 *
 * @author kongweiguang
 */
class KubernetesCommandExecutorAndFilesTest {
    @Test
    void rejectsPathTraversalAndAbsoluteOrDevicePaths() {
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("../secret"));
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("a/../../etc/passwd"));
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("/etc/passwd"));
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("C:\\Windows\\System32"));
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("//server/share"));
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("bad\0name"));
        assertThrows(WorkspaceException.class,
                () -> KubernetesWorkspaceFiles.normalizeLogicalPath("file:stream"));
        assertEquals("dir/file.txt", KubernetesWorkspaceFiles.normalizeLogicalPath("./dir//file.txt"));
    }

    @Test
    void passesCommandArgvAndExecutionKeyViaPositionalParamsWithoutShellInterpolation() {
        AtomicReference<List<String>> capturedArgv = new AtomicReference<>();
        KubernetesExecTransport transport = (ns, pod, container, argv, stdin, timeout, maxBytes, cancel) -> {
            capturedArgv.set(List.copyOf(argv));
            return new KubernetesExecTransport.KubernetesExecResult(
                    0,
                    "ok\n".getBytes(StandardCharsets.UTF_8),
                    new byte[0],
                    false,
                    false,
                    false,
                    Duration.ofMillis(5L));
        };
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20").build();
        KubernetesCommandExecutor executor = new KubernetesCommandExecutor(
                "ns", "pod-1", "sandbox", options, transport, () -> {
                    // unused
                });

        CommandResult result = executor.execute(
                new CommandRequest(List.of("echo", "$(rm -rf /)"), "sub", Duration.ofSeconds(3L), "ek-123"),
                CancellationToken.none())
                .toCompletableFuture()
                .join();

        assertEquals(0, result.exitCode());
        assertEquals("ok\n", result.stdout());
        List<String> argv = capturedArgv.get();
        assertEquals("sh", argv.get(0));
        assertEquals("-c", argv.get(1));
        assertEquals(KubernetesCommandExecutor.EXEC_WRAPPER_WITH_KEY_SCRIPT, argv.get(2));
        assertEquals("--", argv.get(3));
        assertEquals("/workspace/sub", argv.get(4));
        assertEquals("/workspace", argv.get(5));
        assertEquals("ek-123", argv.get(6));
        assertEquals("echo", argv.get(7));
        assertEquals("$(rm -rf /)", argv.get(8));
    }

    @Test
    void mapsTimeoutAndDisconnectToToolOutcomeUnknownAndTaintsSession() {
        AtomicBoolean tainted = new AtomicBoolean();
        KubernetesExecTransport timeoutTransport = (ns, pod, container, argv, stdin, timeout, maxBytes, cancel) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        -1, new byte[0], new byte[0], true, false, false, Duration.ofSeconds(2L));
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20").build();
        KubernetesCommandExecutor timeoutExec = new KubernetesCommandExecutor(
                "ns", "pod-1", "sandbox", options, timeoutTransport, () -> tainted.set(true));

        CompletionException err = assertThrows(
                CompletionException.class,
                () -> timeoutExec.execute(
                        new CommandRequest(List.of("sleep", "60"), "", null, "ek-t"),
                        CancellationToken.none())
                        .toCompletableFuture()
                        .join());
        assertTrue(err.getCause() instanceof ToolOutcomeUnknownException);
        assertTrue(tainted.get());

        tainted.set(false);
        KubernetesExecTransport disconnectTransport = (ns, pod, container, argv, stdin, timeout, maxBytes, cancel) ->
                new KubernetesExecTransport.KubernetesExecResult(
                        -1, new byte[0], new byte[0], false, true, false, Duration.ofMillis(10L));
        KubernetesWorkspaceFiles files = new KubernetesWorkspaceFiles(
                "ns", "pod-1", "sandbox", options, disconnectTransport, () -> tainted.set(true));
        assertThrows(
                ToolOutcomeUnknownException.class,
                () -> files.write("out.txt", FileContent.ofUtf8("hello"), CancellationToken.none()));
        assertTrue(tainted.get());
    }

    @Test
    void supportsPositionalReadWriteListDeleteAndStatRoundTrips() {
        KubernetesSandboxOptions options = KubernetesSandboxOptions.builder("alpine:3.20").build();
        KubernetesExecTransport transport = (ns, pod, container, argv, stdin, timeout, maxBytes, cancel) -> {
            String script = argv.get(2);
            if (script.equals(KubernetesWorkspaceFiles.WRITE_SCRIPT)) {
                assertEquals("hello", new String(stdin, StandardCharsets.UTF_8));
                return ok("F\t5\t1700000000\n");
            }
            if (script.equals(KubernetesWorkspaceFiles.READ_SCRIPT)) {
                return ok("hello");
            }
            if (script.equals(KubernetesWorkspaceFiles.LIST_SCRIPT)) {
                return ok("F\t5\t1700000000\thello.txt\0META\t1\t0\0");
            }
            if (script.equals(KubernetesWorkspaceFiles.STAT_SCRIPT)) {
                return ok("F\t5\t1700000000\n");
            }
            if (script.equals(KubernetesWorkspaceFiles.DELETE_SCRIPT)) {
                return new KubernetesExecTransport.KubernetesExecResult(
                        44, new byte[0], new byte[0], false, false, false, Duration.ZERO);
            }
            return ok("");
        };

        KubernetesWorkspaceFiles files = new KubernetesWorkspaceFiles(
                "ns", "pod-1", "sandbox", options, transport, () -> {
                    // unused
                });
        FileInfo written = files.write("hello.txt", FileContent.ofUtf8("hello"), CancellationToken.none());
        assertEquals("hello.txt", written.path());
        assertEquals(5L, written.sizeBytes());
        assertEquals("hello", files.read("hello.txt", CancellationToken.none()).asUtf8String());

        DirectoryListing listing = files.listWithMetadata(".", CancellationToken.none());
        assertEquals(1, listing.entries().size());
        assertEquals("hello.txt", listing.entries().getFirst().path());
        assertFalse(listing.truncated());
        assertTrue(files.stat("hello.txt", CancellationToken.none()).isPresent());
        assertFalse(files.delete("missing.txt", CancellationToken.none()));
    }

    private static KubernetesExecTransport.KubernetesExecResult ok(String stdout) {
        return new KubernetesExecTransport.KubernetesExecResult(
                0,
                stdout.getBytes(StandardCharsets.UTF_8),
                new byte[0],
                false,
                false,
                false,
                Duration.ofMillis(1L));
    }
}
