/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import io.fabric8.kubernetes.api.model.Status;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ContainerResource;
import io.fabric8.kubernetes.client.dsl.ExecListener;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.dsl.TtyExecOutputErrorable;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link KubernetesExecTransport} backed by Fabric8 Pod Exec WebSockets with bounded stream capture,
 * timeout enforcement, and cancellation-driven stream closure.
 *
 * @author kongweiguang
 */
final class Fabric8ExecTransport implements KubernetesExecTransport {
    private static final Logger LOGGER = LoggerFactory.getLogger(Fabric8ExecTransport.class);
    private final KubernetesClient client;

    Fabric8ExecTransport(KubernetesClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    /** Executes {@code argv} via Fabric8 Pod Exec, bounding stdout/stderr to {@code maxOutputBytes}. */
    @Override
    public KubernetesExecResult exec(
            String namespace,
            String podName,
            String containerName,
            List<String> argv,
            byte[] stdin,
            Duration timeout,
            int maxOutputBytes,
            CancellationToken cancellation) {
        CancellationToken token = cancellation == null ? CancellationToken.none() : cancellation;
        BoundedOutputStream stdout = new BoundedOutputStream(maxOutputBytes);
        BoundedOutputStream stderr = new BoundedOutputStream(maxOutputBytes);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicInteger exitCode = new AtomicInteger(-1);
        AtomicBoolean disconnected = new AtomicBoolean(false);
        long startNanos = System.nanoTime();

        ContainerResource container = client.pods()
                .inNamespace(namespace)
                .withName(podName)
                .inContainer(containerName);
        TtyExecOutputErrorable execSpec = stdin != null && stdin.length > 0
                ? container.readingInput(new ByteArrayInputStream(stdin))
                : container;

        ExecListener listener = new ExecListener() {
            @Override
            public void onExit(int code, Status status) {
                exitCode.set(code);
                finished.countDown();
            }

            @Override
            public void onFailure(Throwable error, Response response) {
                disconnected.set(true);
                finished.countDown();
            }

            @Override
            public void onClose(int code, String reason) {
                finished.countDown();
            }
        };

        boolean timedOut = false;
        ExecWatch watch = null;
        AutoCloseable cancelReg = null;
        try {
            watch = execSpec
                    .writingOutput(stdout)
                    .writingError(stderr)
                    .usingListener(listener)
                    .exec(argv.toArray(String[]::new));
            ExecWatch activeWatch = watch;
            cancelReg = token.onCancel(() -> {
                finished.countDown();
                activeWatch.close();
            });
            if (token.isCancelled()) {
                watch.close();
            } else {
                long timeoutMillis = Math.max(1L, timeout.toMillis());
                try {
                    timedOut = !finished.await(timeoutMillis, TimeUnit.MILLISECONDS);
                    if (timedOut || token.isCancelled()) {
                        watch.close();
                        timedOut = !token.isCancelled();
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    watch.close();
                    disconnected.set(true);
                }
            }
            if (exitCode.get() == -1 && watch.exitCode().isDone() && !watch.exitCode().isCompletedExceptionally()) {
                Integer completed = watch.exitCode().getNow(-1);
                if (completed != null) {
                    exitCode.set(completed);
                }
            }
            if (exitCode.get() == -1 && !timedOut && !token.isCancelled()) {
                // Abnormal WebSocket close (e.g. 1006/1011) without an exit status must surface
                // as disconnected so callers taint the Pod and raise ToolOutcomeUnknownException.
                disconnected.set(true);
            }
        } catch (RuntimeException error) {
            LOGGER.warn("Kubernetes Pod Exec transport failed for {}/{}: {}",
                    namespace, podName, error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage());
            disconnected.set(true);
        } finally {
            closeQuietly(cancelReg);
            if (watch != null) {
                watch.close();
            }
        }

        Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
        boolean truncated = stdout.isTruncated() || stderr.isTruncated();
        return new KubernetesExecResult(
                exitCode.get(),
                stdout.toByteArray(),
                stderr.toByteArray(),
                timedOut,
                disconnected.get(),
                truncated,
                elapsed);
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Cancellation registration cleanup must never mask exec results.
        }
    }

    /** Caps captured bytes in memory so noisy Pod commands can never exhaust host JVM heap. */
    private static final class BoundedOutputStream extends OutputStream {
        private final int limit;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private boolean truncated;

        private BoundedOutputStream(int limit) {
            this.limit = Math.max(0, limit);
        }

        @Override
        public synchronized void write(int value) {
            if (buffer.size() < limit) {
                buffer.write(value);
            } else {
                truncated = true;
            }
        }

        @Override
        public synchronized void write(byte[] data, int offset, int length) {
            if (length <= 0) {
                return;
            }
            int remaining = limit - buffer.size();
            if (remaining <= 0) {
                truncated = true;
                return;
            }
            int toCopy = Math.min(length, remaining);
            buffer.write(data, offset, toCopy);
            if (toCopy < length) {
                truncated = true;
            }
        }

        private synchronized byte[] toByteArray() {
            return buffer.toByteArray();
        }

        private synchronized boolean isTruncated() {
            return truncated;
        }
    }
}
