/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Minimal Pod Exec transport port separating Kubernetes WebSocket streaming from file and command
 * logic so unit tests execute deterministically offline without a live cluster.
 *
 * @author kongweiguang
 */
@FunctionalInterface
interface KubernetesExecTransport {
    /** Executes {@code argv} inside the target Pod container with bounded stream capture. */
    KubernetesExecResult exec(
            String namespace,
            String podName,
            String containerName,
            List<String> argv,
            byte[] stdin,
            Duration timeout,
            int maxOutputBytes,
            CancellationToken cancellation);

    /**
     * Immutable outcome of one Pod Exec invocation with defensively cloned byte buffers.
     *
     * @author kongweiguang
     * @param exitCode remote process exit code ({@code -1} when unavailable)
     * @param stdout captured stdout bytes (possibly truncated)
     * @param stderr captured stderr bytes (possibly truncated)
     * @param timedOut whether execution exceeded the requested timeout
     * @param disconnected whether the exec WebSocket or API connection failed mid-flight
     * @param truncated whether stdout or stderr exceeded {@code maxOutputBytes}
     * @param duration elapsed wall-clock execution duration
     */
    record KubernetesExecResult(
            int exitCode,
            byte[] stdout,
            byte[] stderr,
            boolean timedOut,
            boolean disconnected,
            boolean truncated,
            Duration duration) {
        /** Defensively clones captured byte buffers and rejects negative durations. */
        public KubernetesExecResult {
            stdout = stdout == null ? new byte[0] : stdout.clone();
            stderr = stderr == null ? new byte[0] : stderr.clone();
            Objects.requireNonNull(duration, "duration");
            if (duration.isNegative()) {
                throw new IllegalArgumentException("duration cannot be negative");
            }
        }

        /** Returns a defensive copy of stdout bytes. */
        @Override
        public byte[] stdout() {
            return stdout.clone();
        }

        /** Returns a defensive copy of stderr bytes. */
        @Override
        public byte[] stderr() {
            return stderr.clone();
        }

        /** Decodes captured stdout bytes as UTF-8. */
        String stdoutUtf8() {
            return new String(stdout, StandardCharsets.UTF_8);
        }

        /** Decodes captured stderr bytes as UTF-8. */
        String stderrUtf8() {
            return new String(stderr, StandardCharsets.UTF_8);
        }

        /** Uses content-based array equality. */
        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof KubernetesExecResult that)) {
                return false;
            }
            return exitCode == that.exitCode
                    && timedOut == that.timedOut
                    && disconnected == that.disconnected
                    && truncated == that.truncated
                    && Arrays.equals(stdout, that.stdout)
                    && Arrays.equals(stderr, that.stderr)
                    && duration.equals(that.duration);
        }

        /** Uses content-based array hashing matching {@link #equals(Object)}. */
        @Override
        public int hashCode() {
            int result = Integer.hashCode(exitCode);
            result = 31 * result + Arrays.hashCode(stdout);
            result = 31 * result + Arrays.hashCode(stderr);
            result = 31 * result + Boolean.hashCode(timedOut);
            result = 31 * result + Boolean.hashCode(disconnected);
            result = 31 * result + Boolean.hashCode(truncated);
            result = 31 * result + duration.hashCode();
            return result;
        }
    }
}
