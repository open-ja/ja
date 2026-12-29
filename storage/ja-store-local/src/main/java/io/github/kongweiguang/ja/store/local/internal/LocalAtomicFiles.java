/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local.internal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Atomic file publication, scoped recursive deletion, and striped per-key locking helpers for
 * local file stores.
 *
 * <p>Writes go through a same-directory temp file forced to disk before replacing the target with
 * {@link StandardCopyOption#ATOMIC_MOVE} (falling back cleanly to {@code REPLACE_EXISTING} on
 * filesystems without atomic move semantics). Temp files are always cleaned up on failure.
 *
 * @author kongweiguang
 */
public final class LocalAtomicFiles {
    private static final Logger LOGGER = LoggerFactory.getLogger(LocalAtomicFiles.class);
    private static final int LOCK_STRIPES = 64;
    private static final ReentrantLock[] LOCKS = createLocks();

    private LocalAtomicFiles() {
    }

    /** Creates {@code directory} if absent and returns its canonical real path. */
    public static Path ensureDirectory(Path directory) throws IOException {
        Objects.requireNonNull(directory, "directory");
        Path normalized = directory.toAbsolutePath().normalize();
        Files.createDirectories(normalized);
        return normalized.toRealPath();
    }

    /**
     * Atomically writes {@code content} to {@code target}, ensuring parent directories exist and
     * removing any temporary file on failure.
     */
    public static void writeAtomically(Path target, byte[] content) throws IOException {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(content, "content");
        Path parent = target.getParent();
        if (parent == null) {
            throw new IOException("Target path must include a parent directory: " + target);
        }
        Files.createDirectories(parent);
        Path temporary = Files.createTempFile(parent, ".ja-", ".tmp");
        try {
            try (FileChannel channel = FileChannel.open(
                    temporary, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            try {
                Files.move(
                        temporary,
                        target,
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException fallback) {
                LOGGER.debug("Atomic move unavailable for {}; falling back to REPLACE_EXISTING", target);
                Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
            }
            forceDirectoryBestEffort(parent);
        } finally {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException cleanupError) {
                LOGGER.warn("Failed to remove temporary file {}", temporary, cleanupError);
            }
        }
    }

    /**
     * Deletes {@code target} and all descendants idempotently while enforcing strict containment
     * strictly inside {@code root}.
     *
     * <p>Intentionally does not prune ancestor hash directories so concurrent sibling sessions
     * sharing tenant or user hash prefixes never race on parent deletion.
     */
    public static void deleteRecursively(Path root, Path target) throws IOException {
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(target, "target");
        Path normalizedRoot = root.toAbsolutePath().normalize();
        Path normalizedTarget = target.toAbsolutePath().normalize();
        if (!normalizedTarget.startsWith(normalizedRoot) || normalizedTarget.equals(normalizedRoot)) {
            throw new SecurityException("Delete target escapes storage root: " + target);
        }
        if (!Files.exists(normalizedTarget)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(normalizedTarget)) {
            List<Path> ordered = paths.sorted(Comparator.reverseOrder()).toList();
            for (Path entry : ordered) {
                Files.deleteIfExists(entry);
            }
        }
    }

    /** Executes {@code action} under a striped JVM lock keyed by {@code lockKey}. */
    public static <T> T withStripeLock(Object lockKey, Supplier<T> action) {
        Objects.requireNonNull(lockKey, "lockKey");
        Objects.requireNonNull(action, "action");
        ReentrantLock lock = LOCKS[Math.floorMod(lockKey.hashCode(), LOCKS.length)];
        lock.lock();
        try {
            return action.get();
        } finally {
            lock.unlock();
        }
    }

    /** Executes a void {@code action} under a striped JVM lock keyed by {@code lockKey}. */
    public static void withStripeLock(Object lockKey, Runnable action) {
        Objects.requireNonNull(action, "action");
        withStripeLock(lockKey, () -> {
            action.run();
            return null;
        });
    }

    private static void forceDirectoryBestEffort(Path directory) throws IOException {
        FileChannel channel;
        try {
            channel = FileChannel.open(directory, StandardOpenOption.READ);
        } catch (UnsupportedOperationException error) {
            LOGGER.debug("Directory sync unsupported for {}: {}", directory, error.toString());
            return;
        } catch (AccessDeniedException error) {
            if (isWindowsPlatform()) {
                LOGGER.debug("Directory sync denied on Windows for {}: {}", directory, error.toString());
                return;
            }
            throw error;
        }
        try (channel) {
            channel.force(true);
        }
    }

    private static boolean isWindowsPlatform() {
        return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    }

    private static ReentrantLock[] createLocks() {
        ReentrantLock[] locks = new ReentrantLock[LOCK_STRIPES];
        for (int index = 0; index < locks.length; index++) {
            locks[index] = new ReentrantLock();
        }
        return locks;
    }
}
