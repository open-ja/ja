/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local.internal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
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
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Atomic file publication, durable byte writes, temp-file cleanup, scoped recursive deletion,
 * and striped JVM / cross-process file locking helpers for local file stores.
 *
 * <p>Generic writes via {@link #writeAtomically(Path, byte[])} fall back cleanly to
 * {@link StandardCopyOption#REPLACE_EXISTING} when atomic rename is unavailable, while
 * {@link #moveAtomicallyStrict(Path, Path, DirectorySyncer)} fails fast without fallback and
 * distinguishes post-rename directory-sync failures so callers preserve published state.
 *
 * @author kongweiguang
 */
public final class LocalAtomicFiles {
    private static final Logger LOGGER = LoggerFactory.getLogger(LocalAtomicFiles.class);
    private static final int LOCK_STRIPES = 64;
    private static final ReentrantLock[] LOCKS = createLocks();

    private LocalAtomicFiles() {
    }

    /** Filesystem directory-sync boundary isolated for durability fault testing. */
    @FunctionalInterface
    public interface DirectorySyncer {
        /** Forces directory metadata to stable storage. */
        void force(Path directory) throws IOException;
    }

    /** Marks a directory-sync failure occurring after an atomic rename already published target. */
    public static final class PostRenameDurabilityException extends IOException {
        /** Creates an exception wrapping a post-rename sync failure for {@code path}. */
        public PostRenameDurabilityException(Path path, IOException cause) {
            super("Directory sync failed after publishing " + path, cause);
        }
    }

    /** Returns whether {@code failure} or any cause in its chain is a post-rename sync error. */
    public static boolean causedByPostRenameFailure(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof PostRenameDurabilityException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** Creates {@code directory} if absent and returns its canonical real path. */
    public static Path ensureDirectory(Path directory) throws IOException {
        Objects.requireNonNull(directory, "directory");
        Path normalized = directory.toAbsolutePath().normalize();
        Files.createDirectories(normalized);
        return normalized.toRealPath();
    }

    /** IO-throwing supplier used with {@link #runUninterruptibly(IoSupplier)}. */
    @FunctionalInterface
    public interface IoSupplier<T> {
        /** Runs the I/O action and returns its result. */
        T get() throws IOException;
    }

    /** IO-throwing void action used with {@link #runUninterruptibly(IoRunnable)}. */
    @FunctionalInterface
    public interface IoRunnable {
        /** Runs the I/O action. */
        void run() throws IOException;
    }

    /**
     * Runs an I/O action with {@link Thread#interrupted()} temporarily cleared so NIO
     * {@link FileChannel} calls cannot throw {@link java.nio.channels.ClosedByInterruptException}
     * during durability or lock operations, then restores the interrupt flag on exit.
     */
    public static <T> T runUninterruptibly(IoSupplier<T> action) throws IOException {
        Objects.requireNonNull(action, "action");
        boolean interrupted = Thread.interrupted();
        try {
            return action.get();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Runs a void I/O action while temporarily clearing and restoring thread interruption. */
    public static void runUninterruptibly(IoRunnable action) throws IOException {
        Objects.requireNonNull(action, "action");
        runUninterruptibly(() -> {
            action.run();
            return null;
        });
    }

    /** Writes {@code content} completely into {@code target} and forces both data and metadata. */
    public static void writeBytesDurably(Path target, byte[] content) throws IOException {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(content, "content");
        runUninterruptibly(() -> {
            try (FileChannel channel = FileChannel.open(
                    target, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
        });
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
            writeBytesDurably(temporary, content);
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
            deleteQuietly(temporary, "temporary file");
        }
    }

    /**
     * Replaces {@code target} strictly with {@link StandardCopyOption#ATOMIC_MOVE} and then forces
     * its parent directory via {@code syncer}, wrapping post-rename sync errors in
     * {@link PostRenameDurabilityException}.
     */
    public static void moveAtomicallyStrict(Path temporary, Path target, DirectorySyncer syncer)
            throws IOException {
        Objects.requireNonNull(temporary, "temporary");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(syncer, "syncer");
        Path parent = target.getParent();
        if (parent == null) {
            throw new IOException("Target path must include a parent directory: " + target);
        }
        Files.move(
                temporary,
                target,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        try {
            syncer.force(parent);
        } catch (IOException error) {
            throw new PostRenameDurabilityException(target, error);
        }
    }

    /** Best-effort deletion of {@code path}, logging a warning if removal fails. */
    public static void deleteQuietly(Path path, String description) {
        if (path == null) {
            return;
        }
        try {
            Files.deleteIfExists(path);
        } catch (IOException error) {
            LOGGER.warn("Failed to delete {} {}", description, path, error);
        }
    }

    /** Removes regular files in {@code directory} whose filename matches {@code nameMatcher}. */
    public static void cleanupMatchingFiles(
            Path directory, Predicate<String> nameMatcher, String description) {
        if (directory == null || !Files.isDirectory(directory)) {
            return;
        }
        try (Stream<Path> files = Files.list(directory)) {
            files.filter(Files::isRegularFile)
                    .filter(path -> {
                        Path fileName = path.getFileName();
                        return fileName != null && nameMatcher.test(fileName.toString());
                    })
                    .forEach(path -> deleteQuietly(path, description));
        } catch (IOException error) {
            LOGGER.warn("Failed to scan directory {} for {}", directory, description, error);
        }
    }

    /** Recursively removes regular files under {@code directory} matching {@code nameMatcher}. */
    public static void cleanupMatchingFilesRecursively(
            Path directory, Predicate<String> nameMatcher, String description) {
        if (directory == null || !Files.isDirectory(directory)) {
            return;
        }
        try (Stream<Path> files = Files.walk(directory)) {
            files.filter(Files::isRegularFile)
                    .filter(path -> {
                        Path fileName = path.getFileName();
                        return fileName != null && nameMatcher.test(fileName.toString());
                    })
                    .forEach(path -> deleteQuietly(path, description));
        } catch (IOException error) {
            LOGGER.warn("Failed to walk directory {} for {}", directory, description, error);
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

    /**
     * Serializes {@code action} across JVM threads and OS processes on a fixed 64-stripe lock
     * pool under {@code locksDirectory}, keyed solely by {@code lockKey} so processes mounting
     * the same directory at different paths share the same stripe file.
     */
    public static <T> T withStripeFileLock(
            Path locksDirectory,
            String lockKey,
            Function<IOException, RuntimeException> errorMapper,
            Supplier<T> action) {
        Objects.requireNonNull(locksDirectory, "locksDirectory");
        Objects.requireNonNull(lockKey, "lockKey");
        int stripe = Math.floorMod(lockKey.hashCode(), LOCK_STRIPES);
        Path lockPath = locksDirectory.resolve(
                String.format(Locale.ROOT, "stripe-%02d.lock", stripe));
        return withFileLock(LOCKS[stripe], lockPath, errorMapper, action);
    }

    /** Executes {@code action} holding both {@code jvmLock} and an OS {@link FileLock} on {@code lockPath}. */
    public static <T> T withFileLock(
            ReentrantLock jvmLock,
            Path lockPath,
            Function<IOException, RuntimeException> errorMapper,
            Supplier<T> action) {
        Objects.requireNonNull(jvmLock, "jvmLock");
        Objects.requireNonNull(lockPath, "lockPath");
        Objects.requireNonNull(errorMapper, "errorMapper");
        Objects.requireNonNull(action, "action");
        jvmLock.lock();
        boolean interrupted = false;
        try {
            FileChannel channel = null;
            FileLock fileLock = null;
            try {
                // Retry FileLockInterruptionException cleanly so external interrupts never abort
                // lock acquisition mid-transition while still preserving the interrupt flag.
                Object[] acquired = null;
                while (acquired == null) {
                    interrupted |= Thread.interrupted();
                    try {
                        FileChannel opened = FileChannel.open(
                                lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                        try {
                            acquired = new Object[] {opened, opened.lock()};
                        } catch (java.nio.channels.FileLockInterruptionException retry) {
                            interrupted = true;
                            opened.close();
                        } catch (IOException | RuntimeException | Error lockError) {
                            opened.close();
                            throw lockError;
                        }
                    } catch (java.nio.channels.ClosedByInterruptException retry) {
                        interrupted = true;
                    }
                }
                channel = (FileChannel) acquired[0];
                fileLock = (FileLock) acquired[1];
                return action.get();
            } catch (IOException error) {
                throw errorMapper.apply(error);
            } finally {
                FileLock lockToRelease = fileLock;
                FileChannel channelToClose = channel;
                if (lockToRelease != null || channelToClose != null) {
                    try {
                        runUninterruptibly(() -> {
                            IOException firstError = null;
                            try {
                                if (lockToRelease != null) {
                                    lockToRelease.release();
                                }
                            } catch (IOException releaseError) {
                                firstError = releaseError;
                            } finally {
                                if (channelToClose != null) {
                                    try {
                                        channelToClose.close();
                                    } catch (IOException closeError) {
                                        if (firstError == null) {
                                            firstError = closeError;
                                        } else {
                                            firstError.addSuppressed(closeError);
                                        }
                                    }
                                }
                            }
                            if (firstError != null) {
                                throw firstError;
                            }
                        });
                    } catch (IOException closeError) {
                        LOGGER.warn("Failed to release lock file {}", lockPath, closeError);
                    }
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            jvmLock.unlock();
        }
    }

    /** Forces directory metadata to stable storage, ignoring unsupported/Windows-denied handles. */
    public static void forceDirectoryBestEffort(Path directory) throws IOException {
        if (directory == null) {
            return;
        }
        runUninterruptibly(() -> {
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
        });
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
