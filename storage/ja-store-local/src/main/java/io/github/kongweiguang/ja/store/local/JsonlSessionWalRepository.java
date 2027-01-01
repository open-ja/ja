/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.memory.SessionState;
import io.github.kongweiguang.ja.agent.store.memory.SessionStoreJson;
import io.github.kongweiguang.ja.agent.store.wal.SessionIndexEntry;
import io.github.kongweiguang.ja.agent.store.wal.SessionWalRepository;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore.DirectorySyncer;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore.DurabilityMode;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore.LockMode;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore.PostAppendSyncer;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import io.github.kongweiguang.ja.store.local.internal.LocalPathHasher;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Local JSONL {@link SessionWalRepository} implementing SHA-256 tenant-partitioned files,
 * striped JVM / cross-process {@link java.nio.channels.FileLock} serialization, cache validation
 * with racy-mtime tail checks, truncated-tail recovery, and {@code .bak} attachment rollback.
 *
 * <p>All Ja 1.0 state-machine transitions, idempotency bindings, fencing checks, cursor ordering,
 * and retention safeguards execute once inside
 * {@link io.github.kongweiguang.ja.agent.store.wal.StateMachineAgentStore}.
 *
 * @author kongweiguang
 */
final class JsonlSessionWalRepository implements SessionWalRepository {
    private static final String FILE_SUFFIX = ".jsonl";
    private static final String LOCKS_DIRECTORY_NAME = ".locks";
    private static final String CHILD_ADMISSION_LOCK_FILE = "child-admission.lock";
    private static final String ATTACHMENT_SUFFIX = ".attachments";
    private static final String ATTACHMENT_FILE_SUFFIX = ".bin";
    private static final long MAX_ATTACHMENT_READ_BYTES = LocalFileAttachmentBlobStore.DEFAULT_MAX_OBJECT_BYTES;
    private static final long RACY_MTIME_WINDOW_MS = 50L;
    private static final int MAX_TAIL_CHECK_BYTES = 64 * 1024;
    private static final Logger LOGGER = LoggerFactory.getLogger(JsonlSessionWalRepository.class);
    private static final ReentrantLock CHILD_ADMISSION_LOCK = new ReentrantLock();

    private final Path directory;
    private final Path locksDirectory;
    private final DirectorySyncer directorySyncer;
    private final Clock clock;
    private final boolean useAtomicRewrite;
    private final DurabilityMode durabilityMode;
    private final LockMode lockMode;
    private final PostAppendSyncer postAppendSyncer;
    private final java.util.function.Consumer<SessionKey> onSessionDeleted;
    private final ConcurrentHashMap<Path, CachedLog> logCache = new ConcurrentHashMap<>();

    JsonlSessionWalRepository(
            Path directory,
            DirectorySyncer directorySyncer,
            Clock clock,
            boolean useAtomicRewrite,
            DurabilityMode durabilityMode,
            LockMode lockMode,
            PostAppendSyncer postAppendSyncer,
            java.util.function.Consumer<SessionKey> onSessionDeleted) {
        Objects.requireNonNull(directory, "directory");
        this.directorySyncer = Objects.requireNonNull(directorySyncer, "directorySyncer");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.useAtomicRewrite = useAtomicRewrite;
        this.durabilityMode = Objects.requireNonNull(durabilityMode, "durabilityMode");
        this.lockMode = Objects.requireNonNull(lockMode, "lockMode");
        this.postAppendSyncer = postAppendSyncer;
        this.onSessionDeleted = onSessionDeleted;
        try {
            this.directory = LocalAtomicFiles.ensureDirectory(directory);
            this.locksDirectory = LocalAtomicFiles.ensureDirectory(
                    this.directory.resolve(LOCKS_DIRECTORY_NAME));
            cleanupExistingSessionTemps();
        } catch (IOException error) {
            throw new SessionStorageException(
                    "Cannot create session directory: " + directory, error);
        }
    }

    @Override
    public Clock clock() {
        return clock;
    }

    @Override
    public <T> T withSessionLock(SessionKey key, Function<SessionHandle, T> action) {
        Path path = fileFor(key);
        return withLock(path, () -> action.apply(new JsonlSessionHandle(key, path, true)));
    }

    @Override
    public <T> T withChildAdmissionLock(
            SessionKey parentKey,
            SessionKey childKey,
            BiFunction<SessionHandle, SessionHandle, T> action) {
        Path parentPath = fileFor(parentKey);
        Path childPath = fileFor(childKey);
        // Hold only child-admission.lock so per-file stripe locks acquired by handles and
        // sibling scans never nest two stripe FileLocks or violate lock ordering.
        return withChildAdmissionLock(() -> action.apply(
                new JsonlSessionHandle(parentKey, parentPath, false),
                new JsonlSessionHandle(childKey, childPath, false)));
    }

    @Override
    public <T> T withAdmissionGuard(SessionKey key, Supplier<T> action) {
        return withChildAdmissionLock(action);
    }

    @Override
    public Optional<StoredAttachment> findAttachment(SessionKey key, String attachmentId) {
        Path path = fileFor(key);
        requireSafeAttachmentId(attachmentId);
        return withLock(path, () -> readAttachmentPayload(path, key, attachmentId));
    }

    @Override
    public List<SessionIndexEntry> listSessionIndex() {
        List<SessionIndexEntry> entries = new ArrayList<>();
        for (Path path : sessionFiles()) {
            withLock(path, () -> {
                SessionState state = readVerifiedState(path);
                if (state != null) {
                    entries.add(SessionIndexEntry.fromState(state));
                }
                return null;
            });
        }
        return entries;
    }

    /**
     * Per-session persistence handle executing directly when the caller holds the stripe lock or
     * acquiring the stripe lock per operation when scoped under {@code child-admission.lock}.
     */
    private final class JsonlSessionHandle implements SessionWalRepository.SessionHandle {
        private final SessionKey key;
        private final Path path;
        private final boolean lockHeld;
        private Log loadedLog;

        private JsonlSessionHandle(SessionKey key, Path path, boolean lockHeld) {
            this.key = key;
            this.path = path;
            this.lockHeld = lockHeld;
        }

        @Override
        public SessionKey key() {
            return key;
        }

        @Override
        public boolean exists() {
            return runLocked(() -> Files.exists(path));
        }

        @Override
        public Optional<SessionState> loadForRead() {
            return runLocked(() -> {
                SessionState state = readLog(path).state();
                if (state == null) {
                    return Optional.empty();
                }
                verifyHeaderKey(state, key, path);
                return Optional.of(state);
            });
        }

        @Override
        public Optional<SessionState> loadForMutation() {
            return runLocked(() -> {
                Log log = readLog(path);
                if (log.state() == null) {
                    loadedLog = log;
                    return Optional.empty();
                }
                verifyHeaderKey(log.state(), key, path);
                // Evict before returning so any failed validation or write never poisons cache.
                logCache.remove(path);
                loadedLog = log;
                return Optional.of(log.state());
            });
        }

        @Override
        public long persistedWalLineCount() {
            return loadedLog == null ? 0L : loadedLog.lines().size();
        }

        @Override
        public boolean requiresRewrite() {
            return useAtomicRewrite || (loadedLog != null && loadedLog.requiresRewrite());
        }

        @Override
        public List<String> existingLines() {
            return loadedLog == null ? List.of() : loadedLog.lines();
        }

        @Override
        public void create(
                SessionState state, String headerLine, List<StoredAttachment> attachments) {
            runLocked(() -> {
                publishWithAttachments(
                        path, attachments, () -> writeLog(path, state, List.of(headerLine)));
                return null;
            });
        }

        @Override
        public void append(
                SessionState state, List<String> walLines, List<StoredAttachment> attachments) {
            runLocked(() -> {
                List<String> existing = loadedLog == null ? List.of() : loadedLog.lines();
                publishWithAttachments(
                        path, attachments, () -> appendLines(path, walLines, state, existing));
                return null;
            });
        }

        @Override
        public void rewrite(
                SessionState state, List<String> walLines, List<StoredAttachment> attachments) {
            runLocked(() -> {
                publishWithAttachments(
                        path, attachments, () -> writeLog(path, state, walLines));
                return null;
            });
        }

        @Override
        public void delete() {
            runLocked(() -> {
                try {
                    Files.deleteIfExists(path);
                    removeSessionArtifacts(path);
                    if (onSessionDeleted != null) {
                        try {
                            onSessionDeleted.accept(key);
                        } catch (RuntimeException cleanupError) {
                            LOGGER.warn("Failed to clean sibling local store artifacts for session {}",
                                    key.sessionId(), cleanupError);
                        }
                    }
                    return null;
                } catch (IOException error) {
                    logCache.remove(path);
                    throw new SessionStorageException("Cannot delete session file: " + path, error);
                }
            });
        }

        private <T> T runLocked(Supplier<T> action) {
            return lockHeld ? action.get() : withLock(path, action);
        }
    }

    private Optional<StoredAttachment> readAttachmentPayload(
            Path path, SessionKey key, String attachmentId) {
        SessionState state = readLog(path).state();
        if (state == null) {
            return Optional.empty();
        }
        verifyHeaderKey(state, key, path);
        Optional<AttachmentRef> refOpt = state.findAttachmentRef(attachmentId);
        if (refOpt.isEmpty()) {
            return Optional.empty();
        }
        AttachmentRef expected = refOpt.get();
        Path file = attachmentFile(path, attachmentId);
        try {
            if (!Files.isRegularFile(file)) {
                throw new SessionStorageException(
                        "Missing attachment payload '" + attachmentId + "' for session file: " + path,
                        null);
            }
            long boundedLimit = Math.min(expected.sizeBytes(), MAX_ATTACHMENT_READ_BYTES);
            int readLimit = Math.toIntExact(boundedLimit + 1L);
            byte[] bytes;
            try (InputStream input = Files.newInputStream(file)) {
                bytes = input.readNBytes(readLimit);
            }
            if (bytes.length > boundedLimit) {
                throw JaException.invalidAttachment(
                        "Attachment payload '" + attachmentId + "' exceeds its read limit");
            }
            if (bytes.length != expected.sizeBytes()) {
                throw JaException.internalError(
                        "Attachment size mismatch for " + attachmentId
                                + ": expected " + expected.sizeBytes() + " but got " + bytes.length,
                        null);
            }
            if (!LocalPathHasher.sha256Hex(bytes).equalsIgnoreCase(expected.sha256())) {
                throw JaException.internalError(
                        "Attachment SHA-256 digest mismatch for " + attachmentId, null);
            }
            return Optional.of(new StoredAttachment(expected, bytes));
        } catch (IOException error) {
            throw new SessionStorageException(
                    "Cannot read attachment payload '" + attachmentId + "' for session file: " + path,
                    error);
        }
    }

    private void removeSessionArtifacts(Path path) {
        logCache.remove(path);
        deleteDirectoryRecursively(attachmentDirectory(path));
        cleanupOrphanedLogTemps(path);
    }

    /**
     * Replays all non-blank log lines into a {@link SessionState}, reusing the in-memory cache
     * whenever authoritative in {@link LockMode#IN_PROCESS} or whenever {@code (fileSize,
     * lastModifiedTime, fileKey)} (plus a tail-bytes check within the racy-mtime window) still
     * matches in {@link LockMode#CROSS_PROCESS}.
     *
     * <p>A trailing line failing JSON syntax parsing after a valid header is treated as a
     * truncated crash tail and marked {@code requiresRewrite} so the next mutation heals the
     * file via full atomic rewrite. Corrupt headers, mid-file corruption, and invalid domain
     * transitions always fail fast with {@link SessionStorageException}.
     */
    private Log readLog(Path path) {
        if (lockMode == LockMode.IN_PROCESS) {
            CachedLog hit = logCache.get(path);
            if (hit != null) {
                return new Log(hit.state, hit.lines, hit.requiresRewrite);
            }
        }
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(path, BasicFileAttributes.class);
        } catch (NoSuchFileException missing) {
            logCache.remove(path);
            return Log.empty();
        } catch (IOException error) {
            logCache.remove(path);
            throw new SessionStorageException("Cannot stat session file: " + path, error);
        }
        CachedLog hit = logCache.get(path);
        // Use cache-creation timestamp for Git-style racy-clean checks, and always recheck tail
        // bytes when fileKey is unavailable (e.g. Windows NTFS).
        if (hit != null
                && hit.fileSize == attrs.size()
                && hit.lastModifiedTime.equals(attrs.lastModifiedTime())
                && Objects.equals(hit.fileKey, attrs.fileKey())
                && (attrs.fileKey() != null && !isRacyCache(hit.cachedAtMs, hit.lastModifiedTime)
                        || tailMatches(path, attrs.size(), hit.tail))) {
            return new Log(hit.state, hit.lines, hit.requiresRewrite);
        }
        try {
            TailInfo tailInfo = readTailInfo(path, attrs.size());
            String source = path.toString();
            List<String> validLines = new ArrayList<>();
            boolean[] tailCorrupted = new boolean[1];
            // Use FileInputStream (non-InterruptibleChannel) so thread interrupts cannot abort replay.
            SessionState state = LocalAtomicFiles.runUninterruptibly(() -> {
                SessionState replayed = null;
                try (BufferedReader reader = new BufferedReader(new java.io.InputStreamReader(
                        new java.io.FileInputStream(path.toFile()), StandardCharsets.UTF_8))) {
                    String pending = nextNonBlankLine(reader);
                    int lineIndex = 0;
                    while (pending != null) {
                        String current = pending;
                        String next = nextNonBlankLine(reader);
                        lineIndex++;
                        ObjectNode object;
                        try {
                            object = SessionStoreJson.parseLineNode(current);
                        } catch (JaException parseError) {
                            if (next == null && replayed != null) {
                                LOGGER.warn("Truncating corrupt trailing JSONL line {} in {}", lineIndex, path);
                                tailCorrupted[0] = true;
                                break;
                            }
                            throw parseError;
                        }
                        replayed = SessionStoreJson.replayLine(replayed, object, source, clock);
                        validLines.add(current);
                        pending = next;
                    }
                }
                return replayed;
            });
            boolean requiresRewrite = tailCorrupted[0] || tailInfo.missingTrailingNewline();
            if (state != null) {
                logCache.put(
                        path,
                        new CachedLog(
                                state,
                                validLines,
                                attrs.size(),
                                attrs.lastModifiedTime(),
                                attrs.fileKey(),
                                System.currentTimeMillis(),
                                tailInfo.tail(),
                                requiresRewrite));
            } else {
                logCache.remove(path);
            }
            return new Log(state, validLines, requiresRewrite);
        } catch (IOException error) {
            logCache.remove(path);
            throw new SessionStorageException("Cannot read session file: " + path, error);
        } catch (RuntimeException error) {
            logCache.remove(path);
            if (error instanceof SessionStorageException storageException) {
                throw storageException;
            }
            throw new SessionStorageException("Cannot replay session file: " + path, error);
        }
    }

    /** Reads at most the trailing 64 KiB from EOF to compute newline status and tail snapshot. */
    private static TailInfo readTailInfo(Path path, long fileSize) throws IOException {
        if (fileSize <= 0L) {
            return new TailInfo(false, TailSnapshot.UNKNOWN);
        }
        int window = (int) Math.min(fileSize, MAX_TAIL_CHECK_BYTES);
        long startOffset = fileSize - window;
        byte[] bytes = new byte[window];
        LocalAtomicFiles.runUninterruptibly(() -> {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
                channel.position(startOffset);
                while (buffer.hasRemaining()) {
                    int read = channel.read(buffer);
                    if (read < 0) {
                        break;
                    }
                }
            }
        });
        boolean missingTrailingNewline = bytes[bytes.length - 1] != '\n';
        TailSnapshot tail = tailOf(bytes, startOffset > 0L);
        return new TailInfo(missingTrailingNewline, tail);
    }

    /** Returns the next non-blank line from {@code reader}, or {@code null} at EOF. */
    private static String nextNonBlankLine(BufferedReader reader) throws IOException {
        String line;
        while ((line = reader.readLine()) != null) {
            for (int index = 0; index < line.length(); index++) {
                if (!Character.isWhitespace(line.charAt(index))) {
                    return line;
                }
            }
        }
        return null;
    }

    /** Returns whether the file timestamp was still inside the coarse mtime window when cached. */
    private static boolean isRacyCache(long cachedAtMs, FileTime lastModifiedTime) {
        return lastModifiedTime == null
                || Math.abs(cachedAtMs - lastModifiedTime.toMillis()) < RACY_MTIME_WINDOW_MS;
    }

    /** Captures the trailing non-blank line bytes (including line terminators) for racy-mtime checks. */
    private static TailSnapshot tailOf(byte[] raw) {
        return tailOf(raw, false);
    }

    private static TailSnapshot tailOf(byte[] raw, boolean truncatedPrefix) {
        int end = raw.length;
        while (end > 0 && (raw[end - 1] == '\n' || raw[end - 1] == '\r')) {
            end--;
        }
        int start = end;
        while (start > 0 && raw[start - 1] != '\n' && raw[start - 1] != '\r') {
            start--;
        }
        int length = raw.length - start;
        if (length == 0 || length > MAX_TAIL_CHECK_BYTES || (truncatedPrefix && start == 0)) {
            return TailSnapshot.UNKNOWN;
        }
        return new TailSnapshot(new String(raw, start, length, StandardCharsets.UTF_8), length);
    }

    /** Reads and compares only the tail line bytes when a cached file hits the racy-mtime window. */
    private static boolean tailMatches(Path path, long fileSize, TailSnapshot expected) {
        if (expected == null || expected.text() == null || expected.byteLength() <= 0) {
            return false;
        }
        if (fileSize < expected.byteLength()) {
            return false;
        }
        long offset = fileSize - expected.byteLength();
        ByteBuffer buffer = ByteBuffer.allocate(expected.byteLength());
        try {
            boolean complete = LocalAtomicFiles.runUninterruptibly(() -> {
                try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
                    channel.position(offset);
                    while (buffer.hasRemaining()) {
                        int read = channel.read(buffer);
                        if (read < 0) {
                            return false;
                        }
                    }
                    return true;
                }
            });
            if (!complete) {
                return false;
            }
        } catch (IOException error) {
            return false;
        }
        String actual = new String(buffer.array(), StandardCharsets.UTF_8);
        return expected.text().equals(actual);
    }

    private SessionState readVerifiedState(Path path) {
        SessionState state = readLog(path).state();
        if (state == null) {
            return null;
        }
        if (!fileFor(state.snapshot().key()).equals(path)) {
            throw new SessionStorageException(
                    "Session file name does not match stored header identity: " + path, null);
        }
        return state;
    }

    private static void verifyHeaderKey(SessionState state, SessionKey key, Path path) {
        SessionKey stored = state.snapshot().key();
        if (!stored.equals(key)) {
            throw new SessionStorageException(
                    "Session header identity mismatch in " + path + " (expected "
                            + key.tenantId() + "/" + key.userId() + "/" + key.sessionId()
                            + " but stored " + stored.tenantId() + "/" + stored.userId() + "/"
                            + stored.sessionId() + ")",
                    null);
        }
    }

    private void cleanupExistingSessionTemps() {
        try {
            for (Path path : sessionFiles()) {
                withLock(path, () -> {
                    cleanupOrphanedLogTemps(path);
                    cleanupAttachmentTemps(attachmentDirectory(path));
                    return null;
                });
            }
        } catch (RuntimeException error) {
            LOGGER.warn("Failed to clean orphaned temp files under {}", directory, error);
        }
    }

    private static String requireSafeAttachmentId(String attachmentId) {
        if (attachmentId == null || attachmentId.isBlank()) {
            throw JaException.invalidArgument("attachmentId cannot be null or blank");
        }
        if (attachmentId.length() > 256) {
            throw JaException.invalidArgument("attachmentId exceeds maximum length of 256");
        }
        if (attachmentId.equals(".") || attachmentId.equals("..") || attachmentId.contains("..")) {
            throw JaException.invalidArgument("attachmentId contains an unsafe path segment");
        }
        for (int index = 0; index < attachmentId.length(); index++) {
            char character = attachmentId.charAt(index);
            if (character == '/' || character == '\\' || character == '\u0000'
                    || Character.isISOControl(character)) {
                throw JaException.invalidArgument("attachmentId contains an unsafe character");
            }
        }
        return attachmentId;
    }

    /** Writes attachments before log publication, restoring {@code .bak} copies if publish fails pre-rename. */
    private void publishWithAttachments(
            Path path, List<StoredAttachment> attachments, Runnable logPublisher) {
        AttachmentWrite written;
        try {
            written = writeAttachments(path, attachments);
        } catch (RuntimeException error) {
            logCache.remove(path);
            throw error;
        }
        try {
            logPublisher.run();
            cleanupAttachmentBackups(written);
        } catch (RuntimeException error) {
            logCache.remove(path);
            rollbackAttachments(written, error);
            throw error;
        }
    }

    private AttachmentWrite writeAttachments(Path sessionPath, List<StoredAttachment> attachments) {
        if (attachments == null || attachments.isEmpty()) {
            return AttachmentWrite.none();
        }
        for (StoredAttachment attachment : attachments) {
            requireSafeAttachmentId(attachment.reference().attachmentId());
        }
        Path attachmentDir = attachmentDirectory(sessionPath);
        boolean directoryExisted = Files.exists(attachmentDir);
        List<Path> createdFiles = new ArrayList<>();
        Map<Path, Path> overwrittenBackups = new LinkedHashMap<>();
        try {
            if (!directoryExisted) {
                Files.createDirectories(attachmentDir);
            } else if (!Files.isDirectory(attachmentDir)) {
                throw new SessionStorageException(
                        "Attachment path is not a directory: " + attachmentDir, null);
            }
            cleanupAttachmentTemps(attachmentDir);
            for (StoredAttachment attachment : attachments) {
                String attachmentId = requireSafeAttachmentId(attachment.reference().attachmentId());
                if (attachment.content().length > MAX_ATTACHMENT_READ_BYTES) {
                    throw JaException.invalidAttachment(
                            "Attachment payload '" + attachmentId + "' exceeds max size of "
                                    + MAX_ATTACHMENT_READ_BYTES + " bytes");
                }
                Path target = attachmentFile(sessionPath, attachmentId);
                boolean existed = Files.exists(target);
                if (existed && !overwrittenBackups.containsKey(target)) {
                    Path backup = Files.createTempFile(attachmentDir, "att-", ".bak");
                    Files.copy(target, backup, StandardCopyOption.REPLACE_EXISTING);
                    overwrittenBackups.put(target, backup);
                }
                Path temporary = null;
                try {
                    temporary = Files.createTempFile(attachmentDir, "att-", ".tmp");
                    writeBytes(temporary, attachment.content());
                    moveAtomically(temporary, target);
                } finally {
                    LocalAtomicFiles.deleteQuietly(temporary, "temporary attachment file");
                }
                if (!existed) {
                    createdFiles.add(target);
                }
            }
            return new AttachmentWrite(
                    attachmentDir, !directoryExisted, List.copyOf(createdFiles), Map.copyOf(overwrittenBackups));
        } catch (IOException error) {
            rollbackAttachments(
                    new AttachmentWrite(
                            attachmentDir, !directoryExisted, List.copyOf(createdFiles), Map.copyOf(overwrittenBackups)),
                    error);
            throw new SessionStorageException(
                    "Cannot write attachment payload for session file: " + sessionPath, error);
        } catch (RuntimeException error) {
            rollbackAttachments(
                    new AttachmentWrite(
                            attachmentDir, !directoryExisted, List.copyOf(createdFiles), Map.copyOf(overwrittenBackups)),
                    error);
            throw error;
        }
    }

    /** Removes backup copies after the JSONL log rename publishes the new attachment state. */
    private static void cleanupAttachmentBackups(AttachmentWrite written) {
        if (written == null || written.overwrittenBackups().isEmpty()) {
            return;
        }
        for (Path backup : written.overwrittenBackups().values()) {
            LocalAtomicFiles.deleteQuietly(backup, "attachment backup file");
        }
    }

    /** Removes newly written attachments and restores overwritten backups when failure precedes log rename. */
    private void rollbackAttachments(AttachmentWrite written, Exception failure) {
        if (written == null || written.directory() == null || LocalAtomicFiles.causedByPostRenameFailure(failure)) {
            cleanupAttachmentBackups(written);
            return;
        }
        for (Map.Entry<Path, Path> entry : written.overwrittenBackups().entrySet()) {
            try {
                moveAtomically(entry.getValue(), entry.getKey());
            } catch (IOException restoreError) {
                LOGGER.warn("Failed to restore overwritten attachment file {}", entry.getKey(), restoreError);
                LocalAtomicFiles.deleteQuietly(entry.getValue(), "failed attachment backup restore");
            }
        }
        for (Path file : written.createdFiles()) {
            LocalAtomicFiles.deleteQuietly(file, "rollback attachment file");
        }
        if (written.directoryCreated()) {
            LocalAtomicFiles.deleteQuietly(written.directory(), "rollback attachment directory");
        }
    }

    private static void cleanupAttachmentTemps(Path attachmentDir) {
        LocalAtomicFiles.cleanupMatchingFiles(
                attachmentDir,
                name -> name.endsWith(".tmp") || name.endsWith(".bak"),
                "orphan attachment temp/backup");
    }

    private void cleanupOrphanedLogTemps(Path sessionPath) {
        String prefix = requiredFileName(sessionPath);
        LocalAtomicFiles.cleanupMatchingFiles(
                directory, name -> name.startsWith(prefix) && name.endsWith(".tmp"), "orphan session temp file");
    }

    private Path attachmentDirectory(Path sessionPath) {
        String fileName = requiredFileName(sessionPath);
        String base = fileName.endsWith(FILE_SUFFIX)
                ? fileName.substring(0, fileName.length() - FILE_SUFFIX.length())
                : fileName;
        Path result = directory.resolve(base + ATTACHMENT_SUFFIX).normalize();
        if (!result.startsWith(directory)) {
            throw new SessionStorageException("Unsafe attachment directory resolution", null);
        }
        return result;
    }

    private Path attachmentFile(Path sessionPath, String attachmentId) {
        Path attachmentDir = attachmentDirectory(sessionPath);
        Path result = attachmentDir.resolve(
                LocalPathHasher.sha256Hex(attachmentId) + ATTACHMENT_FILE_SUFFIX).normalize();
        if (!result.startsWith(attachmentDir)) {
            throw new SessionStorageException("Unsafe attachment file resolution", null);
        }
        return result;
    }

    private void deleteDirectoryRecursively(Path target) {
        try {
            LocalAtomicFiles.deleteRecursively(directory, target);
        } catch (IOException error) {
            throw new SessionStorageException("Cannot delete attachment directory: " + target, error);
        }
    }

    private void appendLines(
            Path path, List<String> newLines, SessionState state, List<String> existingLines) {
        if (newLines.isEmpty()) {
            return;
        }
        byte[] bytes = encodeLines(newLines);
        boolean[] fullLineWritten = new boolean[1];
        long[] preSize = {-1L};
        try {
            LocalAtomicFiles.runUninterruptibly(() -> {
                try (FileChannel channel = FileChannel.open(
                        path,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.APPEND)) {
                    preSize[0] = channel.size();
                    ByteBuffer buffer = ByteBuffer.wrap(bytes);
                    try {
                        while (buffer.hasRemaining()) {
                            channel.write(buffer);
                        }
                        fullLineWritten[0] = true;
                    } catch (IOException writeError) {
                        truncateBestEffort(channel, preSize[0], path);
                        throw writeError;
                    }
                    if (durabilityMode == DurabilityMode.STRICT_FSYNC) {
                        channel.force(false);
                    }
                    if (postAppendSyncer != null) {
                        postAppendSyncer.afterFullLineWrite(path, channel);
                    }
                }
            });
            long postSize = preSize[0] + bytes.length;
            List<String> mutableLines = existingLines instanceof ArrayList<String> mutable
                    ? mutable
                    : new ArrayList<>(existingLines);
            CachedLog updated = buildCachedLog(path, state, mutableLines, bytes, postSize);
            mutableLines.addAll(newLines);
            logCache.put(path, updated);
        } catch (IOException error) {
            logCache.remove(path);
            IOException wrapped = fullLineWritten[0]
                    ? new LocalAtomicFiles.PostRenameDurabilityException(path, error)
                    : error;
            throw new SessionStorageException("Cannot append session file: " + path, wrapped);
        } catch (RuntimeException error) {
            logCache.remove(path);
            throw error;
        }
    }

    /** Truncates a partially written append back to {@code preSize} so no torn JSONL tail remains. */
    private static void truncateBestEffort(FileChannel channel, long preSize, Path path) {
        if (preSize < 0L) {
            return;
        }
        try {
            channel.truncate(preSize);
        } catch (IOException truncateError) {
            LOGGER.warn(
                    "Failed to truncate partial JSONL append in {} back to {} bytes",
                    path,
                    preSize,
                    truncateError);
        }
    }

    private void writeLog(Path path, SessionState state, List<String> lines) {
        Path temporary = null;
        boolean renamed = false;
        try {
            byte[] encoded = encodeLines(lines);
            temporary = Files.createTempFile(directory, requiredFileName(path), ".tmp");
            writeBytes(temporary, encoded);
            moveAtomically(temporary, path);
            renamed = true;
            if (state != null) {
                List<String> cachedLines = lines instanceof ArrayList<String> mutable
                        ? mutable
                        : new ArrayList<>(lines);
                logCache.put(path, buildCachedLog(path, state, cachedLines, encoded, encoded.length));
            } else {
                logCache.remove(path);
            }
        } catch (IOException error) {
            logCache.remove(path);
            IOException wrapped = renamed && !(error instanceof LocalAtomicFiles.PostRenameDurabilityException)
                    ? new LocalAtomicFiles.PostRenameDurabilityException(path, error)
                    : error;
            throw new SessionStorageException("Cannot write session file: " + path, wrapped);
        } catch (RuntimeException error) {
            logCache.remove(path);
            throw error;
        } finally {
            LocalAtomicFiles.deleteQuietly(temporary, "temporary session file");
        }
    }

    private CachedLog buildCachedLog(
            Path path, SessionState state, List<String> lines, byte[] tailBytes, long knownSize)
            throws IOException {
        TailSnapshot tail = tailOf(tailBytes);
        long cachedAtMs = System.currentTimeMillis();
        if (lockMode == LockMode.IN_PROCESS) {
            return new CachedLog(state, lines, knownSize, null, null, cachedAtMs, tail, false);
        }
        BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
        return new CachedLog(
                state,
                lines,
                attrs.size(),
                attrs.lastModifiedTime(),
                attrs.fileKey(),
                cachedAtMs,
                tail,
                false);
    }

    /** Writes bytes durably under {@link DurabilityMode#STRICT_FSYNC} or via OS page cache otherwise. */
    private void writeBytes(Path target, byte[] content) throws IOException {
        if (durabilityMode == DurabilityMode.STRICT_FSYNC) {
            LocalAtomicFiles.writeBytesDurably(target, content);
            return;
        }
        LocalAtomicFiles.runUninterruptibly(() -> {
            try (FileChannel channel = FileChannel.open(
                    target, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }
        });
    }

    private void moveAtomically(Path temporary, Path path) throws IOException {
        if (path.getParent() == null) {
            throw new SessionStorageException("Target path must include a parent directory", null);
        }
        try {
            LocalAtomicFiles.moveAtomicallyStrict(temporary, path, directorySyncer::force);
        } catch (AtomicMoveNotSupportedException error) {
            throw new SessionStorageException("Atomic move is not supported for " + path, error);
        }
    }

    private static byte[] encodeLines(List<String> lines) {
        if (lines.size() == 1) {
            return (lines.getFirst() + '\n').getBytes(StandardCharsets.UTF_8);
        }
        StringBuilder encoded = new StringBuilder();
        for (String line : lines) {
            encoded.append(line).append('\n');
        }
        return encoded.toString().getBytes(StandardCharsets.UTF_8);
    }

    private List<Path> sessionFiles() {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> requiredFileName(path).endsWith(FILE_SUFFIX))
                    .sorted()
                    .toList();
        } catch (IOException error) {
            throw new SessionStorageException("Cannot list session directory: " + directory, error);
        }
    }

    /** Maps the full null-separated tenant/user/session identity to a SHA-256 filename. */
    private Path fileFor(SessionKey key) {
        Objects.requireNonNull(key, "key");
        String identity = key.tenantId() + "\u0000" + key.userId() + "\u0000" + key.sessionId();
        return directory.resolve(LocalPathHasher.sha256Hex(identity) + FILE_SUFFIX).normalize();
    }

    private <T> T withLock(Path path, Supplier<T> action) {
        String lockKey = requiredFileName(path);
        if (lockMode == LockMode.IN_PROCESS) {
            return LocalAtomicFiles.withStripeLock(lockKey, action);
        }
        return LocalAtomicFiles.withStripeFileLock(
                locksDirectory,
                lockKey,
                error -> new SessionStorageException("Cannot lock session file: " + path, error),
                action);
    }

    /**
     * Serializes cross-session child admission, cancel, and retention checks under a dedicated
     * lock disjoint from the session stripe pool so nested {@code child-admission -> stripe}
     * acquisition can never trigger {@code OverlappingFileLockException}.
     */
    private <T> T withChildAdmissionLock(Supplier<T> action) {
        if (lockMode == LockMode.IN_PROCESS) {
            CHILD_ADMISSION_LOCK.lock();
            try {
                return action.get();
            } finally {
                CHILD_ADMISSION_LOCK.unlock();
            }
        }
        Path lockPath = locksDirectory.resolve(CHILD_ADMISSION_LOCK_FILE);
        return LocalAtomicFiles.withFileLock(
                CHILD_ADMISSION_LOCK,
                lockPath,
                error -> new SessionStorageException("Cannot acquire child admission lock: " + lockPath, error),
                action);
    }

    private static String requiredFileName(Path path) {
        Objects.requireNonNull(path, "path");
        return Objects.requireNonNull(path.getFileName(), "Path must include a file name").toString();
    }

    private record Log(SessionState state, List<String> lines, boolean requiresRewrite) {
        private static Log empty() {
            return new Log(null, new ArrayList<>(), false);
        }
    }

    private record TailInfo(boolean missingTrailingNewline, TailSnapshot tail) {
    }

    private record TailSnapshot(String text, int byteLength) {
        private static final TailSnapshot UNKNOWN = new TailSnapshot(null, 0);
    }

    private record CachedLog(
            SessionState state,
            List<String> lines,
            long fileSize,
            FileTime lastModifiedTime,
            Object fileKey,
            long cachedAtMs,
            TailSnapshot tail,
            boolean requiresRewrite) {
    }

    private record AttachmentWrite(
            Path directory,
            boolean directoryCreated,
            List<Path> createdFiles,
            Map<Path, Path> overwrittenBackups) {
        private static AttachmentWrite none() {
            return new AttachmentWrite(null, false, List.of(), Map.of());
        }
    }
}
