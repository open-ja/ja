/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.store.local.internal.LocalAtomicFiles;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One-stop facade wiring all three restart-durable single-node local stores under one root
 * directory.
 *
 * <pre>{@code
 * {dataDir}/
 * ├── sessions/       # JSONL sessions, runs, checkpoints, and run commands
 * ├── blobs/          # SHA-256-partitioned binary attachments with integrity sidecars
 * └── tool-outputs/   # Offloaded UTF-8 tool outputs supporting paging and literal search
 * }</pre>
 *
 * @author kongweiguang
 */
public final class LocalStorageBundle implements AutoCloseable {
    private static final String SESSIONS_DIR = "sessions";
    private static final String BLOBS_DIR = "blobs";
    private static final String TOOL_OUTPUTS_DIR = "tool-outputs";

    private final Path dataDir;
    private final JsonlAgentStore agentStore;
    private final LocalFileAttachmentBlobStore attachmentBlobStore;
    private final LocalFileToolOutputStore toolOutputStore;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private LocalStorageBundle(
            Path dataDir,
            JsonlAgentStore agentStore,
            LocalFileAttachmentBlobStore attachmentBlobStore,
            LocalFileToolOutputStore toolOutputStore) {
        this.dataDir = dataDir;
        this.agentStore = agentStore;
        this.attachmentBlobStore = attachmentBlobStore;
        this.toolOutputStore = toolOutputStore;
    }

    /** Opens a local storage bundle under {@code dataDir} using the UTC system clock. */
    public static LocalStorageBundle open(Path dataDir) {
        return open(dataDir, Clock.systemUTC());
    }

    /** Opens a local storage bundle under {@code dataDir} using an explicit {@link Clock}. */
    public static LocalStorageBundle open(Path dataDir, Clock clock) {
        return open(
                dataDir,
                clock,
                JsonlAgentStore.DurabilityMode.STRICT_FSYNC,
                JsonlAgentStore.LockMode.CROSS_PROCESS);
    }

    /**
     * Opens a local storage bundle under {@code dataDir} using an explicit {@link Clock} and
     * {@link JsonlAgentStore.DurabilityMode}, defaulting to {@link JsonlAgentStore.LockMode#CROSS_PROCESS}.
     */
    public static LocalStorageBundle open(
            Path rootDirectory, Clock clock, JsonlAgentStore.DurabilityMode durabilityMode) {
        return open(rootDirectory, clock, durabilityMode, JsonlAgentStore.LockMode.CROSS_PROCESS);
    }

    /**
     * Opens a local storage bundle under {@code rootDirectory} using explicit {@link Clock},
     * {@link JsonlAgentStore.DurabilityMode}, and {@link JsonlAgentStore.LockMode}.
     */
    public static LocalStorageBundle open(
            Path rootDirectory,
            Clock clock,
            JsonlAgentStore.DurabilityMode durabilityMode,
            JsonlAgentStore.LockMode lockMode) {
        Objects.requireNonNull(rootDirectory, "rootDirectory");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(durabilityMode, "durabilityMode");
        Objects.requireNonNull(lockMode, "lockMode");
        Path canonicalRoot;
        try {
            canonicalRoot = LocalAtomicFiles.ensureDirectory(rootDirectory);
        } catch (IOException error) {
            throw new SessionStorageException(
                    "Cannot initialize local storage directory: " + rootDirectory, error);
        }
        Path sessionsDir = canonicalRoot.resolve(SESSIONS_DIR);
        Path blobsDir = canonicalRoot.resolve(BLOBS_DIR);
        Path toolOutputsDir = canonicalRoot.resolve(TOOL_OUTPUTS_DIR);
        LocalFileAttachmentBlobStore blobStore = new LocalFileAttachmentBlobStore(blobsDir);
        LocalFileToolOutputStore toolOutputStore = new LocalFileToolOutputStore(toolOutputsDir, clock);
        // Cascade session deletions (including purgeArchivedSessionsBefore) into sibling local
        // stores so blobs/ and tool-outputs/ never leak orphaned files on disk.
        JsonlAgentStore agentStore = new JsonlAgentStore(
                sessionsDir,
                clock,
                durabilityMode,
                lockMode,
                sessionKey -> {
                    blobStore.deleteSession(sessionKey);
                    toolOutputStore.deleteBySession(sessionKey);
                });
        return new LocalStorageBundle(canonicalRoot, agentStore, blobStore, toolOutputStore);
    }

    /** Returns the canonical root directory owning {@code sessions/}, {@code blobs/}, and {@code tool-outputs/}. */
    public Path dataDir() {
        return dataDir;
    }

    /** Returns the durable JSONL {@code AgentStore} backed by {@code {dataDir}/sessions}. */
    public JsonlAgentStore agentStore() {
        return agentStore;
    }

    /** Returns the local filesystem {@code AttachmentBlobStore} backed by {@code {dataDir}/blobs}. */
    public LocalFileAttachmentBlobStore attachmentBlobStore() {
        return attachmentBlobStore;
    }

    /** Returns the local filesystem {@code ToolOutputStore} backed by {@code {dataDir}/tool-outputs}. */
    public LocalFileToolOutputStore toolOutputStore() {
        return toolOutputStore;
    }

    /** Closes all child stores idempotently so partial failures never leak remaining handles. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        RuntimeException failure = null;
        try {
            attachmentBlobStore.close();
        } catch (RuntimeException error) {
            failure = error;
        }
        try {
            toolOutputStore.close();
        } catch (RuntimeException error) {
            if (failure == null) {
                failure = error;
            } else {
                failure.addSuppressed(error);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
