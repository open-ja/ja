/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore;
import io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore;
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Deque;
import java.util.Locale;
import org.noear.solon.core.AppContext;

/**
 * Optional Solon auto-configuration opening a single-node {@link LocalStorageBundle}
 * ({@code sessions/}, {@code blobs/}, {@code tool-outputs/}) when {@code ja.storage.mode=local}
 * or {@code ja.storage.mode=auto} with {@code ja-store-local} on the classpath and no JDBC store
 * activated.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-store-local} never trigger
 * missing-class linkage errors.
 *
 * @author kongweiguang
 */
public final class JaLocalStoreAutoConfiguration {
    private JaLocalStoreAutoConfiguration() {
    }

    /**
     * Opens a {@link LocalStorageBundle} under the configured directory, registers the bundle and
     * any missing child store beans into {@code context}, and records the bundle on
     * {@code ownedCloseables} so plugin shutdown closes child stores once in LIFO order.
     */
    public static AgentStore registerBundle(
            AppContext context,
            JaStorageProperties storageProperties,
            JaProperties jaProperties,
            Clock clock,
            AttachmentBlobStore existingBlobStore,
            Deque<AutoCloseable> ownedCloseables) {
        String configuredDir = resolveLocalDir(storageProperties);
        JsonlAgentStore.DurabilityMode durabilityMode = resolveDurabilityMode(storageProperties);
        LocalStorageBundle bundle =
                LocalStorageBundle.open(Path.of(configuredDir), clock, durabilityMode);
        ownedCloseables.push(bundle);
        context.wrapAndPut(LocalStorageBundle.class, bundle);
        if (existingBlobStore == null && !jaProperties.getBlob().getS3().isEnabled()) {
            context.wrapAndPut(AttachmentBlobStore.class, bundle.attachmentBlobStore());
        }
        if (context.getBean(ToolOutputStore.class) == null) {
            context.wrapAndPut(ToolOutputStore.class, bundle.toolOutputStore());
        }
        return bundle.agentStore();
    }

    /**
     * Opens a standalone {@link LocalFileAttachmentBlobStore} under {@code {localDir}/blobs} and
     * records it on {@code ownedCloseables} for clean plugin shutdown.
     */
    public static AttachmentBlobStore openLocalBlobStore(
            JaStorageProperties storageProperties,
            Deque<AutoCloseable> ownedCloseables) {
        Path blobsDir = Path.of(resolveLocalDir(storageProperties)).resolve("blobs");
        LocalFileAttachmentBlobStore blobStore = new LocalFileAttachmentBlobStore(blobsDir);
        ownedCloseables.push(blobStore);
        return blobStore;
    }

    /** Resolves local bundle root directory, defaulting to {@link JaStorageProperties#DEFAULT_LOCAL_DIR}. */
    static String resolveLocalDir(JaStorageProperties storageProperties) {
        String localDir = storageProperties.getLocal().getDir();
        return localDir == null || localDir.isBlank()
                ? JaStorageProperties.DEFAULT_LOCAL_DIR
                : localDir;
    }

    /**
     * Parses {@code ja.storage.local.durability-mode} case-insensitively, defaulting blank or null
     * values to {@link JsonlAgentStore.DurabilityMode#STRICT_FSYNC}.
     */
    static JsonlAgentStore.DurabilityMode resolveDurabilityMode(JaStorageProperties storageProperties) {
        String raw = storageProperties.getLocal().getDurabilityMode();
        if (raw == null || raw.isBlank()) {
            return JsonlAgentStore.DurabilityMode.STRICT_FSYNC;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "STRICT_FSYNC" -> JsonlAgentStore.DurabilityMode.STRICT_FSYNC;
            case "BUFFERED_FLUSH" -> JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH;
            default -> throw new IllegalArgumentException(
                    "Invalid ja.storage.local.durability-mode '" + raw
                            + "'; expected STRICT_FSYNC or BUFFERED_FLUSH");
        };
    }
}
