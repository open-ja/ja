/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.solon.properties.JaProperties;
import io.github.kongweiguang.ja.solon.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore;
import io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore;
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Deque;
import org.noear.solon.core.AppContext;

/**
 * Optional Solon auto-configuration opening a single-node {@link LocalStorageBundle}
 * ({@code sessions/}, {@code blobs/}, {@code tool-outputs/}) when {@code ja.storage.mode=local},
 * legacy {@code ja.agent.store.type=local}, or {@code ja.storage.mode=auto} with
 * {@code ja-store-local} on the classpath and no JDBC store activated.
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
        String configuredDir = resolveLocalDir(storageProperties, jaProperties);
        LocalStorageBundle bundle = LocalStorageBundle.open(Path.of(configuredDir), clock);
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
            JaProperties jaProperties,
            Deque<AutoCloseable> ownedCloseables) {
        Path blobsDir = Path.of(resolveLocalDir(storageProperties, jaProperties)).resolve("blobs");
        LocalFileAttachmentBlobStore blobStore = new LocalFileAttachmentBlobStore(blobsDir);
        ownedCloseables.push(blobStore);
        return blobStore;
    }

    /** Opens a legacy session-only {@link JsonlAgentStore} when {@code ja.agent.store.type=jsonl}. */
    public static AgentStore createJsonlStore(String configuredDirectory, Clock clock) {
        Path dir = (configuredDirectory != null && !configuredDirectory.isBlank())
                ? Path.of(configuredDirectory)
                : Path.of(System.getProperty("java.io.tmpdir"), "ja-agent-sessions");
        return new JsonlAgentStore(dir, clock);
    }

    /** Resolves local bundle root directory, honoring legacy {@code ja.agent.store.directory} when set. */
    static String resolveLocalDir(JaStorageProperties storageProperties, JaProperties jaProperties) {
        String legacyDir = jaProperties.getStore().getDirectory();
        if (jaProperties.getStore().getType() == JaProperties.StoreType.LOCAL
                && legacyDir != null && !legacyDir.isBlank()) {
            return legacyDir;
        }
        String localDir = storageProperties.getLocal().getDir();
        return localDir == null || localDir.isBlank()
                ? JaStorageProperties.DEFAULT_LOCAL_DIR
                : localDir;
    }
}
