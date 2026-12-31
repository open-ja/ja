/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.blob.s3.S3AttachmentBlobStore;
import io.github.kongweiguang.ja.blob.s3.S3BlobStoreOptions;
import io.github.kongweiguang.ja.starter.common.autoconfigure.JaS3BlobSupport;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import java.util.Deque;
import org.noear.solon.core.AppContext;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Optional Solon auto-configuration creating {@link S3AttachmentBlobStore} when
 * {@code ja.agent.blob.s3.enabled=true}.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-blob-s3} never trigger
 * missing-class linkage errors. If the host already registers an {@link S3Client} bean, that
 * caller-owned client is reused without taking ownership of its shutdown lifecycle.
 *
 * @author kongweiguang
 */
public final class JaS3BlobAutoConfiguration {
    private JaS3BlobAutoConfiguration() {
    }

    /**
     * Builds an {@link S3AttachmentBlobStore} from {@code ja.agent.blob.s3.*}, validating that a
     * non-blank bucket is configured and recording starter-owned stores for plugin shutdown.
     */
    public static AttachmentBlobStore create(
            AppContext context, JaProperties properties, Deque<AutoCloseable> ownedCloseables) {
        S3BlobStoreOptions options =
                JaS3BlobSupport.buildOptions(properties.getBlob().getS3(), true);
        S3Client existingClient = context.getBean(S3Client.class);
        if (existingClient != null) {
            return new S3AttachmentBlobStore(existingClient, options);
        }
        S3AttachmentBlobStore store = new S3AttachmentBlobStore(options);
        ownedCloseables.push(store);
        return store;
    }
}
