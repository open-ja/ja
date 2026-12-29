/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.blob.s3.S3AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.blob.s3.S3BlobStoreOptions;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.solon.properties.JaAgentProperties;
import java.net.URI;
import java.util.Deque;
import org.noear.solon.core.AppContext;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Optional Solon auto-configuration creating {@link S3AttachmentBlobStore} when
 * {@code ja.agent.blob.s3.enabled=true}.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-agent-blob-s3} never trigger
 * missing-class linkage errors. If the host already registers an {@link S3Client} bean, that
 * caller-owned client is reused without taking ownership of its shutdown lifecycle.
 *
 * @author kongweiguang
 */
public final class JaAgentBlobS3AutoConfiguration {
    private JaAgentBlobS3AutoConfiguration() {
    }

    /**
     * Builds an {@link S3AttachmentBlobStore} from {@code ja.agent.blob.s3.*}, validating that a
     * non-blank bucket is configured and recording starter-owned stores for plugin shutdown.
     *
     * @param context Solon application context
     * @param properties bound Ja agent properties
     * @param ownedCloseables LIFO stack of starter-owned closeables
     * @return S3-compatible attachment blob store
     */
    public static AttachmentBlobStore create(
            AppContext context, JaAgentProperties properties, Deque<AutoCloseable> ownedCloseables) {
        JaAgentProperties.BlobProperties.S3Properties s3 = properties.getBlob().getS3();
        String bucket = s3.getBucket();
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalStateException(
                    "ja.agent.blob.s3.enabled=true requires ja.agent.blob.s3.bucket to be configured");
        }
        S3BlobStoreOptions.Builder builder = S3BlobStoreOptions.builder(bucket)
                .prefix(s3.getPrefix())
                .region(s3.getRegion())
                .forcePathStyle(s3.isForcePathStyle())
                .accessKeyId(s3.getAccessKeyId())
                .secretAccessKey(s3.getSecretAccessKey())
                .requestTimeout(s3.getRequestTimeout())
                .maxObjectBytes(s3.getMaxObjectBytes());
        String endpointOverride = s3.getEndpointOverride();
        if (endpointOverride != null && !endpointOverride.isBlank()) {
            builder.endpointOverride(URI.create(endpointOverride.trim()));
        }
        S3BlobStoreOptions options = builder.build();
        S3Client existingClient = context.getBean(S3Client.class);
        if (existingClient != null) {
            return new S3AttachmentBlobStore(existingClient, options);
        }
        S3AttachmentBlobStore store = new S3AttachmentBlobStore(options);
        ownedCloseables.push(store);
        return store;
    }
}
