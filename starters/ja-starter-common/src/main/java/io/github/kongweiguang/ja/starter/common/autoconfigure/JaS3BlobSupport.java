/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.blob.s3.S3BlobStoreOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaS3BlobPropertiesBase;
import java.net.URI;

/**
 * Shared builder translating {@link JaS3BlobPropertiesBase} into immutable {@link S3BlobStoreOptions}.
 *
 * <p>Isolated so starters omitting optional {@code ja-blob-s3} never link against AWS SDK types.
 *
 * @author kongweiguang
 */
public final class JaS3BlobSupport {
    private JaS3BlobSupport() {
    }

    /**
     * Builds immutable {@link S3BlobStoreOptions} from {@code ja.agent.blob.s3.*}, optionally
     * failing fast with a configuration message when {@code bucket} is blank.
     */
    public static S3BlobStoreOptions buildOptions(
            JaS3BlobPropertiesBase s3, boolean requireNonBlankBucket) {
        String bucket = s3.getBucket();
        if (requireNonBlankBucket && (bucket == null || bucket.isBlank())) {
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
        return builder.build();
    }
}
