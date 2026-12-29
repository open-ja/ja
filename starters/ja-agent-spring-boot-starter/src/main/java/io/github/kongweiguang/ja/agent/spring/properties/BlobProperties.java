/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.spring.properties;

import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * External attachment binary storage settings bound under {@code ja.agent.blob.*}.
 *
 * @author kongweiguang
 */
public class BlobProperties {
    @NestedConfigurationProperty
    private final S3BlobStoreProperties s3 = new S3BlobStoreProperties();

    /** Returns S3-compatible attachment blob store settings. */
    public S3BlobStoreProperties getS3() {
        return s3;
    }
}
