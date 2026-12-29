/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * External attachment binary storage settings bound under {@code ja.agent.blob.*}.
 *
 * @author kongweiguang
 */
public class JaBlobProperties {
    @NestedConfigurationProperty
    private final JaS3BlobProperties s3 = new JaS3BlobProperties();

    /** Returns S3-compatible attachment blob store settings. */
    public JaS3BlobProperties getS3() {
        return s3;
    }
}
