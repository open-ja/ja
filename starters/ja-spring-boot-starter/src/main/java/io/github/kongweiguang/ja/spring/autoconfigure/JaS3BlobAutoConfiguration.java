/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.blob.s3.S3AttachmentBlobStore;
import io.github.kongweiguang.ja.blob.s3.S3BlobStoreOptions;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.spring.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.autoconfigure.JaS3BlobSupport;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AllNestedConditions;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Optional Spring Boot auto-configuration wiring {@link S3AttachmentBlobStore} when
 * {@code ja.agent.blob.s3.enabled=true} and {@code ja-blob-s3} is on the classpath.
 *
 * <p>Isolated behind {@link ConditionalOnClass} so applications without AWS SDK v2 carry zero S3
 * linkage overhead and continue defaulting to local filesystem or ephemeral in-memory attachment
 * storage.
 *
 * @author kongweiguang
 */
@AutoConfiguration(before = {
    JaJdbcStoreAutoConfiguration.class,
    JaLocalStoreAutoConfiguration.class,
    JaAutoConfiguration.class
})
@ConditionalOnClass(name = {
    "io.github.kongweiguang.ja.blob.s3.S3AttachmentBlobStore",
    "io.github.kongweiguang.ja.blob.s3.S3BlobStoreOptions",
    "software.amazon.awssdk.services.s3.S3Client"
})
@EnableConfigurationProperties(JaProperties.class)
@Conditional(JaS3BlobAutoConfiguration.S3BlobStoreEnabledCondition.class)
public class JaS3BlobAutoConfiguration {
    /**
     * Builds an {@link S3AttachmentBlobStore} from {@code ja.agent.blob.s3.*}, reusing a host
     * {@link S3Client} bean when present so callers can customize credentials or transport pools.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(AttachmentBlobStore.class)
    public AttachmentBlobStore s3AttachmentBlobStore(
            JaProperties properties,
            ObjectProvider<S3Client> s3ClientProvider) {
        S3BlobStoreOptions options =
                JaS3BlobSupport.buildOptions(properties.getBlob().getS3(), false);
        S3Client client = s3ClientProvider.getIfAvailable();
        return client != null
                ? new S3AttachmentBlobStore(client, options)
                : new S3AttachmentBlobStore(options);
    }

    /**
     * Activates only when both the global agent switch and {@code blob.s3.enabled} are enabled.
     *
     * @author kongweiguang
     */
    static final class S3BlobStoreEnabledCondition extends AllNestedConditions {
        S3BlobStoreEnabledCondition() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnProperty(prefix = "ja.agent", name = "enabled", havingValue = "true", matchIfMissing = true)
        static class AgentEnabled {
        }

        @ConditionalOnProperty(prefix = "ja.agent.blob.s3", name = "enabled", havingValue = "true")
        static class S3BlobEnabled {
        }
    }
}
