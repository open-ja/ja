/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.blob.s3.S3AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.blob.s3.S3BlobStoreOptions;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.spring.properties.JaAgentProperties;
import io.github.kongweiguang.ja.agent.spring.properties.S3BlobStoreProperties;
import java.net.URI;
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
 * {@code ja.agent.blob.s3.enabled=true} and {@code ja-agent-blob-s3} is on the classpath.
 *
 * <p>Isolated behind {@link ConditionalOnClass} so applications without AWS SDK v2 carry zero S3
 * linkage overhead and continue defaulting to inline attachment storage.
 *
 * @author kongweiguang
 */
@AutoConfiguration(before = {JaAgentJdbcStoreAutoConfiguration.class, JaAgentAutoConfiguration.class})
@ConditionalOnClass(name = {
    "io.github.kongweiguang.ja.agent.blob.s3.S3AttachmentBlobStore",
    "io.github.kongweiguang.ja.agent.blob.s3.S3BlobStoreOptions",
    "software.amazon.awssdk.services.s3.S3Client"
})
@EnableConfigurationProperties(JaAgentProperties.class)
@Conditional(JaAgentS3BlobStoreAutoConfiguration.S3BlobStoreEnabledCondition.class)
public class JaAgentS3BlobStoreAutoConfiguration {
    /**
     * Builds an {@link S3AttachmentBlobStore} from {@code ja.agent.blob.s3.*}, reusing a host
     * {@link S3Client} bean when present so callers can customize credentials or transport pools.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(AttachmentBlobStore.class)
    public AttachmentBlobStore s3AttachmentBlobStore(
            JaAgentProperties properties,
            ObjectProvider<S3Client> s3ClientProvider) {
        S3BlobStoreProperties s3 = properties.getBlob().getS3();
        S3BlobStoreOptions.Builder builder = S3BlobStoreOptions.builder(s3.getBucket())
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
