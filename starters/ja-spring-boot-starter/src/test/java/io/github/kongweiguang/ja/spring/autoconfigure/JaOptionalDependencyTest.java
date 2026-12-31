/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.observability.JaObservability;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.spring.actuator.JaActuatorAutoConfiguration;
import io.github.kongweiguang.ja.spring.actuator.JaHealthIndicator;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.spring.web.AgentSseBridge;
import io.github.kongweiguang.ja.spring.web.JaWebAutoConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Verifies graceful startup when optional observability, Micrometer, and Spring MVC dependencies
 * are absent from the runtime classpath (SP03).
 *
 * @author kongweiguang
 */
class JaOptionalDependencyTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaToolSearchAutoConfiguration.class,
                    JaAutoConfiguration.class,
                    JaObservabilityAutoConfiguration.class,
                    JaTracingAutoConfiguration.class,
                    JaS3BlobAutoConfiguration.class,
                    JaJdbcStoreAutoConfiguration.class,
                    JaLocalStoreAutoConfiguration.class,
                    JaWebAutoConfiguration.class,
                    JaProtocolAutoConfiguration.class,
                    JaActuatorAutoConfiguration.class));

    /** Loads the runtime and shared delivery beans without observability, OTel, local/JDBC stores, S3, MVC, or Actuator. */
    @Test
    void runtimeLoadsWithoutObservabilityMicrometerOrMvc() {
        contextRunner
                .withPropertyValues("ja.agent.blob.s3.enabled=true", "ja.agent.blob.s3.bucket=test-bucket")
                .withClassLoader(new FilteredClassLoader(
                        "io.github.kongweiguang.ja.observability.",
                        "io.github.kongweiguang.ja.protocol.",
                        "io.github.kongweiguang.ja.store.local.",
                        "io.github.kongweiguang.ja.store.jdbc.",
                        "io.github.kongweiguang.ja.blob.s3.",
                        "software.amazon.awssdk.",
                        "io.opentelemetry.",
                        "org.springframework.boot.actuate.",
                        JaObservability.class.getName(),
                        MeterRegistry.class.getName(),
                        SseEmitter.class.getName()))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AgentRuntime.class);
                    assertThat(context).hasSingleBean(JaProperties.class);
                    assertThat(context).hasSingleBean(EventDelivery.class);
                    assertThat(context).hasSingleBean(AgentEventWireCodec.class);
                    assertThat(context).hasSingleBean(AttachmentBlobStore.class);
                    assertThat(context.getBean(AttachmentBlobStore.class))
                            .isInstanceOf(InMemoryAttachmentBlobStore.class);
                    assertThat(context.containsBean("jaObservabilityMiddleware")).isFalse();
                    assertThat(context.containsBean("otelExecutionTraceBridge")).isFalse();
                    assertThat(context.containsBean("s3AttachmentBlobStore")).isFalse();
                    assertThat(context.containsBean("jdbcAgentStore")).isFalse();
                    assertThat(context.containsBean("localStorageBundle")).isFalse();
                    assertThat(context.containsBean("agentSseBridge")).isFalse();
                    assertThat(context.containsBean("protocolAdapterRegistry")).isFalse();
                    assertThat(context.containsBean("protocolSseBridge")).isFalse();
                    assertThat(context).doesNotHaveBean(AgentSseBridge.class);
                    assertThat(context).doesNotHaveBean(JaHealthIndicator.class);

                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.middlewares()).isEmpty();
                    assertThat(runtime.store())
                            .isInstanceOf(io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore.class);
                    assertThat(runtime.approvalPolicy().policyRevision()).isEqualTo("v1");
                    assertThat(runtime.subRunPolicy().maxDepth()).isEqualTo(2);
                });
    }
}
