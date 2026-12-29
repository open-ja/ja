/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.blob.s3.S3AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPort;
import io.github.kongweiguang.ja.agent.governance.guardrail.PiiRedactionGuardrail;
import io.github.kongweiguang.ja.agent.governance.guardrail.PromptInjectionGuardrail;
import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InlineAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.spring.properties.JaAgentProperties;
import io.github.kongweiguang.ja.agent.spring.properties.S3BlobStoreProperties;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ReadToolOutputTool;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.agent.tool.Tools;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Verifies Phase 11 Spring Boot property binding, zero-dependency defaults, custom port wiring,
 * built-in guardrails, tool-output offloading, and optional S3 blob store auto-configuration.
 *
 * @author kongweiguang
 */
class JaAgentPhase11AutoConfigurationTest {
    private static final Instant NOW = Instant.parse("2026-12-29T08:00:00Z");

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaAgentS3BlobStoreAutoConfiguration.class,
                    JaAgentJdbcStoreAutoConfiguration.class,
                    JaAgentAutoConfiguration.class));

    /** Ensures default startup wires zero optional external dependencies or opt-in features. */
    @Test
    void defaultsStayZeroDependencyWithOptInFeaturesDisabled() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            AgentRuntime runtime = context.getBean(AgentRuntime.class);
            assertThat(context.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(InlineAttachmentBlobStore.class);
            assertThat(runtime.inputGuardrails()).isEmpty();
            assertThat(runtime.outputGuardrails()).isEmpty();
            assertThat(runtime.maxOutputGuardRetries()).isEqualTo(2);
            assertThat(runtime.toolOutputStore()).isNull();
            assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isEmpty();
            assertThat(context.containsBean("s3AttachmentBlobStore")).isFalse();

            JaAgentProperties properties = context.getBean(JaAgentProperties.class);
            assertThat(properties.getGuardrail().isEnabled()).isFalse();
            assertThat(properties.getGuardrail().isPromptInjectionEnabled()).isTrue();
            assertThat(properties.getGuardrail().getPromptInjectionMode())
                    .isEqualTo(PromptInjectionGuardrail.Mode.BLOCK);
            assertThat(properties.getGuardrail().isPiiRedactionEnabled()).isTrue();
            assertThat(properties.getToolOutput().getOffload().isEnabled()).isFalse();
            assertThat(properties.getToolOutput().getOffload().getMaxBytes()).isEqualTo(65_536);
            assertThat(properties.getToolOutput().getOffload().getMaxLines()).isEqualTo(2_000);
            assertThat(properties.getToolOutput().getOffload().getPreviewLines()).isEqualTo(20);
            assertThat(properties.getToolOutput().getOffload().getPreviewBytes()).isEqualTo(2_048);
            assertThat(properties.getToolOutput().getOffload().getMaxEntries()).isEqualTo(256);
            assertThat(properties.getToolOutput().getOffload().getMaxTotalBytes()).isEqualTo(33_554_432L);
            assertThat(properties.getBlob().getS3().isEnabled()).isFalse();
            assertThat(properties.getBlob().getS3().getPrefix()).isEqualTo("ja-attachments");
            assertThat(properties.getBlob().getS3().getRegion()).isEqualTo("us-east-1");
            assertThat(properties.getBlob().getS3().getRequestTimeout()).isEqualTo(Duration.ofSeconds(30L));
            assertThat(properties.getBlob().getS3().getMaxObjectBytes()).isEqualTo(52_428_800L);
        });
    }

    /** Wires custom admission, live channel, guardrail, and tool-output store beans into AgentRuntime. */
    @Test
    void customPhase11PortBeansWireIntoAgentRuntime() {
        contextRunner
                .withUserConfiguration(CustomPortsConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.admissionPort())
                            .isSameAs(context.getBean("customAdmissionPort"));
                    assertThat(runtime.liveEventChannel())
                            .isSameAs(context.getBean("customLiveEventChannel"));
                    assertThat(runtime.inputGuardrails())
                            .containsExactly(context.getBean("customInputGuardrail", InputGuardrail.class));
                    assertThat(runtime.outputGuardrails())
                            .containsExactly(context.getBean("customOutputGuardrail", OutputGuardrail.class));
                    assertThat(runtime.toolOutputStore())
                            .isSameAs(context.getBean("customToolOutputStore"));
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isPresent();
                });
    }

    /** Registers built-in guardrails and keeps distinct input/output length caps strictly separated. */
    @Test
    void guardrailEnabledWiresBuiltInsAndIsolatesInputOutputLengthCaps() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.guardrail.enabled=true",
                        "ja.agent.guardrail.prompt-injection-mode=WARN_ONLY",
                        "ja.agent.guardrail.max-input-chars=5",
                        "ja.agent.guardrail.max-output-chars=12",
                        "ja.agent.guardrail.max-output-guard-retries=4")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.maxOutputGuardRetries()).isEqualTo(4);
                    assertThat(runtime.inputGuardrails()).hasSize(3);
                    assertThat(runtime.outputGuardrails()).hasSize(2);

                    PromptInjectionGuardrail injection = context.getBean(PromptInjectionGuardrail.class);
                    assertThat(injection.mode()).isEqualTo(PromptInjectionGuardrail.Mode.WARN_ONLY);
                    assertThat(context).hasSingleBean(PiiRedactionGuardrail.class);

                    SessionKey sessionKey = SessionKey.of("s1");
                    InputGuardContext inputCtx =
                            new InputGuardContext(sessionKey, "r1", InputGuardContext.SOURCE_START);
                    OutputGuardContext outputCtx = new OutputGuardContext(sessionKey, "r1", 0, 0);

                    boolean inputRejected = runtime.inputGuardrails().stream()
                            .anyMatch(g -> g.evaluate(inputCtx, UserMessage.text("123456"))
                                    instanceof ContentGuardDecision.Reject);
                    assertThat(inputRejected).isTrue();

                    AssistantMessage mediumOutput = new AssistantMessage(
                            List.of(TextContent.of("1234567890")),
                            ModelApi.MOCK,
                            "mock",
                            "test-model",
                            null,
                            Usage.ZERO,
                            StopReason.STOP,
                            null,
                            NOW,
                            Duration.ZERO);
                    boolean outputRejected = runtime.outputGuardrails().stream()
                            .anyMatch(g -> g.evaluate(outputCtx, mediumOutput)
                                    instanceof ContentGuardDecision.Reject);
                    assertThat(outputRejected).isFalse();
                });
    }

    /** Respects individual guardrail toggle flags and skips disabled built-ins. */
    @Test
    void guardrailIndividualFlagsDisableSpecificBuiltIns() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.guardrail.enabled=true",
                        "ja.agent.guardrail.prompt-injection-enabled=false",
                        "ja.agent.guardrail.pii-redaction-enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.inputGuardrails()).isEmpty();
                    assertThat(runtime.outputGuardrails()).isEmpty();
                    assertThat(context).doesNotHaveBean(PromptInjectionGuardrail.class);
                    assertThat(context).doesNotHaveBean(PiiRedactionGuardrail.class);
                });
    }

    /** Enables bounded InMemoryToolOutputStore, configured OffloadingToolOutputProjector, and read_tool_output. */
    @Test
    void toolOutputOffloadEnabledWiresStoreProjectorAndReadTool() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.tool-output.offload.enabled=true",
                        "ja.agent.tool-output.offload.max-bytes=256",
                        "ja.agent.tool-output.offload.max-lines=5",
                        "ja.agent.tool-output.offload.preview-lines=1",
                        "ja.agent.tool-output.offload.preview-bytes=64",
                        "ja.agent.tool-output.offload.max-entries=16",
                        "ja.agent.tool-output.offload.max-total-bytes=4096")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolOutputStore()).isInstanceOf(InMemoryToolOutputStore.class);
                    assertThat(runtime.toolOutputProjector())
                            .isInstanceOf(OffloadingToolOutputProjector.class);
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isPresent();

                    var tool = Tools.define(
                            "bigTool",
                            "Produces large output",
                            JsonObject.empty(),
                            (ctx, args, cancel, updates) ->
                                    CompletableFuture.completedFuture(ToolResult.text("ok")));
                    SessionKey sessionKey = SessionKey.of("s-offload");
                    RunKey runKey = new RunKey(sessionKey, "run-1");
                    ToolCallContext callContext = new ToolCallContext(
                            sessionKey,
                            runKey,
                            "call-1",
                            "exec-1",
                            0,
                            CancellationToken.none(),
                            ToolUpdateSink.noop());
                    String content = "line-1\nline-2\nline-3\nline-4\nline-5\nline-6\nline-7";
                    ToolResult projected = runtime.toolOutputProjector()
                            .project(callContext, tool, ToolResult.text(content));
                    assertThat(projected.text()).contains("read_tool_output");
                    assertThat(((InMemoryToolOutputStore) runtime.toolOutputStore()).size())
                            .isEqualTo(1);
                });
    }

    /** Wires S3AttachmentBlobStore with an injected S3Client and passes it to JdbcAgentStore. */
    @Test
    void s3BlobStoreEnabledReusesInjectedClientAndIntegratesWithJdbcStore() {
        contextRunner
                .withUserConfiguration(S3AndH2Configuration.class)
                .withPropertyValues(
                        "ja.agent.blob.s3.enabled=true",
                        "ja.agent.blob.s3.bucket=test-attachments",
                        "ja.agent.blob.s3.prefix=tenant-a",
                        "ja.agent.blob.s3.region=ap-southeast-1",
                        "ja.agent.blob.s3.endpoint-override=https://minio.example.invalid:9000",
                        "ja.agent.blob.s3.force-path-style=true",
                        "ja.agent.store.type=jdbc",
                        "ja.agent.store.auto-install-schema=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(AttachmentBlobStore.class))
                            .isInstanceOf(S3AttachmentBlobStore.class);
                    assertThat(context.getBean(AgentStore.class))
                            .isInstanceOf(JdbcAgentStore.class);
                });
    }

    /** Never leaks static credentials or embedded endpoint secrets in toString() or JSON output. */
    @Test
    void s3BlobStorePropertiesNeverLeakCredentials() throws Exception {
        S3BlobStoreProperties props = new S3BlobStoreProperties();
        props.setEnabled(true);
        props.setBucket("secure-bucket");
        props.setEndpointOverride("https://user:embedded-pass@minio.example.invalid:9000");
        props.setAccessKeyId("AKIA_SECRET_ACCESS_KEY_ID");
        props.setSecretAccessKey("SUPER_SECRET_KEY_VALUE");

        String diagnostic = props.toString();
        assertThat(diagnostic)
                .doesNotContain("AKIA_SECRET_ACCESS_KEY_ID")
                .doesNotContain("SUPER_SECRET_KEY_VALUE")
                .doesNotContain("embedded-pass")
                .contains("<redacted>");

        String json = new ObjectMapper().findAndRegisterModules().writeValueAsString(props);
        assertThat(json)
                .doesNotContain("AKIA_SECRET_ACCESS_KEY_ID")
                .doesNotContain("SUPER_SECRET_KEY_VALUE");
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomPortsConfiguration {
        @Bean
        ExecutionAdmissionPort customAdmissionPort() {
            return new ExecutionAdmissionController(ExecutionAdmissionPolicy.defaults());
        }

        @Bean
        LiveEventChannel customLiveEventChannel() {
            return new InMemoryLiveEventChannel();
        }

        @Bean
        InputGuardrail customInputGuardrail() {
            return (context, input) -> ContentGuardDecision.allow();
        }

        @Bean
        OutputGuardrail customOutputGuardrail() {
            return (context, output) -> ContentGuardDecision.allow();
        }

        @Bean
        ToolOutputStore customToolOutputStore() {
            return new InMemoryToolOutputStore(8, 1024L);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class S3AndH2Configuration {
        @Bean
        S3Client stubS3Client() {
            return (S3Client) Proxy.newProxyInstance(
                    S3Client.class.getClassLoader(),
                    new Class<?>[] {S3Client.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "close" -> null;
                        case "serviceName" -> "s3";
                        case "toString" -> "StubS3Client";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == (args == null ? null : args[0]);
                        default -> throw new UnsupportedOperationException(
                                "Unexpected S3Client call: " + method.getName());
                    });
        }

        @Bean
        DataSource dataSource() {
            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL("jdbc:h2:mem:ja_spring_s3_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            ds.setUser("sa");
            ds.setPassword("");
            return ds;
        }
    }
}
