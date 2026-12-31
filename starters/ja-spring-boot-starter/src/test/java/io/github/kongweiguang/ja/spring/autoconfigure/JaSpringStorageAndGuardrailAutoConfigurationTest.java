/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.LocalExecutionAdmission;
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
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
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
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.store.jdbc.JdbcToolOutputStore;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore;
import io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore;
import io.github.kongweiguang.ja.store.local.LocalFileToolOutputStore;
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Verifies Spring Boot storage mode priority ({@code jdbc > local > ephemeral}), property binding,
 * zero-dependency defaults, custom port wiring, built-in guardrails, and tool-output offloading.
 *
 * @author kongweiguang
 */
@ExtendWith(OutputCaptureExtension.class)
class JaSpringStorageAndGuardrailAutoConfigurationTest {
    private static final Instant NOW = Instant.parse("2026-12-29T08:00:00Z");

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaJdbcStoreAutoConfiguration.class,
                    JaLocalStoreAutoConfiguration.class,
                    JaAutoConfiguration.class));

    /** Verifies {@code ja.storage.mode=local} opens {@link LocalStorageBundle} and defers ToolOutputStore while offload is disabled. */
    @Test
    void storageModeLocalOpensBundleAndCreatesSubdirectories(@TempDir Path tempDir) {
        Path dataDir = tempDir.resolve("local-data");
        contextRunner
                .withPropertyValues(
                        "ja.storage.mode=local",
                        "ja.storage.local.dir=" + dataDir)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(LocalStorageBundle.class);
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(JsonlAgentStore.class);
                    assertThat(context.getBean(AttachmentBlobStore.class))
                            .isInstanceOf(LocalFileAttachmentBlobStore.class);
                    assertThat(context).doesNotHaveBean(ToolOutputStore.class);
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolOutputStore()).isNull();
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isEmpty();
                    assertThat(dataDir.resolve("sessions")).isDirectory();
                    assertThat(dataDir.resolve("blobs")).isDirectory();
                    assertThat(dataDir.resolve("tool-outputs")).isDirectory();
                    assertThat(context.getBean(JaStorageProperties.class).getMode())
                            .isEqualTo(JaStorageProperties.Mode.LOCAL);
                });
    }

    /** Verifies {@code ja.storage.mode=local} exposes {@link LocalFileToolOutputStore} and read_tool_output when opted in. */
    @Test
    void storageModeLocalWithOffloadEnabledWiresLocalToolOutputStore(@TempDir Path tempDir) {
        Path dataDir = tempDir.resolve("local-offload");
        contextRunner
                .withPropertyValues(
                        "ja.storage.mode=local",
                        "ja.storage.local.dir=" + dataDir,
                        "ja.agent.tool-output.offload.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ToolOutputStore.class);
                    assertThat(context.getBean(ToolOutputStore.class))
                            .isInstanceOf(LocalFileToolOutputStore.class);
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolOutputStore())
                            .isInstanceOf(LocalFileToolOutputStore.class);
                    assertThat(runtime.toolOutputProjector())
                            .isInstanceOf(OffloadingToolOutputProjector.class);
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isPresent();
                });
    }

    /** Verifies {@code ja.storage.mode=auto} prefers JDBC over local bundle without creating local blob files or forcing offload. */
    @Test
    void storageModeAutoPrefersJdbcOverLocalWhenDataSourcePresent(@TempDir Path tempDir) {
        Path localDir = tempDir.resolve("jdbc-local-data");
        contextRunner
                .withUserConfiguration(H2DataSourceConfiguration.class)
                .withPropertyValues(
                        "ja.storage.local.dir=" + localDir,
                        "ja.storage.jdbc.auto-install-schema=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(JdbcAgentStore.class);
                    assertThat(context).doesNotHaveBean(ToolOutputStore.class);
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolOutputStore()).isNull();
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isEmpty();
                    assertThat(context).doesNotHaveBean(AttachmentBlobStore.class);
                    assertThat(context).doesNotHaveBean(LocalStorageBundle.class);
                    assertThat(localDir.resolve("blobs")).doesNotExist();
                    assertThat(localDir.resolve("sessions")).doesNotExist();
                    assertThat(localDir.resolve("tool-outputs")).doesNotExist();
                });
    }

    /** Verifies {@code ja.storage.mode=auto} falls back to {@link LocalStorageBundle} when no DataSource exists. */
    @Test
    void storageModeAutoSelectsLocalWhenNoDataSource(@TempDir Path tempDir) {
        Path dataDir = tempDir.resolve("auto-local");
        contextRunner
                .withPropertyValues("ja.storage.local.dir=" + dataDir)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(LocalStorageBundle.class);
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(JsonlAgentStore.class);
                    assertThat(dataDir.resolve("sessions")).isDirectory();
                    assertThat(dataDir.resolve("blobs")).isDirectory();
                    assertThat(dataDir.resolve("tool-outputs")).isDirectory();
                });
    }

    /** Verifies {@code ja.storage.mode=ephemeral} falls back to memory and logs an explicit warning. */
    @Test
    void storageModeEphemeralUsesInMemoryAndLogsWarning(CapturedOutput output) {
        contextRunner
                .withPropertyValues("ja.storage.mode=ephemeral")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(InMemoryAgentStore.class);
                    assertThat(context).doesNotHaveBean(LocalStorageBundle.class);
                    assertThat(output.getAll())
                            .contains("ephemeral InMemoryAgentStore")
                            .contains("NOT survive restart");
                });
    }

    /** Verifies {@code auto} falls back to memory with a warning when both persistent modules are absent. */
    @Test
    void storageModeAutoFallsBackToEphemeralWhenNoPersistentModulePresent(CapturedOutput output) {
        contextRunner
                .withClassLoader(new FilteredClassLoader(
                        "io.github.kongweiguang.ja.store.local.",
                        "io.github.kongweiguang.ja.store.jdbc."))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(InMemoryAgentStore.class);
                    assertThat(context.getBean(AttachmentBlobStore.class))
                            .isInstanceOf(InMemoryAttachmentBlobStore.class);
                    assertThat(output.getAll())
                            .contains("ephemeral InMemoryAgentStore")
                            .contains("ephemeral InMemoryAttachmentBlobStore");
                });
    }

    /** Ensures default ephemeral startup wires zero optional external dependencies or opt-in features. */
    @Test
    void defaultsStayZeroDependencyWithOptInFeaturesDisabled() {
        contextRunner
                .withPropertyValues("ja.storage.mode=ephemeral")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(context.getBean(AttachmentBlobStore.class))
                            .isInstanceOf(InMemoryAttachmentBlobStore.class);
                    assertThat(runtime.inputGuardrails()).isEmpty();
                    assertThat(runtime.outputGuardrails()).isEmpty();
                    assertThat(runtime.maxOutputGuardRetries()).isEqualTo(2);
                    assertThat(runtime.toolOutputStore()).isNull();
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isEmpty();

                    JaProperties properties = context.getBean(JaProperties.class);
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
                });
    }

    /** Wires custom admission, live channel, guardrail, and tool-output store beans into AgentRuntime. */
    @Test
    void customGovernanceAndGuardrailBeansWireIntoAgentRuntime() {
        contextRunner
                .withPropertyValues("ja.storage.mode=ephemeral")
                .withUserConfiguration(CustomPortsConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.executionAdmission())
                            .isSameAs(context.getBean("customExecutionAdmission"));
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
                        "ja.storage.mode=ephemeral",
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
                        "ja.storage.mode=ephemeral",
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
                        "ja.storage.mode=ephemeral",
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

    /** Uses JdbcToolOutputStore in JDBC mode and avoids registering unused in-memory blob storage. */
    @Test
    void toolOutputOffloadUsesJdbcToolOutputStoreInJdbcMode(@TempDir Path tempDir) {
        contextRunner
                .withUserConfiguration(H2DataSourceConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=jdbc",
                        "ja.storage.jdbc.auto-install-schema=true",
                        "ja.storage.local.dir=" + tempDir.resolve("jdbc-blob-data"),
                        "ja.agent.tool-output.offload.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolOutputStore()).isInstanceOf(JdbcToolOutputStore.class);
                    assertThat(runtime.toolOutputProjector())
                            .isInstanceOf(OffloadingToolOutputProjector.class);
                    assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isPresent();
                    assertThat(context).doesNotHaveBean(AttachmentBlobStore.class);
                    assertThat(tempDir.resolve("jdbc-blob-data").resolve("blobs")).doesNotExist();
                });
    }

    /** Prefers stateless BlobToolOutputStore when a custom persistent AttachmentBlobStore is available. */
    @Test
    void toolOutputOffloadPrefersBlobToolOutputStoreWithPersistentBlobStore() {
        contextRunner
                .withUserConfiguration(CustomBlobStoreConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.tool-output.offload.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolOutputStore()).isInstanceOf(BlobToolOutputStore.class);
                    assertThat(runtime.toolOutputProjector())
                            .isInstanceOf(OffloadingToolOutputProjector.class);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomPortsConfiguration {
        @Bean
        ExecutionAdmission customExecutionAdmission() {
            return new LocalExecutionAdmission(ExecutionAdmissionPolicy.defaults());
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
    static class H2DataSourceConfiguration {
        @Bean
        DataSource dataSource() {
            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL("jdbc:h2:mem:ja_spring_auto_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            ds.setUser("sa");
            ds.setPassword("");
            return ds;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomBlobStoreConfiguration {
        @Bean
        AttachmentBlobStore customBlobStore() {
            return new StubPersistentBlobStore();
        }
    }

    private static final class StubPersistentBlobStore implements AttachmentBlobStore {
        private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();

        @Override
        public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
            String key = sessionKey.sessionId() + "/" + ref.attachmentId();
            blobs.put(key, content.clone());
            return key;
        }

        @Override
        public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
            byte[] found = blobs.get(storageKey);
            return found == null ? Optional.empty() : Optional.of(found.clone());
        }

        @Override
        public Optional<String> resolveStorageKey(SessionKey sessionKey, String objectId) {
            if (objectId == null || objectId.isBlank()) {
                return Optional.empty();
            }
            return Optional.of(sessionKey.sessionId() + "/" + objectId);
        }

        @Override
        public void delete(SessionKey sessionKey, String storageKey) {
            blobs.remove(storageKey);
        }

        @Override
        public void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix) {
            blobs.keySet().removeIf(key -> key.startsWith(sessionKey.sessionId() + "/" + objectIdPrefix));
        }

        @Override
        public void deleteSession(SessionKey sessionKey) {
            blobs.keySet().removeIf(key -> key.startsWith(sessionKey.sessionId() + "/"));
        }
    }
}
