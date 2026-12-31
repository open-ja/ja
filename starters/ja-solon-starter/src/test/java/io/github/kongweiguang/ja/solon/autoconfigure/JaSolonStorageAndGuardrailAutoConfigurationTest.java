/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.blob.s3.S3AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.LocalExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.guardrail.ContentLengthGuardrail;
import io.github.kongweiguang.ja.agent.governance.guardrail.PiiRedactionGuardrail;
import io.github.kongweiguang.ja.agent.governance.guardrail.PromptInjectionGuardrail;
import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.solon.properties.JaPropertiesBinder;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaS3BlobProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore;
import io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore;
import io.github.kongweiguang.ja.store.local.LocalFileToolOutputStore;
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.agent.subrun.InitialContextSeed;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.agent.tool.Tools;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Verifies Solon starter storage mode priority ({@code jdbc > local > ephemeral}), zero-dependency
 * defaults, custom port wiring, content guardrail switches, tool-output offloading, optional S3
 * blob store auto-configuration, and credential redaction.
 *
 * @author kongweiguang
 */
class JaSolonStorageAndGuardrailAutoConfigurationTest {

    /** Verifies {@code ja.storage.mode=local} opens {@link LocalStorageBundle} with all three subdirectories. */
    @Test
    void storageModeLocalOpensBundleAndCreatesSubdirectories(@TempDir Path tempDir) {
        Path dataDir = tempDir.resolve("local-data");
        Props props = new Props();
        props.setProperty("ja.storage.mode", "local");
        props.setProperty("ja.storage.local.dir", dataDir.toString());

        withContext(props, ctx -> {
        }, ctx -> {
            assertThat(ctx.getBean(JaStorageProperties.class).getMode())
                    .isEqualTo(JaStorageProperties.Mode.LOCAL);
            assertThat(ctx.getBean(LocalStorageBundle.class)).isNotNull();
            assertThat(ctx.getBean(AgentStore.class)).isInstanceOf(JsonlAgentStore.class);
            assertThat(ctx.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(LocalFileAttachmentBlobStore.class);
            assertThat(ctx.getBean(ToolOutputStore.class))
                    .isInstanceOf(LocalFileToolOutputStore.class);
            assertThat(dataDir.resolve("sessions")).isDirectory();
            assertThat(dataDir.resolve("blobs")).isDirectory();
            assertThat(dataDir.resolve("tool-outputs")).isDirectory();
        });
    }

    /** Verifies {@code ja.storage.mode=auto} prefers JDBC over local bundle while reusing local blobs dir. */
    @Test
    void storageModeAutoPrefersJdbcOverLocalWhenDataSourcePresent(@TempDir Path tempDir) {
        Path localDir = tempDir.resolve("jdbc-local-data");
        Props props = new Props();
        props.setProperty("ja.storage.local.dir", localDir.toString());
        props.setProperty("ja.storage.jdbc.auto-install-schema", "true");

        withContext(props, ctx -> ctx.wrapAndPut(DataSource.class, newH2DataSource()), ctx -> {
            assertThat(ctx.getBean(AgentStore.class)).isInstanceOf(JdbcAgentStore.class);
            assertThat(ctx.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(LocalFileAttachmentBlobStore.class);
            assertThat(ctx.getBean(LocalStorageBundle.class)).isNull();
            assertThat(localDir.resolve("blobs")).isDirectory();
            assertThat(localDir.resolve("sessions")).doesNotExist();
            assertThat(localDir.resolve("tool-outputs")).doesNotExist();
        });
    }

    /** Verifies {@code ja.storage.mode=auto} selects {@link LocalStorageBundle} when no DataSource exists. */
    @Test
    void storageModeAutoSelectsLocalWhenNoDataSource(@TempDir Path tempDir) {
        Path dataDir = tempDir.resolve("auto-local");
        Props props = new Props();
        props.setProperty("ja.storage.local.dir", dataDir.toString());

        withContext(props, ctx -> {
        }, ctx -> {
            assertThat(ctx.getBean(LocalStorageBundle.class)).isNotNull();
            assertThat(ctx.getBean(AgentStore.class)).isInstanceOf(JsonlAgentStore.class);
            assertThat(dataDir.resolve("sessions")).isDirectory();
            assertThat(dataDir.resolve("blobs")).isDirectory();
            assertThat(dataDir.resolve("tool-outputs")).isDirectory();
        });
    }

    /** Verifies {@code ja.storage.mode=ephemeral} falls back to {@link InMemoryAgentStore}. */
    @Test
    void storageModeEphemeralUsesInMemoryStore() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");

        withContext(props, ctx -> {
        }, ctx -> {
            assertThat(ctx.getBean(AgentStore.class)).isInstanceOf(InMemoryAgentStore.class);
            assertThat(ctx.getBean(LocalStorageBundle.class)).isNull();
        });
    }

    /** Verifies opt-in defaults remain zero-dependency out of the box. */
    @Test
    void defaultsKeepGuardrailsOffloadAndS3OptIn() {
        Props config = new Props();
        config.setProperty("ja.storage.mode", "ephemeral");
        withContext(config, ctx -> {
        }, ctx -> {
            JaProperties props = ctx.getBean(JaProperties.class);
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);

            assertThat(props.getGuardrail().isEnabled()).isFalse();
            assertThat(props.getGuardrail().isPromptInjectionEnabled()).isTrue();
            assertThat(props.getGuardrail().getPromptInjectionMode())
                    .isEqualTo(PromptInjectionGuardrail.Mode.BLOCK);
            assertThat(props.getGuardrail().isPiiRedactionEnabled()).isTrue();
            assertThat(props.getGuardrail().getMaxInputChars()).isNull();
            assertThat(props.getGuardrail().getMaxOutputChars()).isNull();
            assertThat(props.getGuardrail().getMaxOutputGuardRetries()).isEqualTo(2);

            assertThat(props.getToolOutput().getOffload().isEnabled()).isFalse();
            assertThat(props.getToolOutput().getOffload().getMaxBytes())
                    .isEqualTo(OffloadingToolOutputProjector.DEFAULT_MAX_BYTES);
            assertThat(props.getToolOutput().getOffload().getMaxLines())
                    .isEqualTo(OffloadingToolOutputProjector.DEFAULT_MAX_LINES);
            assertThat(props.getToolOutput().getOffload().getPreviewLines())
                    .isEqualTo(OffloadingToolOutputProjector.DEFAULT_PREVIEW_HEAD_LINES);
            assertThat(props.getToolOutput().getOffload().getPreviewBytes())
                    .isEqualTo(OffloadingToolOutputProjector.DEFAULT_PREVIEW_HEAD_BYTES);
            assertThat(props.getToolOutput().getOffload().getMaxEntries())
                    .isEqualTo(InMemoryToolOutputStore.DEFAULT_MAX_ENTRIES);
            assertThat(props.getToolOutput().getOffload().getMaxTotalBytes())
                    .isEqualTo(InMemoryToolOutputStore.DEFAULT_MAX_TOTAL_BYTES);

            assertThat(props.getBlob().getS3().isEnabled()).isFalse();
            assertThat(props.getBlob().getS3().getPrefix()).isEqualTo("ja-attachments");
            assertThat(props.getBlob().getS3().getRegion()).isEqualTo("us-east-1");
            assertThat(props.getBlob().getS3().getRequestTimeout())
                    .isEqualTo(Duration.ofSeconds(30L));
            assertThat(props.getBlob().getS3().getMaxObjectBytes())
                    .isEqualTo(50L * 1024L * 1024L);

            assertThat(runtime.inputGuardrails()).isEmpty();
            assertThat(runtime.outputGuardrails()).isEmpty();
            assertThat(runtime.maxOutputGuardRetries()).isEqualTo(2);
            assertThat(runtime.toolOutputStore()).isNull();
            assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
            assertThat(ctx.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(InMemoryAttachmentBlobStore.class);
        });
    }

    /** Verifies custom admission, live channel, guardrail, tool-output, and blob beans wire in. */
    @Test
    void customGovernanceAndGuardrailPortsTakePrecedence() {
        ExecutionAdmission customAdmission = new LocalExecutionAdmission(
                new ExecutionAdmissionPolicy(4, 2, 1, 2, Duration.ofSeconds(3L)));
        LiveEventChannel customChannel = new InMemoryLiveEventChannel();
        InputGuardrail customInputGuard = (context, input) -> ContentGuardDecision.allow();
        OutputGuardrail customOutputGuard = (context, output) -> ContentGuardDecision.allow();
        ToolOutputStore customToolOutputStore = new InMemoryToolOutputStore(8, 4096L);
        RecordingBlobStore customBlobStore = new RecordingBlobStore();

        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.jdbc.auto-install-schema", "true");
        props.setProperty("ja.agent.blob.s3.enabled", "true");

        withContext(props, ctx -> {
            ctx.wrapAndPut(DataSource.class, newH2DataSource());
            ctx.wrapAndPut(ExecutionAdmission.class, customAdmission);
            ctx.wrapAndPut(LiveEventChannel.class, customChannel);
            ctx.wrapAndPut(InputGuardrail.class, customInputGuard);
            ctx.wrapAndPut(OutputGuardrail.class, customOutputGuard);
            ctx.wrapAndPut(ToolOutputStore.class, customToolOutputStore);
            ctx.wrapAndPut(AttachmentBlobStore.class, customBlobStore);
        }, ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.executionAdmission()).isSameAs(customAdmission);
            assertThat(runtime.liveEventChannel()).isSameAs(customChannel);
            assertThat(runtime.inputGuardrails()).containsExactly(customInputGuard);
            assertThat(runtime.outputGuardrails()).containsExactly(customOutputGuard);
            assertThat(runtime.toolOutputStore()).isSameAs(customToolOutputStore);
            assertThat(ctx.getBean(AttachmentBlobStore.class)).isSameAs(customBlobStore);

            AgentStore store = ctx.getBean(AgentStore.class);
            assertThat(store).isInstanceOf(JdbcAgentStore.class);
            SessionKey sourceKey = new SessionKey("t1", "u1", "parent-s1");
            SessionKey childKey = new SessionKey("t1", "u1", "child-s1");
            byte[] payload = "hello-external-blob".getBytes(StandardCharsets.UTF_8);
            AttachmentRef ref = new AttachmentRef(
                    "att-1",
                    MediaModality.TEXT_DOCUMENT,
                    "text/plain",
                    "hello.txt",
                    payload.length,
                    sha256Hex(payload));
            DocumentContent document = new DocumentContent(
                    Base64.getEncoder().encodeToString(payload), "text/plain", "hello.txt");
            InitialContextSeed seed = new InitialContextSeed(
                    sourceKey,
                    "parent-run-1",
                    0L,
                    null,
                    List.of(new UserMessage(List.of(document), Instant.EPOCH)),
                    null,
                    1,
                    Instant.EPOCH);
            store.createSeededSession(
                    childKey, "demo", Map.of(), seed, List.of(new StoredAttachment(ref, payload)));
            assertThat(customBlobStore.putCount.get()).isEqualTo(1);
            assertThat(store.findAttachment(childKey, "att-1"))
                    .isPresent()
                    .get()
                    .extracting(StoredAttachment::content)
                    .isEqualTo(payload);
        });
    }

    /** Verifies built-in guardrails and retry ceiling activate and compose with custom beans. */
    @Test
    void guardrailSwitchesRegisterBuiltInAndCustomGuardrails() {
        InputGuardrail customInput = (context, input) -> ContentGuardDecision.allow();
        OutputGuardrail customOutput = (context, output) -> ContentGuardDecision.allow();

        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.guardrail.enabled", "true");
        props.setProperty("ja.agent.guardrail.prompt-injection-enabled", "true");
        props.setProperty("ja.agent.guardrail.prompt-injection-mode", "warn-only");
        props.setProperty("ja.agent.guardrail.pii-redaction-enabled", "true");
        props.setProperty("ja.agent.guardrail.max-input-chars", "512");
        props.setProperty("ja.agent.guardrail.max-output-chars", "1024");
        props.setProperty("ja.agent.guardrail.max-output-guard-retries", "4");

        withContext(props, ctx -> {
            ctx.wrapAndPut(InputGuardrail.class, customInput);
            ctx.wrapAndPut(OutputGuardrail.class, customOutput);
        }, ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.maxOutputGuardRetries()).isEqualTo(4);
            assertThat(runtime.inputGuardrails()).hasSize(4);
            assertThat(runtime.inputGuardrails().get(0)).isInstanceOf(PromptInjectionGuardrail.class);
            assertThat(((PromptInjectionGuardrail) runtime.inputGuardrails().get(0)).mode())
                    .isEqualTo(PromptInjectionGuardrail.Mode.WARN_ONLY);
            assertThat(runtime.inputGuardrails().get(1)).isInstanceOf(PiiRedactionGuardrail.class);
            assertThat(runtime.inputGuardrails().get(2)).isInstanceOf(ContentLengthGuardrail.class);
            assertThat(((ContentLengthGuardrail) runtime.inputGuardrails().get(2)).maxChars())
                    .isEqualTo(512);
            assertThat(runtime.inputGuardrails().get(3)).isSameAs(customInput);

            assertThat(runtime.outputGuardrails()).hasSize(3);
            assertThat(runtime.outputGuardrails().get(0)).isInstanceOf(PiiRedactionGuardrail.class);
            assertThat(runtime.outputGuardrails().get(1)).isInstanceOf(ContentLengthGuardrail.class);
            assertThat(((ContentLengthGuardrail) runtime.outputGuardrails().get(1)).maxChars())
                    .isEqualTo(1024);
            assertThat(runtime.outputGuardrails().get(2)).isSameAs(customOutput);
        });
    }

    /** Verifies individual built-in guardrail flags can be disabled cleanly. */
    @Test
    void guardrailIndividualFlagsDisableSpecificRules() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.guardrail.enabled", "true");
        props.setProperty("ja.agent.guardrail.prompt-injection-enabled", "false");
        props.setProperty("ja.agent.guardrail.pii-redaction-enabled", "false");

        withContext(props, ctx -> {
        }, ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.inputGuardrails()).isEmpty();
            assertThat(runtime.outputGuardrails()).isEmpty();
        });
    }

    /** Verifies tool-output offloading creates an in-memory store and honors custom thresholds. */
    @Test
    void toolOutputOffloadSwitchCreatesStoreAndOffloadingProjector() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.tool-output.offload.enabled", "true");
        props.setProperty("ja.agent.tool-output.offload.max-bytes", "256");
        props.setProperty("ja.agent.tool-output.offload.max-lines", "3");
        props.setProperty("ja.agent.tool-output.offload.preview-lines", "1");
        props.setProperty("ja.agent.tool-output.offload.preview-bytes", "64");
        props.setProperty("ja.agent.tool-output.offload.max-entries", "12");
        props.setProperty("ja.agent.tool-output.offload.max-total-bytes", "8192");

        withContext(props, ctx -> {
        }, ctx -> {
            JaProperties bound = ctx.getBean(JaProperties.class);
            assertThat(bound.getToolOutput().getOffload().isEnabled()).isTrue();
            assertThat(bound.getToolOutput().getOffload().getMaxBytes()).isEqualTo(256);
            assertThat(bound.getToolOutput().getOffload().getMaxLines()).isEqualTo(3);
            assertThat(bound.getToolOutput().getOffload().getPreviewLines()).isEqualTo(1);
            assertThat(bound.getToolOutput().getOffload().getPreviewBytes()).isEqualTo(64);
            assertThat(bound.getToolOutput().getOffload().getMaxEntries()).isEqualTo(12);
            assertThat(bound.getToolOutput().getOffload().getMaxTotalBytes()).isEqualTo(8192L);

            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolOutputStore()).isInstanceOf(InMemoryToolOutputStore.class);
            assertThat(ctx.getBean(ToolOutputStore.class)).isSameAs(runtime.toolOutputStore());
            assertThat(runtime.toolOutputProjector()).isInstanceOf(OffloadingToolOutputProjector.class);

            SessionKey sessionKey = new SessionKey("t1", "u1", "s1");
            RunKey runKey = new RunKey(sessionKey, "r1");
            ToolCallContext callContext = new ToolCallContext(
                    sessionKey, runKey, "tc-1", "ek-1", 0, CancellationToken.none(), ToolUpdateSink.noop());
            AgentTool tool = Tools.define(
                    "dump_log",
                    "dump",
                    JsonObject.empty(),
                    (context, args, cancel, updates) ->
                            CompletableFuture.completedFuture(ToolResult.text("ok")));
            String oversized = "line1\nline2\nline3\nline4\nline5\n012345678901234567890123456789";
            ToolResult projected = runtime.toolOutputProjector()
                    .project(callContext, tool, ToolResult.text(oversized));
            String rendered = ((TextContent) projected.content().get(0)).text();
            assertThat(rendered).contains("read_tool_output");
        });
    }

    /** Verifies offload prefers stateless BlobToolOutputStore when a persistent blob store exists. */
    @Test
    void toolOutputOffloadPrefersBlobToolOutputStoreWithPersistentBlobStore() {
        RecordingBlobStore customBlobStore = new RecordingBlobStore();
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.tool-output.offload.enabled", "true");

        withContext(props, ctx -> ctx.wrapAndPut(AttachmentBlobStore.class, customBlobStore), ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolOutputStore()).isInstanceOf(BlobToolOutputStore.class);
            assertThat(ctx.getBean(ToolOutputStore.class)).isSameAs(runtime.toolOutputStore());
            assertThat(runtime.toolOutputProjector()).isInstanceOf(OffloadingToolOutputProjector.class);
        });
    }

    /** Verifies S3 credentials are redacted in {@code toString()} and omitted from JSON output. */
    @Test
    void s3PropertiesRedactCredentialsInToStringAndJson() throws Exception {
        Props props = new Props();
        props.setProperty("ja.agent.blob.s3.enabled", "true");
        props.setProperty("ja.agent.blob.s3.bucket", "my-attachments");
        props.setProperty("ja.agent.blob.s3.prefix", "prod/ja");
        props.setProperty("ja.agent.blob.s3.region", "ap-southeast-1");
        props.setProperty("ja.agent.blob.s3.endpoint-override", "https://minio.local:9000?token=secret-q");
        props.setProperty("ja.agent.blob.s3.force-path-style", "true");
        props.setProperty("ja.agent.blob.s3.access-key-id", "AKIA-TEST-ACCESS-KEY");
        props.setProperty("ja.agent.blob.s3.secret-access-key", "SUPER-SECRET-KEY-VALUE");
        props.setProperty("ja.agent.blob.s3.request-timeout", "12s");
        props.setProperty("ja.agent.blob.s3.max-object-bytes", "1048576");

        JaProperties bound = JaPropertiesBinder.bind(props);
        JaS3BlobProperties s3 = bound.getBlob().getS3();
        assertThat(s3.isEnabled()).isTrue();
        assertThat(s3.getBucket()).isEqualTo("my-attachments");
        assertThat(s3.getPrefix()).isEqualTo("prod/ja");
        assertThat(s3.getRegion()).isEqualTo("ap-southeast-1");
        assertThat(s3.isForcePathStyle()).isTrue();
        assertThat(s3.getRequestTimeout()).isEqualTo(Duration.ofSeconds(12L));
        assertThat(s3.getMaxObjectBytes()).isEqualTo(1_048_576L);

        String diagnostics = s3.toString();
        assertThat(diagnostics)
                .doesNotContain("AKIA-TEST-ACCESS-KEY")
                .doesNotContain("SUPER-SECRET-KEY-VALUE")
                .doesNotContain("secret-q")
                .contains("<redacted>");

        String json = new ObjectMapper().findAndRegisterModules().writeValueAsString(s3);
        assertThat(json)
                .doesNotContain("AKIA-TEST-ACCESS-KEY")
                .doesNotContain("SUPER-SECRET-KEY-VALUE");
    }

    /** Verifies missing S3 bucket fails fast before creating any client. */
    @Test
    void s3EnabledWithoutBucketFailsFast() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.blob.s3.enabled", "true");
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        try {
            assertThatThrownBy(ctx::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("ja.agent.blob.s3.bucket");
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Verifies enabling S3 with an existing {@link S3Client} bean creates {@link S3AttachmentBlobStore}. */
    @Test
    void s3EnabledWithInjectedS3ClientCreatesS3AttachmentBlobStore() {
        S3Client stubClient = (S3Client) Proxy.newProxyInstance(
                S3Client.class.getClassLoader(),
                new Class<?>[]{S3Client.class},
                (proxy, method, args) -> {
                    if ("toString".equals(method.getName())) {
                        return "StubS3Client";
                    }
                    if ("close".equals(method.getName())) {
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.blob.s3.enabled", "true");
        props.setProperty("ja.agent.blob.s3.bucket", "unit-test-bucket");
        props.setProperty("ja.agent.blob.s3.endpoint-override", "https://minio.local:9000");
        props.setProperty("ja.agent.blob.s3.force-path-style", "true");

        withContext(props, ctx -> ctx.wrapAndPut(S3Client.class, stubClient), ctx -> {
            assertThat(ctx.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(S3AttachmentBlobStore.class);
        });
    }

    /** Verifies enabling S3 without {@code ja-blob-s3} on classpath fails with clear guidance. */
    @Test
    void s3EnabledWithoutOptionalModuleFailsFast() {
        ClassLoader filtered = new ClassLoader(getClass().getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("io.github.kongweiguang.ja.blob.s3.")
                        || name.startsWith("software.amazon.awssdk.")) {
                    throw new ClassNotFoundException(name);
                }
                return super.loadClass(name, resolve);
            }
        };
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.blob.s3.enabled", "true");
        props.setProperty("ja.agent.blob.s3.bucket", "missing-module-bucket");
        AppContext ctx = new AppContext(filtered, props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        try {
            assertThatThrownBy(ctx::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("ja-blob-s3");
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    private static void withContext(
            Props props, Consumer<AppContext> customizer, Consumer<AppContext> assertion) {
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        customizer.accept(ctx);
        ctx.start();
        try {
            assertion.accept(ctx);
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    private static DataSource newH2DataSource() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:ja_solon_p11_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }

    private static String sha256Hex(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (Exception error) {
            throw new IllegalStateException(error);
        }
    }

    private static final class RecordingBlobStore implements AttachmentBlobStore {
        private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();
        private final AtomicInteger putCount = new AtomicInteger();

        @Override
        public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
            putCount.incrementAndGet();
            String key = sessionKey.tenantId() + "/" + sessionKey.userId()
                    + "/" + sessionKey.sessionId() + "/" + ref.attachmentId();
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
            return Optional.of(sessionKey.tenantId() + "/" + sessionKey.userId()
                    + "/" + sessionKey.sessionId() + "/" + objectId);
        }

        @Override
        public void delete(SessionKey sessionKey, String storageKey) {
            blobs.remove(storageKey);
        }

        @Override
        public void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix) {
            String prefix = sessionKey.tenantId() + "/" + sessionKey.userId()
                    + "/" + sessionKey.sessionId() + "/" + objectIdPrefix;
            blobs.keySet().removeIf(key -> key.startsWith(prefix));
        }

        @Override
        public void deleteSession(SessionKey sessionKey) {
            String prefix = sessionKey.tenantId() + "/" + sessionKey.userId()
                    + "/" + sessionKey.sessionId() + "/";
            blobs.keySet().removeIf(key -> key.startsWith(prefix));
        }
    }
}
