/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.ModelSummaryGenerator;
import io.github.kongweiguang.ja.agent.context.SummaryGenerator;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.DefaultApprovalArgumentProjector;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.DefaultToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.Credentials;
import io.github.kongweiguang.ja.ai.spi.HttpTransport;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.starter.common.properties.JaApprovalProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaAttachmentProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaCompactionProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaContextProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaModelProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRedisProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRetryProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaSubrunProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaToolOutputProperties;
import java.lang.reflect.Method;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Framework-neutral runtime assembly helpers shared between Spring Boot and Solon starter
 * auto-configurations.
 *
 * <p>Keeps optional module constants, policy builders, credential binding, summary generator
 * selection, tool-output offload wiring, and reflective resource gauge binding in a single source
 * of truth so the two starters never drift.
 *
 * @author kongweiguang
 */
public final class JaRuntimeWiringSupport {
    private static final Logger LOGGER = LoggerFactory.getLogger(JaRuntimeWiringSupport.class);

    /** Optional MCP extension class name for live session gauge discovery. */
    public static final String MCP_EXTENSION_CLASS =
            "io.github.kongweiguang.ja.mcp.McpExtension";
    /** Optional Docker sandbox provider class name for live container gauge discovery. */
    public static final String DOCKER_SANDBOX_PROVIDER_CLASS =
            "io.github.kongweiguang.ja.sandbox.docker.DockerSandboxProvider";
    /** Optional managed sandbox provider class name (covers K8s & custom backends). */
    public static final String MANAGED_SANDBOX_PROVIDER_CLASS =
            "io.github.kongweiguang.ja.sandbox.backend.ManagedSandboxProvider";
    /** Optional Spring Boot SSE bridge class name for active subscription gauge discovery. */
    public static final String SPRING_SSE_BRIDGE_CLASS =
            "io.github.kongweiguang.ja.spring.web.AgentSseBridge";
    /** Optional Solon SSE bridge class name for active subscription gauge discovery. */
    public static final String SOLON_SSE_BRIDGE_CLASS =
            "io.github.kongweiguang.ja.solon.web.AgentSseBridge";
    /** Optional JDBC store class name used for default auto-recovery detection. */
    public static final String JDBC_STORE_CLASS =
            "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore";
    /** Optional Redis live event channel class name. */
    public static final String REDIS_LIVE_EVENT_CHANNEL_CLASS =
            "io.github.kongweiguang.ja.redis.RedisLiveEventChannel";
    /** Optional Redis execution admission class name. */
    public static final String REDIS_EXECUTION_ADMISSION_CLASS =
            "io.github.kongweiguang.ja.redis.RedisExecutionAdmission";
    /** Optional Jedis pool class name. */
    public static final String JEDIS_POOL_CLASS =
            "redis.clients.jedis.JedisPool";
    /** Warning emitted when falling back to ephemeral attachment blob storage. */
    public static final String EPHEMERAL_BLOB_STORE_WARNING =
            "Ja is using ephemeral InMemoryAttachmentBlobStore; attachment binaries will NOT survive "
                    + "restart. Add ja-store-local, use JDBC inline attachment storage, or provide "
                    + "a custom AttachmentBlobStore bean for persistence.";
    /** Warning emitted when falling back to ephemeral in-memory session storage. */
    public static final String EPHEMERAL_AGENT_STORE_WARNING =
            "Ja is using ephemeral InMemoryAgentStore; sessions and data will NOT survive "
                    + "restart. Add ja-store-local or ja-store-jdbc for persistence.";

    private JaRuntimeWiringSupport() {
    }

    /**
     * Creates a first-present-wins resolver binding any explicit {@code model.apiKey} strictly to
     * its resolved credential id so it never wildcard-matches unrelated providers.
     */
    public static CredentialResolver createCredentialResolver(JaModelProperties model) {
        String apiKey = model.getApiKey();
        CredentialResolver environment = Credentials.fromEnvironment();
        if (model.isAnonymous()) {
            ModelRouteResolverSupport.explicitCredentialId(model);
            return environment;
        }
        if (apiKey == null || apiKey.isBlank()) {
            return environment;
        }
        String credentialId = ModelRouteResolverSupport.explicitCredentialId(model);
        if (ModelRef.ANONYMOUS_CREDENTIAL_ID.equals(credentialId)) {
            return environment;
        }
        return Credentials.composite(Credentials.fixed(credentialId, apiKey), environment);
    }

    /** Creates the configured bounded exponential backoff policy. */
    public static RetryPolicy createRetryPolicy(JaRetryProperties retry) {
        return RetryPolicy.exponential(
                retry.getMaxAttempts(), retry.getInitialDelay(), retry.getMaxDelay());
    }

    /** Creates built-in providers and appends all application providers in container order. */
    public static ProviderRegistry createProviderRegistry(
            HttpTransport transport,
            CredentialResolver credentialResolver,
            RetryPolicy retryPolicy,
            List<ModelProvider> modelProviders) {
        JsonCodec codec = JacksonJsonCodec.shared();
        ProviderRegistry registry = ProviderRegistry.createDefault(
                transport, codec, credentialResolver, retryPolicy);
        modelProviders.forEach(registry::register);
        return registry;
    }

    /** Applies the optional per-contributor context timeout override onto {@code settings}. */
    public static RuntimeSettings applyContextTimeout(
            RuntimeSettings settings, JaContextProperties contextProperties) {
        if (contextProperties == null || contextProperties.getContributorTimeout() == null) {
            return settings;
        }
        return settings.toBuilder()
                .contributorTimeout(contextProperties.getContributorTimeout())
                .build();
    }

    /** Resolves effective auto-recovery enablement, defaulting to {@code true} for JDBC stores. */
    public static boolean resolveAutoRecovery(Boolean explicit, AgentStore resolvedStore) {
        return explicit != null
                ? explicit
                : JDBC_STORE_CLASS.equals(resolvedStore.getClass().getName());
    }

    /** Builds core {@link AttachmentLimits} from bound starter attachment properties. */
    public static AttachmentLimits attachmentLimits(JaAttachmentProperties attachments) {
        return new AttachmentLimits(
                attachments.getMaxFileBytes(),
                attachments.getMaxRequestBytes(),
                attachments.getMaxAttachmentsPerMessage(),
                attachments.getMaxAttachmentsPerRequest(),
                AttachmentLimits.defaults().allowedMimeTypes());
    }

    /** Builds the default approval policy from bound properties using strict metadata projection. */
    public static ApprovalPolicy defaultApprovalPolicy(JaApprovalProperties approval) {
        return new ApprovalPolicy(
                approval.getTimeout(),
                DefaultApprovalArgumentProjector.strictDefault(),
                approval.getPolicyRevision(),
                Map.of(),
                approval.getRequiredTools());
    }

    /** Builds the default sub-run policy from bound properties. */
    public static SubRunPolicy defaultSubRunPolicy(JaSubrunProperties subrun) {
        return new SubRunPolicy(
                subrun.getMaxDepth(),
                subrun.getMaxConcurrentChildren(),
                subrun.isInheritAttachments(),
                subrun.getAllowedTools(),
                true);
    }

    /**
     * Builds the default summary generator from {@code summary.mode}, keeping mock routes offline
     * when {@link JaCompactionProperties.SummaryMode#AUTO} is selected.
     */
    public static SummaryGenerator defaultSummaryGenerator(
            JaCompactionProperties compaction,
            ProviderRegistry providerRegistry,
            ModelRef primaryModel,
            ContextPolicy policy) {
        JaCompactionProperties.SummaryProperties summary = compaction.getSummary();
        JaCompactionProperties.SummaryMode mode = summary.getMode();
        if (mode == null || mode == JaCompactionProperties.SummaryMode.DETERMINISTIC) {
            return SummaryGenerator.deterministic();
        }
        ModelRef summaryModel = ModelRouteResolverSupport.resolveSummary(summary, primaryModel);
        if (mode == JaCompactionProperties.SummaryMode.AUTO
                && ModelApi.MOCK.equals(summaryModel.api())) {
            return SummaryGenerator.deterministic();
        }
        ModelProvider provider = providerRegistry.resolve(summaryModel);
        return new ModelSummaryGenerator(
                provider,
                summaryModel,
                ThinkingLevel.OFF,
                SummaryGenerator.deterministic(),
                policy.maxSummaryCalls());
    }

    /** Creates a blob-backed or bounded in-memory {@link ToolOutputStore} for offloading. */
    public static ToolOutputStore createDefaultToolOutputStore(
            JaToolOutputProperties.OffloadProperties offload,
            AttachmentBlobStore blobStore,
            Clock clock) {
        if (blobStore != null && !(blobStore instanceof InMemoryAttachmentBlobStore)) {
            return new BlobToolOutputStore(blobStore);
        }
        Clock effectiveClock = clock != null ? clock : Clock.systemUTC();
        return new InMemoryToolOutputStore(
                offload.getMaxEntries(), offload.getMaxTotalBytes(), effectiveClock);
    }

    /** Configures tool-output store and projector wiring on {@code builder}. */
    public static void configureToolOutputOffload(
            JaToolOutputProperties.OffloadProperties offload,
            ToolOutputStore resolvedStore,
            ToolOutputProjector customProjector,
            AgentRuntime.Builder builder) {
        if (resolvedStore != null) {
            builder.toolOutputStore(resolvedStore);
        }
        if (offload.isEnabled()) {
            builder.toolOutputOffloadEnabled(true);
            if (customProjector != null) {
                builder.toolOutputProjector(customProjector);
            } else if (resolvedStore != null) {
                builder.toolOutputProjector(new OffloadingToolOutputProjector(
                        resolvedStore,
                        offload.getMaxBytes(),
                        offload.getMaxLines(),
                        offload.getPreviewLines(),
                        offload.getPreviewLines(),
                        offload.getPreviewBytes(),
                        offload.getPreviewBytes(),
                        new DefaultToolOutputProjector(
                                offload.getMaxBytes(), offload.getMaxLines())));
            }
        } else if (customProjector != null) {
            builder.toolOutputProjector(customProjector);
        }
    }

    /**
     * Fails fast when {@code ja.agent.redis.enabled=true} requires {@code ja-redis} classes for
     * either live events or distributed admission that are not overridden by custom beans.
     */
    public static void validateRedisAvailability(
            JaRedisProperties redis,
            LiveEventChannel liveEventChannel,
            ExecutionAdmission executionAdmission,
            ClassLoader loader) {
        boolean needsRedisLiveEvents = liveEventChannel == null
                && redis.isEnabled()
                && redis.isLiveEventsEnabled();
        boolean needsRedisAdmission = executionAdmission == null
                && redis.isEnabled()
                && redis.isAdmissionEnabled();
        if (!needsRedisLiveEvents && !needsRedisAdmission) {
            return;
        }
        if (!isRedisAvailable(loader)) {
            throw new IllegalStateException(
                    "ja.agent.redis.enabled=true requires ja-redis on the classpath "
                            + "(or custom LiveEventChannel/ExecutionAdmission beans)");
        }
    }

    /** Checks whether all required Redis cluster classes are loadable on {@code loader}. */
    public static boolean isRedisAvailable(ClassLoader loader) {
        return isClassPresent(REDIS_LIVE_EVENT_CHANNEL_CLASS, loader)
                && isClassPresent(REDIS_EXECUTION_ADMISSION_CLASS, loader)
                && isClassPresent(JEDIS_POOL_CLASS, loader);
    }

    /** Checks whether a class name can be resolved without initializing static blocks. */
    public static boolean isClassPresent(String className, ClassLoader loader) {
        ClassLoader effectiveLoader = loader;
        if (effectiveLoader == null) {
            effectiveLoader = Thread.currentThread().getContextClassLoader();
        }
        if (effectiveLoader == null) {
            effectiveLoader = JaRuntimeWiringSupport.class.getClassLoader();
        }
        try {
            Class.forName(className, false, effectiveLoader);
            return true;
        } catch (ClassNotFoundException | LinkageError ignored) {
            return false;
        }
    }

    /** Binds a summing {@link IntSupplier} across discovered beans exposing {@code methodName}. */
    public static void bindResourceGauge(
            Collection<?> beans, String methodName, Consumer<IntSupplier> binder) {
        if (beans.isEmpty()) {
            return;
        }
        List<MethodCountSource> sources = new ArrayList<>(beans.size());
        for (Object bean : beans) {
            if (bean == null) {
                continue;
            }
            try {
                Method method = bean.getClass().getMethod(methodName);
                sources.add(new MethodCountSource(bean, method));
            } catch (NoSuchMethodException | RuntimeException failure) {
                LOGGER.debug(
                        "Skipping {} gauge binding on {}",
                        methodName,
                        bean.getClass().getName(),
                        failure);
            }
        }
        if (sources.isEmpty()) {
            return;
        }
        binder.accept(() -> sumCounts(sources, methodName));
    }

    /** Reads and saturating-sums non-negative live counts while isolating reflection failures. */
    private static int sumCounts(List<MethodCountSource> sources, String methodName) {
        long total = 0L;
        for (MethodCountSource source : sources) {
            try {
                Object value = source.method().invoke(source.target());
                if (value instanceof Number number) {
                    total += Math.max(0L, number.longValue());
                }
            } catch (ReflectiveOperationException | RuntimeException failure) {
                LOGGER.debug(
                        "Failed to read {} from {}",
                        methodName,
                        source.target().getClass().getName(),
                        failure);
            }
        }
        return total >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) total;
    }

    /** Returns whether an optional configuration override carries non-whitespace text. */
    public static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    /** Normalizes a nullable prompt to the non-null value required by the core builder. */
    public static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /** Pairs an optional resource bean with its cached zero-argument count accessor. */
    private record MethodCountSource(Object target, Method method) {
    }
}
