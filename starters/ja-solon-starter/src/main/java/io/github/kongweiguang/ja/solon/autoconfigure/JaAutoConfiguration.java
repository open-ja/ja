/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.DefaultCompactionStrategy;
import io.github.kongweiguang.ja.agent.context.DefaultTokenEstimator;
import io.github.kongweiguang.ja.agent.context.ModelSummaryGenerator;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.context.SummaryGenerator;
import io.github.kongweiguang.ja.agent.context.TokenEstimator;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.extension.AgentExtension;
import io.github.kongweiguang.ja.agent.governance.CostEstimator;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.guardrail.ContentLengthGuardrail;
import io.github.kongweiguang.ja.agent.governance.guardrail.PiiRedactionGuardrail;
import io.github.kongweiguang.ja.agent.governance.guardrail.PromptInjectionGuardrail;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.ToolGuardrail;
import io.github.kongweiguang.ja.agent.middleware.TurnPlanner;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.DefaultApprovalArgumentProjector;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.DefaultToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.Credentials;
import io.github.kongweiguang.ja.ai.spi.HttpTransport;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.ModelRouter;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.solon.properties.JaContextProperties;
import io.github.kongweiguang.ja.solon.properties.JaGuardrailProperties;
import io.github.kongweiguang.ja.solon.properties.JaProperties;
import io.github.kongweiguang.ja.solon.properties.JaStorageProperties;
import io.github.kongweiguang.ja.solon.properties.JaToolOutputProperties;
import java.lang.reflect.Method;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.BeanWrap;
import org.noear.solon.core.util.ClassUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Conditional Solon composition root for the Ja 1.0 agent runtime.
 *
 * <p>Only stable Ja core APIs are referenced directly. Optional observability and SSE modules are
 * guarded by {@link ClassUtil#loadClass(ClassLoader, String)} checks and isolated in separate
 * classes so applications omitting those dependencies never trigger missing-class linkage errors.
 * Bound properties flow through core's {@link RuntimeSettings}, and {@link AgentEventWireCodec}
 * plus {@link EventDelivery} are exposed straight from the assembled runtime so zero wire or
 * streaming logic is duplicated in Solon.
 *
 * @author kongweiguang
 */
public final class JaAutoConfiguration {
    private static final Logger LOGGER = LoggerFactory.getLogger(JaAutoConfiguration.class);
    private static final String OBSERVABILITY_CLASS =
            "io.github.kongweiguang.ja.observability.JaObservability";
    private static final String METER_REGISTRY_CLASS =
            "io.micrometer.core.instrument.MeterRegistry";
    private static final String OTEL_API_CLASS =
            "io.opentelemetry.api.GlobalOpenTelemetry";
    private static final String OTEL_BRIDGE_CLASS =
            "io.github.kongweiguang.ja.observability.otel.OtelExecutionTraceBridge";
    private static final String JDBC_DATA_SOURCE_CLASS = "javax.sql.DataSource";
    private static final String JDBC_STORE_CLASS =
            "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore";
    private static final String JDBC_SCHEMA_CLASS =
            "io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema";
    private static final String LOCAL_BUNDLE_CLASS =
            "io.github.kongweiguang.ja.store.local.LocalStorageBundle";
    private static final String LOCAL_BLOB_STORE_CLASS =
            "io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore";
    private static final String EPHEMERAL_BLOB_STORE_WARNING =
            "Ja is using ephemeral InMemoryAttachmentBlobStore; attachment binaries will NOT survive "
                    + "restart. Add ja-store-local or enable ja-blob-s3 for persistence.";
    private static final String S3_BLOB_STORE_CLASS =
            "io.github.kongweiguang.ja.blob.s3.S3AttachmentBlobStore";
    private static final String S3_OPTIONS_CLASS =
            "io.github.kongweiguang.ja.blob.s3.S3BlobStoreOptions";
    private static final String REDIS_LIVE_EVENT_CHANNEL_CLASS =
            "io.github.kongweiguang.ja.redis.RedisLiveEventChannel";
    private static final String REDIS_EXECUTION_ADMISSION_CLASS =
            "io.github.kongweiguang.ja.redis.RedisExecutionAdmission";
    private static final String JEDIS_POOL_CLASS =
            "redis.clients.jedis.JedisPool";
    private static final String MCP_EXTENSION_CLASS =
            "io.github.kongweiguang.ja.mcp.McpExtension";
    private static final String DOCKER_SANDBOX_PROVIDER_CLASS =
            "io.github.kongweiguang.ja.sandbox.docker.DockerSandboxProvider";

    private JaAutoConfiguration() {
    }

    /**
     * Registers default Ja runtime beans into {@code context} without overriding user-defined
     * beans, recording only starter-owned {@link AutoCloseable} resources for plugin shutdown.
     *
     * @param context Solon application context
     * @param ownedCloseables LIFO stack of resources created and owned by this starter
     */
    public static void initialize(AppContext context, Deque<AutoCloseable> ownedCloseables) {
        JaProperties properties = context.getBean(JaProperties.class);
        if (properties == null) {
            properties = JaProperties.bind(context.cfg());
            context.wrapAndPut(JaProperties.class, properties);
        }

        JaStorageProperties storageProperties = context.getBean(JaStorageProperties.class);
        if (storageProperties == null) {
            storageProperties = JaStorageProperties.bind(context.cfg());
            context.wrapAndPut(JaStorageProperties.class, storageProperties);
        }

        JaContextProperties contextProperties = context.getBean(JaContextProperties.class);
        if (contextProperties == null) {
            contextProperties = JaContextProperties.bind(context.cfg());
            context.wrapAndPut(JaContextProperties.class, contextProperties);
        }

        JaToolSearchAutoConfiguration.registerIfApplicable(context);

        JaToolBeanScanner toolScanner = context.getBean(JaToolBeanScanner.class);
        if (toolScanner == null) {
            toolScanner = new JaToolBeanScanner();
            context.wrapAndPut(JaToolBeanScanner.class, toolScanner);
        }

        CredentialResolver credentialResolver = context.getBean(CredentialResolver.class);
        if (credentialResolver == null) {
            credentialResolver = createCredentialResolver(properties);
            context.wrapAndPut(CredentialResolver.class, credentialResolver);
        }

        RetryPolicy retryPolicy = context.getBean(RetryPolicy.class);
        if (retryPolicy == null) {
            retryPolicy = createRetryPolicy(properties);
            context.wrapAndPut(RetryPolicy.class, retryPolicy);
        }

        HttpTransport transport = context.getBean(HttpTransport.class);
        if (transport == null) {
            OkHttpTransport ownedTransport =
                    new OkHttpTransport(properties.getHttp().toTransportOptions());
            ownedCloseables.push(ownedTransport);
            transport = ownedTransport;
            context.wrapAndPut(HttpTransport.class, transport);
        }

        ProviderRegistry providerRegistry = context.getBean(ProviderRegistry.class);
        if (providerRegistry == null) {
            providerRegistry = createProviderRegistry(
                    transport, credentialResolver, retryPolicy, context);
            context.wrapAndPut(ProviderRegistry.class, providerRegistry);
        }

        Clock storeClock = context.getBean(Clock.class);
        Clock effectiveClock = storeClock != null ? storeClock : Clock.systemUTC();
        AttachmentBlobStore blobStore = context.getBean(AttachmentBlobStore.class);
        AgentStore agentStore = context.getBean(AgentStore.class);

        if (agentStore == null) {
            agentStore = resolveDefaultAgentStore(
                    context, properties, storageProperties, effectiveClock, blobStore, ownedCloseables);
            context.wrapAndPut(AgentStore.class, agentStore);
            blobStore = context.getBean(AttachmentBlobStore.class);
        }

        if (blobStore == null) {
            blobStore = createAttachmentBlobStore(
                    context, properties, storageProperties, false, ownedCloseables);
            context.wrapAndPut(AttachmentBlobStore.class, blobStore);
        }

        registerOptionalObservability(context, properties);
        registerOptionalTracing(context, properties);

        LiveEventChannel liveEventChannel = context.getBean(LiveEventChannel.class);
        ExecutionAdmission executionAdmission = context.getBean(ExecutionAdmission.class);
        boolean useRedisLiveEvents = liveEventChannel == null
                && properties.getRedis().isEnabled()
                && properties.getRedis().isLiveEventsEnabled();
        boolean useRedisAdmission = executionAdmission == null
                && properties.getRedis().isEnabled()
                && properties.getRedis().isAdmissionEnabled();
        if ((useRedisLiveEvents || useRedisAdmission) && !isRedisAvailable(context.getClassLoader())) {
            throw new IllegalStateException(
                    "ja.agent.redis.enabled=true requires ja-redis on the classpath "
                            + "(or custom LiveEventChannel/ExecutionAdmission beans)");
        }
        if (useRedisLiveEvents || useRedisAdmission) {
            JaRedisAutoConfiguration.resolveOrCreateOptions(context, properties);
            JaRedisAutoConfiguration.resolveOrCreatePool(context, properties, ownedCloseables);
        }
        if (liveEventChannel == null) {
            liveEventChannel = useRedisLiveEvents
                    ? JaRedisAutoConfiguration.createLiveEventChannel(context, properties, ownedCloseables)
                    : new InMemoryLiveEventChannel();
            context.wrapAndPut(LiveEventChannel.class, liveEventChannel);
        }
        if (useRedisAdmission) {
            executionAdmission = JaRedisAutoConfiguration.createExecutionAdmission(
                    context, properties, ownedCloseables);
            context.wrapAndPut(ExecutionAdmission.class, executionAdmission);
        }

        AgentRuntime runtime = context.getBean(AgentRuntime.class);
        if (runtime == null) {
            runtime = buildRuntime(
                    properties,
                    credentialResolver,
                    providerRegistry,
                    agentStore,
                    liveEventChannel,
                    toolScanner,
                    context);
            ownedCloseables.push(runtime);
            context.wrapAndPut(AgentRuntime.class, runtime);
        }

        if (!context.hasWrap(AgentEventWireCodec.class)) {
            context.wrapAndPut(AgentEventWireCodec.class, runtime.wireCodec());
        }
        if (!context.hasWrap(EventDelivery.class)) {
            context.wrapAndPut(EventDelivery.class, runtime.eventDelivery());
        }
    }

    /**
     * Creates a first-present-wins resolver binding any explicit {@code model.apiKey} strictly to
     * its resolved credential id so it never wildcard-matches unrelated providers.
     *
     * <p>Anonymous routes never bind inline keys onto {@link ModelRef#ANONYMOUS_CREDENTIAL_ID} and
     * validate contradictory auth combinations fail-fast via
     * {@link ModelRouteResolver#explicitCredentialId}.
     */
    private static CredentialResolver createCredentialResolver(JaProperties properties) {
        JaProperties.ModelProperties model = properties.getModel();
        String apiKey = model.getApiKey();
        CredentialResolver environment = Credentials.fromEnvironment();
        if (model.isAnonymous()) {
            ModelRouteResolver.explicitCredentialId(model);
            return environment;
        }
        if (apiKey == null || apiKey.isBlank()) {
            return environment;
        }
        String credentialId = ModelRouteResolver.explicitCredentialId(model);
        if (ModelRef.ANONYMOUS_CREDENTIAL_ID.equals(credentialId)) {
            return environment;
        }
        return Credentials.composite(Credentials.fixed(credentialId, apiKey), environment);
    }

    /** Creates the configured bounded exponential backoff policy. */
    private static RetryPolicy createRetryPolicy(JaProperties properties) {
        JaProperties.RetryProperties retry = properties.getRetry();
        return RetryPolicy.exponential(
                retry.getMaxAttempts(), retry.getInitialDelay(), retry.getMaxDelay());
    }

    /**
     * Creates built-in providers and appends all application providers sorted by bean index.
     *
     * <p>The registry resolves the newest matching provider, so an application provider can replace
     * a built-in protocol without modifying this class.
     */
    private static ProviderRegistry createProviderRegistry(
            HttpTransport transport,
            CredentialResolver credentialResolver,
            RetryPolicy retryPolicy,
            AppContext context) {
        JsonCodec codec = new JacksonJsonCodec();
        ProviderRegistry registry = ProviderRegistry.createDefault(
                transport, codec, credentialResolver, retryPolicy);
        orderedBeansOfType(context, ModelProvider.class).forEach(registry::register);
        return registry;
    }

    /**
     * Resolves the attachment blob store following {@code custom > S3 > local (JDBC mode) >
     * ephemeral in-memory} priority, guarding optional S3 and local-file linkage behind class
     * existence checks.
     */
    private static AttachmentBlobStore createAttachmentBlobStore(
            AppContext context,
            JaProperties properties,
            JaStorageProperties storageProperties,
            boolean allowLocalBlobFallback,
            Deque<AutoCloseable> ownedCloseables) {
        ClassLoader loader = context.getClassLoader();
        if (properties.getBlob().getS3().isEnabled()) {
            if (ClassUtil.loadClass(loader, S3_BLOB_STORE_CLASS) == null
                    || ClassUtil.loadClass(loader, S3_OPTIONS_CLASS) == null) {
                throw new IllegalStateException(
                        "ja.agent.blob.s3.enabled=true requires ja-blob-s3 on the classpath "
                                + "(or a custom AttachmentBlobStore bean)");
            }
            return JaS3BlobAutoConfiguration.create(context, properties, ownedCloseables);
        }
        if (allowLocalBlobFallback && ClassUtil.loadClass(loader, LOCAL_BLOB_STORE_CLASS) != null) {
            return JaLocalStoreAutoConfiguration.openLocalBlobStore(
                    storageProperties, ownedCloseables);
        }
        LOGGER.warn(EPHEMERAL_BLOB_STORE_WARNING);
        return new InMemoryAttachmentBlobStore();
    }

    /**
     * Resolves the default {@link AgentStore} following {@code jdbc > local > ephemeral} priority
     * from {@code ja.storage.mode}, logging an explicit warning before falling back to transient
     * {@link InMemoryAgentStore}.
     */
    private static AgentStore resolveDefaultAgentStore(
            AppContext context,
            JaProperties properties,
            JaStorageProperties storageProperties,
            Clock clock,
            AttachmentBlobStore existingBlobStore,
            Deque<AutoCloseable> ownedCloseables) {
        ClassLoader loader = context.getClassLoader();
        JaStorageProperties.Mode mode = storageProperties.getMode();

        if (mode == JaStorageProperties.Mode.JDBC) {
            if (!isJdbcAvailable(loader)) {
                throw new IllegalStateException(
                        "ja.storage.mode=jdbc requires ja-store-jdbc on "
                                + "the classpath (or a custom AgentStore bean)");
            }
            AttachmentBlobStore blobStore = existingBlobStore;
            if (blobStore == null) {
                blobStore = createAttachmentBlobStore(
                        context, properties, storageProperties, true, ownedCloseables);
                context.wrapAndPut(AttachmentBlobStore.class, blobStore);
            }
            return JaJdbcStoreAutoConfiguration.create(context, storageProperties, clock, blobStore);
        }

        if (mode == JaStorageProperties.Mode.LOCAL) {
            if (ClassUtil.loadClass(loader, LOCAL_BUNDLE_CLASS) == null) {
                throw new IllegalStateException(
                        "ja.storage.mode=local requires ja-store-local on "
                                + "the classpath (or a custom AgentStore bean)");
            }
            return JaLocalStoreAutoConfiguration.registerBundle(
                    context, storageProperties, properties, clock, existingBlobStore, ownedCloseables);
        }

        if (mode == JaStorageProperties.Mode.AUTO) {
            if (isJdbcAvailable(loader) && hasDataSourceBean(context, loader)) {
                AttachmentBlobStore blobStore = existingBlobStore;
                if (blobStore == null) {
                    blobStore = createAttachmentBlobStore(
                            context, properties, storageProperties, true, ownedCloseables);
                    context.wrapAndPut(AttachmentBlobStore.class, blobStore);
                }
                return JaJdbcStoreAutoConfiguration.create(context, storageProperties, clock, blobStore);
            }
            if (ClassUtil.loadClass(loader, LOCAL_BUNDLE_CLASS) != null) {
                return JaLocalStoreAutoConfiguration.registerBundle(
                        context, storageProperties, properties, clock, existingBlobStore, ownedCloseables);
            }
        }

        LOGGER.warn("Ja is using ephemeral InMemoryAgentStore; sessions and data will NOT survive "
                + "restart. Add ja-store-local or ja-store-jdbc for persistence.");
        return new InMemoryAgentStore(clock);
    }

    private static boolean isJdbcAvailable(ClassLoader loader) {
        return ClassUtil.loadClass(loader, JDBC_DATA_SOURCE_CLASS) != null
                && ClassUtil.loadClass(loader, JDBC_STORE_CLASS) != null
                && ClassUtil.loadClass(loader, JDBC_SCHEMA_CLASS) != null;
    }

    private static boolean isRedisAvailable(ClassLoader loader) {
        return ClassUtil.loadClass(loader, REDIS_LIVE_EVENT_CHANNEL_CLASS) != null
                && ClassUtil.loadClass(loader, REDIS_EXECUTION_ADMISSION_CLASS) != null
                && ClassUtil.loadClass(loader, JEDIS_POOL_CLASS) != null;
    }

    private static boolean hasDataSourceBean(AppContext context, ClassLoader loader) {
        Class<?> dataSourceType = ClassUtil.loadClass(loader, JDBC_DATA_SOURCE_CLASS);
        return dataSourceType != null && context.getBean(dataSourceType) != null;
    }

    /** Delegates to observability auto-configuration only when both optional classes are loadable. */
    private static void registerOptionalObservability(
            AppContext context, JaProperties properties) {
        ClassLoader loader = context.getClassLoader();
        if (ClassUtil.loadClass(loader, OBSERVABILITY_CLASS) == null
                || ClassUtil.loadClass(loader, METER_REGISTRY_CLASS) == null) {
            return;
        }
        JaObservabilityAutoConfiguration.registerIfApplicable(context, properties);
    }

    /** Delegates to OpenTelemetry trace bridge registration only when optional classes are loadable. */
    private static void registerOptionalTracing(
            AppContext context, JaProperties properties) {
        ClassLoader loader = context.getClassLoader();
        if (ClassUtil.loadClass(loader, OTEL_API_CLASS) == null
                || ClassUtil.loadClass(loader, OTEL_BRIDGE_CLASS) == null) {
            return;
        }
        JaTracingAutoConfiguration.registerIfApplicable(context, properties);
    }

    /** Builds one shared runtime from {@link RuntimeSettings} and all discovered Solon beans. */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static AgentRuntime buildRuntime(
            JaProperties properties,
            CredentialResolver credentialResolver,
            ProviderRegistry providerRegistry,
            AgentStore agentStore,
            LiveEventChannel liveEventChannel,
            JaToolBeanScanner toolScanner,
            AppContext context) {
        toolScanner.scan(context);
        RuntimeSettings settings = properties.toRuntimeSettings();
        JaContextProperties contextProperties = context.getBean(JaContextProperties.class);
        if (contextProperties != null && contextProperties.getContributorTimeout() != null) {
            settings = settings.toBuilder()
                    .contributorTimeout(contextProperties.getContributorTimeout())
                    .build();
        }
        ContextPolicy policy = settings.contextPolicy();
        ModelRef primaryModel = ModelRouteResolver.resolvePrimary(properties.getModel());
        OkHttpTransportOptions transportOptions = properties.getHttp().toTransportOptions();
        JaProperties.ApprovalProperties approval = properties.getApproval();
        JaProperties.SubrunProperties subrun = properties.getSubrun();
        JaProperties.AttachmentProperties attachments = properties.getAttachments();

        TokenEstimator estimator = context.getBean(TokenEstimator.class);
        if (estimator == null) {
            estimator = new DefaultTokenEstimator();
            context.wrapAndPut(TokenEstimator.class, estimator);
        }

        // Resolve the default summary provider lazily so custom strategy or generator beans avoid extra lookup.
        CompactionStrategy strategy = context.getBean(CompactionStrategy.class);
        if (strategy == null) {
            SummaryGenerator generator = context.getBean(SummaryGenerator.class);
            if (generator == null) {
                generator = defaultSummaryGenerator(properties, providerRegistry, primaryModel, policy);
                context.wrapAndPut(SummaryGenerator.class, generator);
            }
            strategy = new DefaultCompactionStrategy(estimator, generator);
            context.wrapAndPut(CompactionStrategy.class, strategy);
        }

        ApprovalPolicy approvalPolicy = context.getBean(ApprovalPolicy.class);
        if (approvalPolicy == null) {
            approvalPolicy = new ApprovalPolicy(
                    approval.getTimeout(),
                    DefaultApprovalArgumentProjector.strictDefault(),
                    approval.getPolicyRevision(),
                    Map.of(),
                    approval.getRequiredTools());
            context.wrapAndPut(ApprovalPolicy.class, approvalPolicy);
        }

        SubRunPolicy subRunPolicy = context.getBean(SubRunPolicy.class);
        if (subRunPolicy == null) {
            subRunPolicy = new SubRunPolicy(
                    subrun.getMaxDepth(),
                    subrun.getMaxConcurrentChildren(),
                    subrun.isInheritAttachments(),
                    subrun.getAllowedTools(), true);
            context.wrapAndPut(SubRunPolicy.class, subRunPolicy);
        }

        boolean autoRecovery = properties.getAutoRecovery() != null
                ? properties.getAutoRecovery()
                : JDBC_STORE_CLASS.equals(agentStore.getClass().getName());
        AgentRuntime.Builder builder = AgentRuntime.builder()
                .settings(settings)
                .model(primaryModel)
                .temperature(properties.getModel().getTemperature())
                .ttftTimeout(properties.getModel().getTtftTimeout())
                .transportOptions(transportOptions)
                .credentialResolver(credentialResolver)
                .providerRegistry(providerRegistry)
                .systemPrompt(nullToEmpty(properties.getSystemPrompt()))
                .steeringMode(properties.getSteeringMode())
                .followUpMode(properties.getFollowUpMode())
                .pendingQueuePolicy(properties.getPendingQueue().toPendingQueuePolicy())
                .costPolicy(properties.getBudget().getCostPolicy())
                .store(agentStore)
                .liveEventChannel(liveEventChannel)
                .tokenEstimator(estimator)
                .compaction(policy, strategy)
                .approvalPolicy(approvalPolicy)
                .subRunPolicy(subRunPolicy)
                .enableSubtaskTool(subrun.isEnableSubtaskTool())
                .autoRecovery(autoRecovery)
                .recoveryInterval(properties.getRecoveryInterval())
                .journalPollInterval(properties.getSse().getJournalPollInterval())
                .maxSubscriptionLifetime(properties.getSse().getMaxTimeout())
                .maxCachedSessions(properties.getMaxCachedSessions())
                .attachmentLimits(new AttachmentLimits(
                        attachments.getMaxFileBytes(),
                        attachments.getMaxRequestBytes(),
                        attachments.getMaxAttachmentsPerMessage(),
                        attachments.getMaxAttachmentsPerRequest(),
                        AttachmentLimits.defaults().allowedMimeTypes()));

        if (hasText(properties.getDefaultProfile())) {
            builder.defaultProfile(properties.getDefaultProfile());
        }
        orderedBeansOfType(context, RunProfile.class).forEach(builder::profile);
        orderedBeansOfType(context, AgentTool.class).forEach(builder::tool);
        toolScanner.tools().forEach(builder::tool);
        orderedBeansOfType(context, ContextContributor.class).forEach(builder::contextContributor);
        orderedBeansOfType(context, AgentMiddleware.class).forEach(builder::middleware);
        orderedBeansOfType(context, ToolGuardrail.class).forEach(builder::guardrail);
        configureContentGuardrails(context, properties, builder);
        orderedBeansOfType(context, AgentExtension.class).forEach(builder::extension);
        orderedBeansOfType(context, PromptSection.class).forEach(builder::promptSection);
        for (OutputContract contract : orderedBeansOfType(context, OutputContract.class)) {
            builder.outputContract(contract);
        }

        ExecutionAdmission executionAdmission = context.getBean(ExecutionAdmission.class);
        if (executionAdmission != null) {
            builder.executionAdmission(executionAdmission);
        }
        Clock clock = context.getBean(Clock.class);
        configureToolOutputOffload(context, properties, clock, builder);
        ToolSearchOptions toolSearchOptions = context.getBean(ToolSearchOptions.class);
        if (toolSearchOptions != null) {
            builder.toolSearch(toolSearchOptions);
        }
        TurnPlanner turnPlanner = context.getBean(TurnPlanner.class);
        if (turnPlanner != null) {
            builder.turnPlanner(turnPlanner);
        }
        ModelRouter modelRouter = context.getBean(ModelRouter.class);
        if (modelRouter != null) {
            builder.modelRouter(modelRouter);
        }
        CostEstimator costEstimator = context.getBean(CostEstimator.class);
        if (costEstimator != null) {
            builder.costEstimator(costEstimator);
        }
        ExecutionTraceBridge traceBridge = context.getBean(ExecutionTraceBridge.class);
        if (traceBridge != null) {
            builder.traceBridge(traceBridge);
        }
        OperationalMetrics operationalMetrics = context.getBean(OperationalMetrics.class);
        if (operationalMetrics != null) {
            bindOptionalResourceGauges(context, operationalMetrics);
            builder.operationalMetrics(operationalMetrics);
        }
        if (clock != null) {
            builder.clock(clock);
        }
        orderedCustomizers(context).forEach(customizer -> customizer.customize(builder));
        return builder.build();
    }

    /**
     * Registers opt-in built-in input/output guardrails followed by all custom guardrail beans,
     * preserving declaration order and bounded output-guard retry settings.
     */
    private static void configureContentGuardrails(
            AppContext context, JaProperties properties, AgentRuntime.Builder builder) {
        JaGuardrailProperties guardrail = properties.getGuardrail();
        builder.maxOutputGuardRetries(guardrail.getMaxOutputGuardRetries());
        if (guardrail.isEnabled()) {
            if (guardrail.isPromptInjectionEnabled()) {
                PromptInjectionGuardrail injectionGuardrail = PromptInjectionGuardrail.builder()
                        .mode(guardrail.getPromptInjectionMode())
                        .build();
                builder.inputGuardrail(injectionGuardrail);
            }
            if (guardrail.isPiiRedactionEnabled()) {
                PiiRedactionGuardrail piiGuardrail = PiiRedactionGuardrail.defaults();
                builder.inputGuardrail(piiGuardrail);
                builder.outputGuardrail(piiGuardrail);
            }
            if (guardrail.getMaxInputChars() != null) {
                builder.inputGuardrail(ContentLengthGuardrail.builder()
                        .maxChars(guardrail.getMaxInputChars())
                        .action(ContentLengthGuardrail.Action.REJECT)
                        .build());
            }
            if (guardrail.getMaxOutputChars() != null) {
                builder.outputGuardrail(ContentLengthGuardrail.builder()
                        .maxChars(guardrail.getMaxOutputChars())
                        .action(ContentLengthGuardrail.Action.REJECT)
                        .build());
            }
        }
        orderedBeansOfType(context, InputGuardrail.class).forEach(builder::inputGuardrail);
        orderedBeansOfType(context, OutputGuardrail.class).forEach(builder::outputGuardrail);
    }

    /**
     * Wires custom or auto-created {@link ToolOutputStore} and {@link ToolOutputProjector} beans,
     * preferring stateless {@link BlobToolOutputStore} when a persistent {@link AttachmentBlobStore}
     * is registered and otherwise activating bounded {@link InMemoryToolOutputStore}.
     */
    private static void configureToolOutputOffload(
            AppContext context,
            JaProperties properties,
            Clock clock,
            AgentRuntime.Builder builder) {
        JaToolOutputProperties.OffloadProperties offload =
                properties.getToolOutput().getOffload();
        ToolOutputStore toolOutputStore = context.getBean(ToolOutputStore.class);
        if (toolOutputStore == null && offload.isEnabled()) {
            AttachmentBlobStore blobStore = context.getBean(AttachmentBlobStore.class);
            if (blobStore != null && !(blobStore instanceof InMemoryAttachmentBlobStore)) {
                toolOutputStore = new BlobToolOutputStore(blobStore);
            } else {
                Clock storeClock = clock != null ? clock : Clock.systemUTC();
                toolOutputStore = new InMemoryToolOutputStore(
                        offload.getMaxEntries(), offload.getMaxTotalBytes(), storeClock);
            }
            context.wrapAndPut(ToolOutputStore.class, toolOutputStore);
        }
        if (toolOutputStore != null) {
            builder.toolOutputStore(toolOutputStore);
        }
        if (offload.isEnabled()) {
            builder.toolOutputOffloadEnabled(true);
        }
        ToolOutputProjector projector = context.getBean(ToolOutputProjector.class);
        if (projector != null) {
            builder.toolOutputProjector(projector);
        } else if (offload.isEnabled() && toolOutputStore != null) {
            builder.toolOutputProjector(new OffloadingToolOutputProjector(
                    toolOutputStore,
                    offload.getMaxBytes(),
                    offload.getMaxLines(),
                    offload.getPreviewLines(),
                    offload.getPreviewLines(),
                    offload.getPreviewBytes(),
                    offload.getPreviewBytes(),
                    new DefaultToolOutputProjector(offload.getMaxBytes(), offload.getMaxLines())));
        }
    }

    /** Returns distinct beans assignable to {@code type}, sorted by Solon {@link BeanWrap#index()}. */
    static <T> List<T> orderedBeansOfType(AppContext context, Class<T> type) {
        List<BeanWrap> wraps = new ArrayList<>(context.getWrapsOfType(type));
        wraps.sort(Comparator.comparingInt(BeanWrap::index));
        Map<Object, Boolean> seen = new IdentityHashMap<>();
        List<T> beans = new ArrayList<>();
        for (BeanWrap wrap : wraps) {
            Object instance = wrap.get();
            if (instance != null && type.isInstance(instance) && seen.put(instance, Boolean.TRUE) == null) {
                beans.add(type.cast(instance));
            }
        }
        return beans;
    }

    /** Returns distinct customizers sorted by {@link AgentRuntimeCustomizer#getOrder()}, then index. */
    private static List<AgentRuntimeCustomizer> orderedCustomizers(AppContext context) {
        List<BeanWrap> wraps = new ArrayList<>(context.getWrapsOfType(AgentRuntimeCustomizer.class));
        wraps.sort(Comparator.comparingInt(BeanWrap::index));
        Map<Object, Boolean> seen = new IdentityHashMap<>();
        record IndexedCustomizer(AgentRuntimeCustomizer customizer, int wrapIndex) {
        }
        List<IndexedCustomizer> items = new ArrayList<>();
        for (BeanWrap wrap : wraps) {
            Object instance = wrap.get();
            if (instance instanceof AgentRuntimeCustomizer customizer
                    && seen.put(customizer, Boolean.TRUE) == null) {
                items.add(new IndexedCustomizer(customizer, wrap.index()));
            }
        }
        items.sort(Comparator
                .comparingInt((IndexedCustomizer item) -> item.customizer().getOrder())
                .thenComparingInt(IndexedCustomizer::wrapIndex));
        return items.stream().map(IndexedCustomizer::customizer).toList();
    }

    /**
     * Builds the default summary generator from {@code summary.mode}, keeping mock routes offline
     * when {@link JaProperties.CompactionProperties.SummaryMode#AUTO} is selected.
     */
    private static SummaryGenerator defaultSummaryGenerator(
            JaProperties properties,
            ProviderRegistry providerRegistry,
            ModelRef primaryModel,
            ContextPolicy policy) {
        JaProperties.CompactionProperties.SummaryProperties summary =
                properties.getCompaction().getSummary();
        JaProperties.CompactionProperties.SummaryMode mode = summary.getMode();
        if (mode == null || mode == JaProperties.CompactionProperties.SummaryMode.DETERMINISTIC) {
            return SummaryGenerator.deterministic();
        }
        ModelRef summaryModel = ModelRouteResolver.resolveSummary(summary, primaryModel);
        if (mode == JaProperties.CompactionProperties.SummaryMode.AUTO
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

    /** Returns whether an optional configuration override carries non-whitespace text. */
    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    /** Normalizes a nullable prompt to the non-null value required by the core builder. */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /**
     * Binds live MCP session and Docker sandbox container counts when those optional extension
     * modules are loadable and registered in the Solon context.
     */
    private static void bindOptionalResourceGauges(AppContext context, OperationalMetrics metrics) {
        ClassLoader loader = context.getClassLoader();
        bindOptionalBeanGauge(
                context,
                loader,
                MCP_EXTENSION_CLASS,
                "activeSessionCount",
                metrics::bindActiveMcpSessions);
        bindOptionalBeanGauge(
                context,
                loader,
                DOCKER_SANDBOX_PROVIDER_CLASS,
                "activeContainerCount",
                metrics::bindActiveSandboxContainers);
    }

    /** Loads an optional bean class without hard linkage and binds its zero-arg count method. */
    private static void bindOptionalBeanGauge(
            AppContext context,
            ClassLoader loader,
            String className,
            String methodName,
            Consumer<IntSupplier> binder) {
        Class<?> type = ClassUtil.loadClass(loader, className);
        if (type == null) {
            return;
        }
        Collection<?> beans = orderedBeansOfType(context, type);
        if (beans.isEmpty()) {
            return;
        }
        List<MethodCountSource> sources = new ArrayList<>(beans.size());
        for (Object bean : beans) {
            try {
                Method method = bean.getClass().getMethod(methodName);
                sources.add(new MethodCountSource(bean, method));
            } catch (NoSuchMethodException | RuntimeException failure) {
                LOGGER.debug("Skipping {} gauge binding on {}", methodName, bean.getClass().getName(), failure);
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

    /** Pairs an optional resource bean with its cached zero-argument count accessor. */
    private record MethodCountSource(Object target, Method method) {
    }
}
