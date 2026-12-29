/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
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
import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardContext;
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
import io.github.kongweiguang.ja.agent.tool.DefaultToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.UserMessage;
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
import io.github.kongweiguang.ja.spring.properties.JaGuardrailProperties;
import io.github.kongweiguang.ja.spring.properties.JaProperties;
import io.github.kongweiguang.ja.spring.properties.JaStorageProperties;
import io.github.kongweiguang.ja.spring.properties.JaToolOutputProperties;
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
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.util.ClassUtils;

/**
 * Conditional Spring Boot composition root for the Ja 1.0 agent runtime.
 *
 * <p>Binds Spring properties once through {@link JaProperties#toRuntimeSettings()}, discovers
 * all optional framework-neutral SPI beans via {@link ObjectProvider}, and exposes the runtime's
 * shared {@link AgentEventWireCodec} and {@link EventDelivery} directly without duplicating core
 * streaming or serialization code.
 *
 * @author kongweiguang
 */
@AutoConfiguration
@ConditionalOnClass({AgentRuntime.class, ProviderRegistry.class})
@EnableConfigurationProperties({JaProperties.class, JaStorageProperties.class})
@ConditionalOnProperty(prefix = "ja.agent", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JaAutoConfiguration {
    private static final Logger LOGGER = LoggerFactory.getLogger(JaAutoConfiguration.class);
    private static final String MCP_EXTENSION_CLASS =
            "io.github.kongweiguang.ja.mcp.McpExtension";
    private static final String DOCKER_SANDBOX_PROVIDER_CLASS =
            "io.github.kongweiguang.ja.sandbox.docker.DockerSandboxProvider";
    private static final String JDBC_STORE_CLASS =
            "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore";
    private static final String JSONL_STORE_CLASS =
            "io.github.kongweiguang.ja.store.local.JsonlAgentStore";
    private static final String EPHEMERAL_BLOB_STORE_WARNING =
            "Ja is using ephemeral InMemoryAttachmentBlobStore; attachment binaries will NOT survive "
                    + "restart. Add ja-store-local or enable ja-blob-s3 for persistence.";
    private static final List<String> OBSOLETE_ROUTING_PROPERTIES = List.of(
            "ja.agent.model.endpoint",
            "ja.agent.compaction.summary.model-endpoint",
            "ja.agent.compaction.summary.modelEndpoint");

    /**
     * Creates the tool post-processor early enough to observe every application bean.
     *
     * <p>The static factory method avoids early instantiation of the enclosing auto-configuration.
     */
    @Bean
    @ConditionalOnMissingBean(JaToolBeanScanner.class)
    public static JaToolBeanScanner jaToolBeanScanner() {
        return new JaToolBeanScanner();
    }

    /**
     * Fails fast on removed Ja 0.x routing properties whenever {@code ja.agent.enabled=true},
     * including applications that register a custom {@link AgentRuntime} bean.
     */
    @Bean
    public InitializingBean obsoleteRoutingPropertyGuard(Environment environment) {
        return () -> rejectObsoleteRoutingProperties(environment);
    }

    /**
     * Creates a first-present-wins resolver binding any explicit {@code model.apiKey} strictly to
     * its resolved credential id so it never wildcard-matches unrelated providers.
     *
     * <p>Anonymous routes never bind inline keys onto {@link ModelRef#ANONYMOUS_CREDENTIAL_ID} and
     * validate contradictory auth combinations fail-fast via
     * {@link ModelRouteResolver#explicitCredentialId}.
     */
    @Bean
    @ConditionalOnMissingBean(CredentialResolver.class)
    public CredentialResolver credentialResolver(JaProperties properties) {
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
    @Bean
    @ConditionalOnMissingBean(RetryPolicy.class)
    public RetryPolicy retryPolicy(JaProperties properties) {
        JaProperties.RetryProperties retry = properties.getRetry();
        return RetryPolicy.exponential(
                retry.getMaxAttempts(), retry.getInitialDelay(), retry.getMaxDelay());
    }

    /** Creates the default owned transport tuned with {@code ja.agent.http.*}. */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(HttpTransport.class)
    public HttpTransport httpTransport(JaProperties properties) {
        return new OkHttpTransport(properties.getHttp().toTransportOptions());
    }

    /**
     * Creates built-in providers and appends all application providers in Spring order.
     *
     * <p>The registry resolves the newest matching provider, so an application provider can replace
     * a built-in protocol without modifying this class.
     */
    @Bean
    @ConditionalOnMissingBean(ProviderRegistry.class)
    public ProviderRegistry providerRegistry(
            HttpTransport transport,
            CredentialResolver credentialResolver,
            RetryPolicy retryPolicy,
            ObjectProvider<ModelProvider> modelProviders) {
        JsonCodec codec = new JacksonJsonCodec();
        ProviderRegistry registry = ProviderRegistry.createDefault(
                transport, codec, credentialResolver, retryPolicy);
        modelProviders.orderedStream().forEach(registry::register);
        return registry;
    }

    /**
     * Creates the fallback {@link AgentStore} when neither a host bean nor JDBC/local
     * auto-configuration supplied one.
     *
     * <p>Fails fast when {@code ja.storage.mode=jdbc/local} or legacy {@code store.type=jdbc/local}
     * is explicitly requested without the required optional module, keeps legacy {@code jsonl}
     * working, and logs an explicit warning before falling back to ephemeral
     * {@link InMemoryAgentStore}.
     */
    @Bean
    @ConditionalOnMissingBean(AgentStore.class)
    public AgentStore agentStore(
            JaProperties properties,
            JaStorageProperties storageProperties,
            ObjectProvider<Clock> clock,
            ResourceLoader resourceLoader) {
        Clock effectiveClock = clock.getIfAvailable(Clock::systemUTC);
        JaProperties.StoreProperties store = properties.getStore();
        JaProperties.StoreType legacyType = store.getType();
        if (legacyType == JaProperties.StoreType.JDBC
                || (legacyType == null && storageProperties.getMode() == JaStorageProperties.Mode.JDBC)) {
            throw new IllegalStateException(
                    "ja.storage.mode=jdbc / ja.agent.store.type=jdbc requires ja-store-jdbc and a "
                            + "javax.sql.DataSource bean (or a custom AgentStore bean)");
        }
        if (legacyType == JaProperties.StoreType.LOCAL
                || (legacyType == null && storageProperties.getMode() == JaStorageProperties.Mode.LOCAL)) {
            throw new IllegalStateException(
                    "ja.storage.mode=local / ja.agent.store.type=local requires ja-store-local on "
                            + "the classpath (or a custom AgentStore bean)");
        }
        if (legacyType == JaProperties.StoreType.JSONL) {
            ClassLoader loader = resourceLoader.getClassLoader() != null
                    ? resourceLoader.getClassLoader()
                    : ClassUtils.getDefaultClassLoader();
            if (!ClassUtils.isPresent(JSONL_STORE_CLASS, loader)) {
                throw new IllegalStateException(
                        "ja.agent.store.type=jsonl requires ja-store-local on the classpath "
                                + "(or a custom AgentStore bean)");
            }
            return JaLocalStoreAutoConfiguration.createJsonlStore(store.getDirectory(), effectiveClock);
        }
        LOGGER.warn("Ja is using ephemeral InMemoryAgentStore; sessions and data will NOT survive "
                + "restart. Add ja-store-local or ja-store-jdbc for persistence.");
        return new InMemoryAgentStore(effectiveClock);
    }

    /**
     * Defaults attachment binary storage to ephemeral in-memory payloads when neither a custom
     * bean, S3 ({@code ja-blob-s3}), nor local filesystem ({@code ja-store-local}) storage is
     * registered.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(AttachmentBlobStore.class)
    public AttachmentBlobStore attachmentBlobStore() {
        LOGGER.warn(EPHEMERAL_BLOB_STORE_WARNING);
        return new InMemoryAttachmentBlobStore();
    }

    /**
     * Builds one shared runtime from {@link RuntimeSettings} and all discovered Spring SPI beans.
     *
     * <p>Customizers run last so hosts can adjust policies before the runtime graph freezes.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(AgentRuntime.class)
    public AgentRuntime agentRuntime(
            JaProperties properties,
            CredentialResolver credentialResolver,
            ProviderRegistry providerRegistry,
            ObjectProvider<AgentStore> agentStore,
            ObjectProvider<LiveEventChannel> liveEventChannel,
            ObjectProvider<ExecutionAdmission> executionAdmission,
            ObjectProvider<RunProfile> profiles,
            ObjectProvider<ContextContributor> contextContributors,
            ObjectProvider<TurnPlanner> turnPlanner,
            ObjectProvider<ModelRouter> modelRouter,
            ObjectProvider<CostEstimator> costEstimator,
            ObjectProvider<ExecutionTraceBridge> traceBridge,
            ObjectProvider<OperationalMetrics> operationalMetrics,
            ObjectProvider<TokenEstimator> tokenEstimator,
            ObjectProvider<SummaryGenerator> summaryGenerator,
            ObjectProvider<CompactionStrategy> compactionStrategy,
            ObjectProvider<ApprovalPolicy> approvalPolicy,
            ObjectProvider<SubRunPolicy> subRunPolicy,
            ObjectProvider<AgentTool> agentTools,
            ObjectProvider<AgentMiddleware> middlewares,
            ObjectProvider<ToolGuardrail> guardrails,
            ObjectProvider<InputGuardrail> inputGuardrails,
            ObjectProvider<OutputGuardrail> outputGuardrails,
            ObjectProvider<ToolOutputStore> toolOutputStore,
            ObjectProvider<ToolOutputProjector> toolOutputProjector,
            ObjectProvider<AgentExtension> extensions,
            ObjectProvider<PromptSection> promptSections,
            ObjectProvider<OutputContract<?>> outputContracts,
            ObjectProvider<Clock> clock,
            ObjectProvider<AgentRuntimeCustomizer> customizers,
            JaToolBeanScanner toolScanner,
            ConfigurableApplicationContext applicationContext,
            Environment environment) {
        rejectObsoleteRoutingProperties(environment);
        toolScanner.scan(applicationContext);
        RuntimeSettings settings = properties.toRuntimeSettings();
        ModelRef primaryModel = ModelRouteResolver.resolvePrimary(properties.getModel());
        OkHttpTransportOptions transportOptions = properties.getHttp().toTransportOptions();
        TokenEstimator estimator = tokenEstimator.getIfAvailable(DefaultTokenEstimator::new);
        ContextPolicy policy = settings.contextPolicy();
        // Resolve the default summary provider lazily so custom strategy or generator beans avoid extra lookup.
        CompactionStrategy strategy = compactionStrategy.getIfAvailable(() -> {
            SummaryGenerator generator = summaryGenerator.getIfAvailable(
                    () -> defaultSummaryGenerator(properties, providerRegistry, primaryModel, policy));
            return new DefaultCompactionStrategy(estimator, generator);
        });
        JaProperties.AttachmentProperties attachments = properties.getAttachments();
        Clock effectiveClock = clock.getIfAvailable(Clock::systemUTC);
        AgentStore resolvedStore = agentStore.getIfAvailable(() -> new InMemoryAgentStore(effectiveClock));
        boolean autoRecovery = properties.getAutoRecovery() != null
                ? properties.getAutoRecovery()
                : JDBC_STORE_CLASS.equals(resolvedStore.getClass().getName());
        AgentRuntime.Builder builder = AgentRuntime.builder()
                .settings(settings)
                .model(primaryModel)
                .temperature(properties.getModel().getTemperature())
                .ttftTimeout(properties.getModel().getTtftTimeout())
                .transportOptions(transportOptions)
                .credentialResolver(credentialResolver)
                .providerRegistry(providerRegistry)
                .store(resolvedStore)
                .steeringMode(properties.getSteeringMode())
                .followUpMode(properties.getFollowUpMode())
                .pendingQueuePolicy(properties.getPendingQueue().toPendingQueuePolicy())
                .costPolicy(properties.getBudget().getCostPolicy())
                .tokenEstimator(estimator)
                .compaction(policy, strategy)
                .approvalPolicy(approvalPolicy.getIfAvailable(() -> defaultApprovalPolicy(properties)))
                .subRunPolicy(subRunPolicy.getIfAvailable(() -> defaultSubRunPolicy(properties)))
                .enableSubtaskTool(properties.getSubrun().isEnableSubtaskTool())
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

        liveEventChannel.ifAvailable(builder::liveEventChannel);
        executionAdmission.ifAvailable(builder::executionAdmission);
        turnPlanner.ifAvailable(builder::turnPlanner);
        modelRouter.ifAvailable(builder::modelRouter);
        costEstimator.ifAvailable(builder::costEstimator);
        traceBridge.ifAvailable(builder::traceBridge);
        OperationalMetrics resolvedMetrics = operationalMetrics.getIfAvailable();
        if (resolvedMetrics != null) {
            bindOptionalResourceGauges(applicationContext, resolvedMetrics);
            builder.operationalMetrics(resolvedMetrics);
        }
        profiles.orderedStream().forEach(builder::profile);
        if (hasText(properties.getDefaultProfile())) {
            builder.defaultProfile(properties.getDefaultProfile());
        }
        agentTools.orderedStream().forEach(builder::tool);
        toolScanner.tools().forEach(builder::tool);
        middlewares.orderedStream().forEach(builder::middleware);
        guardrails.orderedStream().forEach(builder::guardrail);
        inputGuardrails.orderedStream().forEach(builder::inputGuardrail);
        outputGuardrails.orderedStream().forEach(builder::outputGuardrail);
        builder.maxOutputGuardRetries(properties.getGuardrail().getMaxOutputGuardRetries());
        configureToolOutputOffload(properties, toolOutputStore, toolOutputProjector, builder);
        contextContributors.orderedStream().forEach(builder::contextContributor);
        extensions.orderedStream().forEach(builder::extension);
        promptSections.orderedStream().forEach(builder::promptSection);
        outputContracts.orderedStream().forEach(builder::outputContract);
        clock.ifAvailable(builder::clock);
        customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
        return builder.build();
    }

    /** Exposes the core runtime's shared redacted wire codec so controllers never re-implement it. */
    @Bean
    @ConditionalOnMissingBean(AgentEventWireCodec.class)
    public AgentEventWireCodec agentEventWireCodec(AgentRuntime runtime) {
        return runtime.wireCodec();
    }

    /** Exposes the core runtime's dual-cursor {@link EventDelivery} engine for web adapters. */
    @Bean
    @ConditionalOnMissingBean(EventDelivery.class)
    public EventDelivery eventDelivery(AgentRuntime runtime) {
        return runtime.eventDelivery();
    }

    /** Builds the default approval policy from bound properties using strict metadata projection. */
    private static ApprovalPolicy defaultApprovalPolicy(JaProperties properties) {
        JaProperties.ApprovalProperties approval = properties.getApproval();
        return new ApprovalPolicy(
                approval.getTimeout(),
                DefaultApprovalArgumentProjector.strictDefault(),
                approval.getPolicyRevision(),
                Map.of(),
                approval.getRequiredTools());
    }

    /** Builds the default sub-run policy from bound properties. */
    private static SubRunPolicy defaultSubRunPolicy(JaProperties properties) {
        JaProperties.SubrunProperties subrun = properties.getSubrun();
        return new SubRunPolicy(
                subrun.getMaxDepth(),
                subrun.getMaxConcurrentChildren(),
                subrun.isInheritAttachments(),
                subrun.getAllowedTools());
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

    /** Fails fast with migration guidance when a removed routing property is present. */
    private static void rejectObsoleteRoutingProperties(Environment environment) {
        for (String key : OBSOLETE_ROUTING_PROPERTIES) {
            if (containsExactProperty(environment, key)) {
                throw obsoleteRoutingProperty(key);
            }
        }
        for (String key : OBSOLETE_ROUTING_PROPERTIES) {
            if (environment.containsProperty(key)) {
                throw obsoleteRoutingProperty(key);
            }
        }
    }

    /** Checks exact stored property names so camelCase reports its own spelling before relaxed lookup. */
    private static boolean containsExactProperty(Environment environment, String key) {
        if (environment instanceof ConfigurableEnvironment configurable) {
            for (PropertySource<?> source : configurable.getPropertySources()) {
                if (source instanceof EnumerablePropertySource<?> enumerable) {
                    for (String name : enumerable.getPropertyNames()) {
                        if (key.equals(name)) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    /** Creates the migration error naming the obsolete key and its replacement. */
    private static IllegalArgumentException obsoleteRoutingProperty(String key) {
        String replacement = key.startsWith("ja.agent.compaction.summary.")
                ? "ja.agent.compaction.summary.model-base-url"
                : "ja.agent.model.base-url";
        return new IllegalArgumentException(
                "Property '" + key + "' was removed in Ja 1.0; use '"
                        + replacement + "' instead");
    }

    /** Returns whether an optional configuration override carries non-whitespace text. */
    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    /**
     * Binds live MCP session and Docker sandbox container counts when those optional extension
     * modules are present on the classpath and registered as Spring beans.
     */
    private static void bindOptionalResourceGauges(
            ConfigurableApplicationContext context, OperationalMetrics metrics) {
        ClassLoader loader = context.getClassLoader() != null
                ? context.getClassLoader()
                : ClassUtils.getDefaultClassLoader();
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
            ConfigurableApplicationContext context,
            ClassLoader loader,
            String className,
            String methodName,
            Consumer<IntSupplier> binder) {
        if (!ClassUtils.isPresent(className, loader)) {
            return;
        }
        try {
            Class<?> type = ClassUtils.forName(className, loader);
            Collection<?> beans = context.getBeansOfType(type).values();
            bindResourceGauge(beans, methodName, binder);
        } catch (ClassNotFoundException | LinkageError | RuntimeException failure) {
            LOGGER.debug("Skipping optional {} gauge discovery for {}", methodName, className, failure);
        }
    }

    /** Binds a summing {@link IntSupplier} across discovered beans exposing {@code methodName}. */
    private static void bindResourceGauge(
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

    /** Wires optional tool-output offloading store and projector while preserving custom overrides. */
    private static void configureToolOutputOffload(
            JaProperties properties,
            ObjectProvider<ToolOutputStore> toolOutputStoreProvider,
            ObjectProvider<ToolOutputProjector> toolOutputProjectorProvider,
            AgentRuntime.Builder builder) {
        JaToolOutputProperties.OffloadProperties offload = properties.getToolOutput().getOffload();
        ToolOutputStore resolvedStore = toolOutputStoreProvider.getIfAvailable();
        if (resolvedStore != null) {
            builder.toolOutputStore(resolvedStore);
        }
        ToolOutputProjector customProjector = toolOutputProjectorProvider.getIfAvailable();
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
                        new DefaultToolOutputProjector(offload.getMaxBytes(), offload.getMaxLines())));
            }
        } else if (customProjector != null) {
            builder.toolOutputProjector(customProjector);
        }
    }

    /**
     * Opt-in built-in content guardrail registration activated when
     * {@code ja.agent.guardrail.enabled=true}.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "ja.agent.guardrail", name = "enabled", havingValue = "true")
    static class BuiltInGuardrailConfiguration {
        /** Registers the default heuristic prompt-injection guardrail unless customized. */
        @Bean
        @ConditionalOnMissingBean(PromptInjectionGuardrail.class)
        @ConditionalOnProperty(
                prefix = "ja.agent.guardrail",
                name = "prompt-injection-enabled",
                havingValue = "true",
                matchIfMissing = true)
        PromptInjectionGuardrail jaPromptInjectionGuardrail(JaProperties properties) {
            return PromptInjectionGuardrail.builder()
                    .mode(properties.getGuardrail().getPromptInjectionMode())
                    .build();
        }

        /** Registers bidirectional credential and PII redaction once for both input and output chains. */
        @Bean
        @ConditionalOnMissingBean(PiiRedactionGuardrail.class)
        @ConditionalOnProperty(
                prefix = "ja.agent.guardrail",
                name = "pii-redaction-enabled",
                havingValue = "true",
                matchIfMissing = true)
        PiiRedactionGuardrail jaPiiRedactionGuardrail() {
            return PiiRedactionGuardrail.defaults();
        }

        /**
         * Registers an input-only length cap wrapper so distinct input and output character limits
         * never cross-register into the opposite guardrail chain.
         */
        @Bean
        @ConditionalOnMissingBean(name = "jaInputLengthGuardrail")
        @Conditional(MaxInputCharsCondition.class)
        InputGuardrail jaInputLengthGuardrail(JaProperties properties) {
            JaGuardrailProperties guardrail = properties.getGuardrail();
            ContentLengthGuardrail delegate = ContentLengthGuardrail.builder()
                    .maxChars(guardrail.getMaxInputChars())
                    .action(ContentLengthGuardrail.Action.REJECT)
                    .build();
            return new InputGuardrail() {
                @Override
                public ContentGuardDecision evaluate(InputGuardContext context, UserMessage input) {
                    return delegate.evaluate(context, input);
                }

                @Override
                public String name() {
                    return delegate.name();
                }
            };
        }

        /**
         * Registers an output-only length cap wrapper so distinct input and output character limits
         * never cross-register into the opposite guardrail chain.
         */
        @Bean
        @ConditionalOnMissingBean(name = "jaOutputLengthGuardrail")
        @Conditional(MaxOutputCharsCondition.class)
        OutputGuardrail jaOutputLengthGuardrail(JaProperties properties) {
            JaGuardrailProperties guardrail = properties.getGuardrail();
            ContentLengthGuardrail delegate = ContentLengthGuardrail.builder()
                    .maxChars(guardrail.getMaxOutputChars())
                    .action(ContentLengthGuardrail.Action.REJECT)
                    .build();
            return new OutputGuardrail() {
                @Override
                public ContentGuardDecision evaluate(
                        OutputGuardContext context, AssistantMessage output) {
                    return delegate.evaluate(context, output);
                }

                @Override
                public String name() {
                    return delegate.name();
                }
            };
        }
    }

    /**
     * Opt-in bounded in-memory {@link ToolOutputStore} activated when
     * {@code ja.agent.tool-output.offload.enabled=true}.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(
            prefix = "ja.agent.tool-output.offload",
            name = "enabled",
            havingValue = "true")
    static class ToolOutputOffloadConfiguration {
        /** Creates the default bounded in-memory store unless the host supplies one. */
        @Bean
        @ConditionalOnMissingBean(ToolOutputStore.class)
        ToolOutputStore jaToolOutputStore(
                JaProperties properties, ObjectProvider<Clock> clockProvider) {
            JaToolOutputProperties.OffloadProperties offload =
                    properties.getToolOutput().getOffload();
            return new InMemoryToolOutputStore(
                    offload.getMaxEntries(),
                    offload.getMaxTotalBytes(),
                    clockProvider.getIfAvailable(Clock::systemUTC));
        }
    }

    /** Matches when {@code ja.agent.guardrail.max-input-chars} is bound in any relaxed spelling. */
    static final class MaxInputCharsCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return Binder.get(context.getEnvironment())
                    .bind("ja.agent.guardrail.max-input-chars", Integer.class)
                    .isBound();
        }
    }

    /** Matches when {@code ja.agent.guardrail.max-output-chars} is bound in any relaxed spelling. */
    static final class MaxOutputCharsCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return Binder.get(context.getEnvironment())
                    .bind("ja.agent.guardrail.max-output-chars", Integer.class)
                    .isBound();
        }
    }
}
