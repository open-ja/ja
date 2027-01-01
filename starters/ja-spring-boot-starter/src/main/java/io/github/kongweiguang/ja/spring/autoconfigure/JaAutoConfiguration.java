/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.DefaultCompactionStrategy;
import io.github.kongweiguang.ja.agent.context.DefaultTokenEstimator;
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
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.HttpTransport;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.ModelRouter;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaContextProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaGuardrailProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.starter.common.autoconfigure.JaRuntimeWiringSupport;
import java.time.Clock;
import java.util.Collection;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.context.annotation.Import;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.core.type.MethodMetadata;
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
@Import({
    JaPropertiesBindings.Agent.class,
    JaPropertiesBindings.Storage.class,
    JaPropertiesBindings.Context.class
})
@ConditionalOnProperty(prefix = "ja.agent", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JaAutoConfiguration {
    private static final Logger LOGGER = LoggerFactory.getLogger(JaAutoConfiguration.class);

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
        return JaRuntimeWiringSupport.createCredentialResolver(properties.getModel());
    }

    /** Creates the configured bounded exponential backoff policy. */
    @Bean
    @ConditionalOnMissingBean(RetryPolicy.class)
    public RetryPolicy retryPolicy(JaProperties properties) {
        return JaRuntimeWiringSupport.createRetryPolicy(properties.getRetry());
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
        return JaRuntimeWiringSupport.createProviderRegistry(
                transport,
                credentialResolver,
                retryPolicy,
                modelProviders.orderedStream().toList());
    }

    /**
     * Creates the fallback {@link AgentStore} when neither a host bean nor JDBC/local
     * auto-configuration supplied one.
     *
     * <p>Fails fast when {@code ja.storage.mode=jdbc/local} is explicitly requested without the
     * required optional module, and logs an explicit warning before falling back to ephemeral
     * {@link InMemoryAgentStore}.
     */
    @Bean
    @ConditionalOnMissingBean(AgentStore.class)
    public AgentStore agentStore(
            JaStorageProperties storageProperties,
            ObjectProvider<Clock> clock) {
        Clock effectiveClock = clock.getIfAvailable(Clock::systemUTC);
        if (storageProperties.getMode() == JaStorageProperties.Mode.JDBC) {
            throw new IllegalStateException(
                    "ja.storage.mode=jdbc requires ja-store-jdbc and a "
                            + "javax.sql.DataSource bean (or a custom AgentStore bean)");
        }
        if (storageProperties.getMode() == JaStorageProperties.Mode.LOCAL) {
            throw new IllegalStateException(
                    "ja.storage.mode=local requires ja-store-local on "
                            + "the classpath (or a custom AgentStore bean)");
        }
        LOGGER.warn(JaRuntimeWiringSupport.EPHEMERAL_AGENT_STORE_WARNING);
        return new InMemoryAgentStore(effectiveClock);
    }

    /**
     * Defaults attachment binary storage to ephemeral in-memory payloads when neither a custom
     * bean, local filesystem ({@code ja-store-local}), nor inline JDBC attachment storage is
     * active.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(AttachmentBlobStore.class)
    @Conditional(NoJdbcAgentStoreCondition.class)
    public AttachmentBlobStore attachmentBlobStore() {
        LOGGER.warn(JaRuntimeWiringSupport.EPHEMERAL_BLOB_STORE_WARNING);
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
            ObjectProvider<ToolSearchOptions> toolSearchOptions,
            ObjectProvider<JaContextProperties> contextProperties,
            ObjectProvider<AgentExtension> extensions,
            ObjectProvider<PromptSection> promptSections,
            ObjectProvider<OutputContract<?>> outputContracts,
            ObjectProvider<Clock> clock,
            ObjectProvider<AgentRuntimeCustomizer> customizers,
            JaToolBeanScanner toolScanner,
            ConfigurableApplicationContext applicationContext) {
        LiveEventChannel resolvedLiveChannel = liveEventChannel.getIfAvailable();
        ExecutionAdmission resolvedAdmission = executionAdmission.getIfAvailable();
        ClassLoader loader = applicationContext.getClassLoader() != null
                ? applicationContext.getClassLoader()
                : ClassUtils.getDefaultClassLoader();
        JaRuntimeWiringSupport.validateRedisAvailability(
                properties.getRedis(), resolvedLiveChannel, resolvedAdmission, loader);
        toolScanner.scan(applicationContext);
        RuntimeSettings settings = JaRuntimeWiringSupport.applyContextTimeout(
                properties.toRuntimeSettings(), contextProperties.getIfAvailable());
        ModelRef primaryModel = ModelRouteResolver.resolvePrimary(properties.getModel());
        OkHttpTransportOptions transportOptions = properties.getHttp().toTransportOptions();
        TokenEstimator estimator = tokenEstimator.getIfAvailable(DefaultTokenEstimator::new);
        ContextPolicy policy = settings.contextPolicy();
        // Resolve the default summary provider lazily so custom strategy or generator beans avoid extra lookup.
        CompactionStrategy strategy = compactionStrategy.getIfAvailable(() -> {
            SummaryGenerator generator = summaryGenerator.getIfAvailable(
                    () -> JaRuntimeWiringSupport.defaultSummaryGenerator(
                            properties.getCompaction(), providerRegistry, primaryModel, policy));
            return new DefaultCompactionStrategy(estimator, generator);
        });
        Clock effectiveClock = clock.getIfAvailable(Clock::systemUTC);
        AgentStore resolvedStore = agentStore.getIfAvailable(() -> new InMemoryAgentStore(effectiveClock));
        boolean autoRecovery =
                JaRuntimeWiringSupport.resolveAutoRecovery(properties.getAutoRecovery(), resolvedStore);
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
                .approvalPolicy(approvalPolicy.getIfAvailable(
                        () -> JaRuntimeWiringSupport.defaultApprovalPolicy(properties.getApproval())))
                .subRunPolicy(subRunPolicy.getIfAvailable(
                        () -> JaRuntimeWiringSupport.defaultSubRunPolicy(properties.getSubrun())))
                .enableSubtaskTool(properties.getSubrun().isEnableSubtaskTool())
                .autoRecovery(autoRecovery)
                .recoveryInterval(properties.getRecoveryInterval())
                .journalPollInterval(properties.getSse().getJournalPollInterval())
                .maxSubscriptionLifetime(properties.getSse().getMaxTimeout())
                .maxCachedSessions(properties.getMaxCachedSessions())
                .attachmentLimits(JaRuntimeWiringSupport.attachmentLimits(properties.getAttachments()));

        if (resolvedLiveChannel != null) {
            builder.liveEventChannel(resolvedLiveChannel);
        }
        if (resolvedAdmission != null) {
            builder.executionAdmission(resolvedAdmission);
        }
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
        if (JaRuntimeWiringSupport.hasText(properties.getDefaultProfile())) {
            builder.defaultProfile(properties.getDefaultProfile());
        }
        agentTools.orderedStream().forEach(builder::tool);
        toolScanner.tools().forEach(builder::tool);
        middlewares.orderedStream().forEach(builder::middleware);
        guardrails.orderedStream().forEach(builder::guardrail);
        inputGuardrails.orderedStream().forEach(builder::inputGuardrail);
        outputGuardrails.orderedStream().forEach(builder::outputGuardrail);
        builder.maxOutputGuardRetries(properties.getGuardrail().getMaxOutputGuardRetries());
        JaRuntimeWiringSupport.configureToolOutputOffload(
                properties.getToolOutput().getOffload(),
                toolOutputStore.getIfAvailable(),
                toolOutputProjector.getIfAvailable(),
                builder);
        toolSearchOptions.ifAvailable(builder::toolSearch);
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

    /**
     * Drains in-flight agent runs before Spring destroys SSE bridges, stores, or DataSources.
     */
    @Bean
    @ConditionalOnMissingBean(JaRuntimeDrainLifecycle.class)
    public JaRuntimeDrainLifecycle jaRuntimeDrainLifecycle(AgentRuntime runtime) {
        return new JaRuntimeDrainLifecycle(runtime, java.time.Duration.ofSeconds(10L));
    }

    /**
     * High-phase {@link org.springframework.context.SmartLifecycle} calling
     * {@link AgentRuntime#drain(java.time.Duration)} before downstream bean destruction.
     */
    public static final class JaRuntimeDrainLifecycle
            implements org.springframework.context.SmartLifecycle {
        private final AgentRuntime runtime;
        private final java.time.Duration drainTimeout;
        private final java.util.concurrent.atomic.AtomicBoolean running =
                new java.util.concurrent.atomic.AtomicBoolean();

        public JaRuntimeDrainLifecycle(AgentRuntime runtime, java.time.Duration drainTimeout) {
            this.runtime = runtime;
            this.drainTimeout = drainTimeout;
        }

        @Override
        public void start() {
            running.set(true);
        }

        @Override
        public void stop() {
            if (running.compareAndSet(true, false)) {
                try {
                    runtime.drain(drainTimeout);
                } catch (RuntimeException error) {
                    LOGGER.warn("Failed to drain Ja AgentRuntime during Spring shutdown", error);
                }
            }
        }

        @Override
        public boolean isRunning() {
            return running.get();
        }

        @Override
        public int getPhase() {
            return Integer.MAX_VALUE - 100;
        }
    }

    /**
     * Binds live MCP session, SSE subscription, and sandbox container counts when those optional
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
                JaRuntimeWiringSupport.MCP_EXTENSION_CLASS,
                "activeSessionCount",
                metrics::bindActiveMcpSessions);
        bindOptionalBeanGauge(
                context,
                loader,
                JaRuntimeWiringSupport.SPRING_SSE_BRIDGE_CLASS,
                "activeConnectionCount",
                metrics::bindActiveSseSubscriptions);
        bindOptionalSandboxGauge(context, loader, metrics);
    }

    /** Combines live counts from Docker and managed (e.g. K8s) sandbox providers into one gauge. */
    private static void bindOptionalSandboxGauge(
            ConfigurableApplicationContext context,
            ClassLoader loader,
            OperationalMetrics metrics) {
        if (ClassUtils.isPresent(JaRuntimeWiringSupport.DOCKER_SANDBOX_PROVIDER_CLASS, loader)) {
            bindOptionalBeanGauge(
                    context,
                    loader,
                    JaRuntimeWiringSupport.DOCKER_SANDBOX_PROVIDER_CLASS,
                    "activeContainerCount",
                    metrics::bindActiveSandboxContainers);
        }
        if (ClassUtils.isPresent(JaRuntimeWiringSupport.MANAGED_SANDBOX_PROVIDER_CLASS, loader)) {
            try {
                Class<?> managedType = ClassUtils.forName(
                        JaRuntimeWiringSupport.MANAGED_SANDBOX_PROVIDER_CLASS, loader);
                Collection<?> managedBeans = context.getBeansOfType(managedType).values();
                if (!managedBeans.isEmpty()) {
                    JaRuntimeWiringSupport.bindResourceGauge(
                            managedBeans, "activeSandboxCount", metrics::bindActiveSandboxContainers);
                }
            } catch (ClassNotFoundException | LinkageError | RuntimeException failure) {
                LOGGER.debug("Skipping optional managed sandbox gauge discovery", failure);
            }
        }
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
            JaRuntimeWiringSupport.bindResourceGauge(beans, methodName, binder);
        } catch (ClassNotFoundException | LinkageError | RuntimeException failure) {
            LOGGER.debug("Skipping optional {} gauge discovery for {}", methodName, className, failure);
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
     * Opt-in {@link ToolOutputStore} activated when {@code ja.agent.tool-output.offload.enabled=true}.
     *
     * <p>Prefers stateless {@link BlobToolOutputStore} when a persistent {@link AttachmentBlobStore}
     * is registered so offloaded outputs survive restarts and share across nodes; otherwise falls
     * back to bounded {@link InMemoryToolOutputStore}.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(
            prefix = "ja.agent.tool-output.offload",
            name = "enabled",
            havingValue = "true")
    static class ToolOutputOffloadConfiguration {
        /** Creates a blob-backed or bounded in-memory store unless the host supplies one. */
        @Bean
        @ConditionalOnMissingBean(ToolOutputStore.class)
        ToolOutputStore jaToolOutputStore(
                JaProperties properties,
                ObjectProvider<AttachmentBlobStore> blobStoreProvider,
                ObjectProvider<Clock> clockProvider) {
            return JaRuntimeWiringSupport.createDefaultToolOutputStore(
                    properties.getToolOutput().getOffload(),
                    blobStoreProvider.getIfAvailable(),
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

    /**
     * Skips registering an unused {@link InMemoryAttachmentBlobStore} (and emitting its
     * restart-loss warning) when {@code JaJdbcStoreAutoConfiguration} registered
     * {@code jdbcAgentStore} or the host supplied a custom {@code JdbcAgentStore} bean, both of
     * which store attachments inline unless a custom blob store bean is supplied.
     *
     * <p>Matches strictly by bean definition metadata string and guarded class lookup so
     * {@code JaAutoConfiguration} never links against {@code ja-store-jdbc} when optional JDBC
     * classes are absent.
     *
     * @author kongweiguang
     */
    static final class NoJdbcAgentStoreCondition implements ConfigurationCondition {
        private static final String JDBC_AUTO_CONFIG =
                "io.github.kongweiguang.ja.spring.autoconfigure.JaJdbcStoreAutoConfiguration";

        @Override
        public ConfigurationPhase getConfigurationPhase() {
            return ConfigurationPhase.REGISTER_BEAN;
        }

        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            ConfigurableListableBeanFactory beanFactory = context.getBeanFactory();
            if (beanFactory == null) {
                return true;
            }
            if (beanFactory.containsBeanDefinition("jdbcAgentStore")) {
                BeanDefinition definition = beanFactory.getBeanDefinition("jdbcAgentStore");
                if (JDBC_AUTO_CONFIG.equals(definition.getFactoryBeanName())) {
                    return false;
                }
                if (definition.getSource() instanceof MethodMetadata method
                        && JDBC_AUTO_CONFIG.equals(method.getDeclaringClassName())) {
                    return false;
                }
            }
            ClassLoader loader = context.getClassLoader();
            if (ClassUtils.isPresent(JaRuntimeWiringSupport.JDBC_STORE_CLASS, loader)) {
                try {
                    Class<?> jdbcStoreClass =
                            ClassUtils.forName(JaRuntimeWiringSupport.JDBC_STORE_CLASS, loader);
                    if (beanFactory.getBeanNamesForType(jdbcStoreClass, true, false).length > 0) {
                        return false;
                    }
                } catch (ClassNotFoundException | LinkageError ignored) {
                    // Optional JDBC store cannot be linked; leave default blob store eligible.
                }
            }
            return true;
        }
    }
}
