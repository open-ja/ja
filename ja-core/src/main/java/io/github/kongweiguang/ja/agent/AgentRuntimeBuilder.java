/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.DefaultCompactionStrategy;
import io.github.kongweiguang.ja.agent.context.DefaultTokenEstimator;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.context.TokenEstimator;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.extension.AgentExtension;
import io.github.kongweiguang.ja.agent.extension.ExtensionRegistry;
import io.github.kongweiguang.ja.agent.governance.CostEstimator;
import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.ToolGuardrail;
import io.github.kongweiguang.ja.agent.middleware.TurnPlanner;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.output.ToolFallbackStrategy;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileResolver;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.DefaultToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.internal.NetworkntJsonSchemaValidator;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.Credentials;
import io.github.kongweiguang.ja.ai.spi.ModelRouter;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Mutable composition builder base producing an immutable {@link AgentRuntime}.
 *
 * <p>Parameterized on the concrete builder subtype so {@link AgentRuntime.Builder} preserves fluent
 * source compatibility across all existing callers while keeping {@link AgentRuntime} focused as
 * a lean composition root. The constructor is package-private so external code cannot create
 * alternate subtypes.
 *
 * @param <B> concrete fluent builder subtype
 * @author kongweiguang
 */
public class AgentRuntimeBuilder<B extends AgentRuntimeBuilder<B>> {
    static final Duration DEFAULT_JOURNAL_POLL_INTERVAL = Duration.ofSeconds(1L);
    static final int DEFAULT_MAX_OUTPUT_GUARD_RETRIES = 2;
    static final int MAX_OUTPUT_GUARD_RETRIES_LIMIT = 5;

    RuntimeSettings settings;
    ModelRef model;
    ProviderRegistry providerRegistry;
    CredentialResolver credentialResolver = Credentials.fromEnvironment();
    boolean customCredentialResolver;
    String systemPrompt = "";
    final List<PromptSection> promptSections = new ArrayList<>();
    final Map<String, RunProfile> profiles = new LinkedHashMap<>();
    String defaultProfileId;
    RunProfileResolver profileResolver;
    ProfileCeiling profileCeiling = ProfileCeiling.unrestricted();
    final ToolCatalog tools = new ToolCatalog();
    final List<AgentMiddleware> middlewares = new ArrayList<>();
    final List<ToolGuardrail> guardrails = new ArrayList<>();
    final List<InputGuardrail> inputGuardrails = new ArrayList<>();
    final List<OutputGuardrail> outputGuardrails = new ArrayList<>();
    int maxOutputGuardRetries = DEFAULT_MAX_OUTPUT_GUARD_RETRIES;
    final List<ContextContributor> contextContributors = new ArrayList<>();
    Duration contributorTimeout;
    TurnPlanner turnPlanner;
    ModelRouter modelRouter;
    CostEstimator costEstimator;
    CostPolicy costPolicy = CostPolicy.TRACK_IF_AVAILABLE;
    OkHttpTransportOptions transportOptions = OkHttpTransportOptions.defaults();
    ExecutionTraceBridge traceBridge;
    OperationalMetrics operationalMetrics = OperationalMetrics.noop();
    final List<AgentExtension> extensions = new ArrayList<>();
    final Set<String> extensionIds = new HashSet<>();
    AgentStore store;
    LiveEventChannel liveEventChannel;
    EventDelivery eventDelivery;
    Long streamEpoch;
    Duration journalPollInterval = DEFAULT_JOURNAL_POLL_INTERVAL;
    Duration maxSubscriptionLifetime;
    Duration ttftTimeout;
    ContextBudget contextBudget = ContextBudget.defaults();
    ContextPolicy contextPolicy;
    TokenEstimator tokenEstimator = new DefaultTokenEstimator();
    Integer maxTokens;
    Double temperature;
    CompactionStrategy compactionStrategy = new DefaultCompactionStrategy();
    RunBudget defaultBudget = RunBudget.unlimited();
    ToolExecutionPolicy toolExecutionPolicy = ToolExecutionPolicy.defaults();
    LoopGuardPolicy loopGuardPolicy = LoopGuardPolicy.defaults();
    PromptCachePolicy promptCachePolicy = PromptCachePolicy.off();
    ExecutionAdmissionPolicy admissionPolicy = ExecutionAdmissionPolicy.defaults();
    ExecutionAdmission executionAdmission;
    PendingQueuePolicy pendingQueuePolicy = PendingQueuePolicy.defaults();
    QueueDrainMode steeringMode = QueueDrainMode.ONE_AT_A_TIME;
    QueueDrainMode followUpMode = QueueDrainMode.ONE_AT_A_TIME;
    int maxTurns = Integer.MAX_VALUE;
    ToolSearchOptions toolSearchOptions = ToolSearchOptions.disabled();
    ToolOutputProjector toolOutputProjector = new DefaultToolOutputProjector();
    boolean customToolOutputProjector;
    ToolOutputStore toolOutputStore;
    boolean toolOutputOffloadEnabled;
    ThinkingLevel thinkingLevel = ThinkingLevel.OFF;
    JsonSchemaValidator schemaValidator = new NetworkntJsonSchemaValidator();
    Duration shutdownTimeout = Duration.ofSeconds(5L);
    ApprovalPolicy approvalPolicy = ApprovalPolicy.defaults();
    Clock clock = Clock.systemUTC();
    AttachmentLimits attachmentLimits = AttachmentLimits.defaults();
    final Map<String, OutputContract<?>> outputContracts = new LinkedHashMap<>();
    SubRunPolicy subRunPolicy = SubRunPolicy.defaults();
    boolean enableAskUserTool = true;
    boolean enableSubtaskTool;
    boolean autoRecovery;
    Duration recoveryInterval = AgentRuntime.DEFAULT_RECOVERY_INTERVAL;
    int maxCachedSessions = AgentRuntime.DEFAULT_MAX_CACHED_SESSIONS;
    String instanceId;
    Duration executingClaimLease = Duration.ofMinutes(5L);

    /** Creates an empty builder with local deterministic defaults. */
    AgentRuntimeBuilder() {
    }

    /** Returns {@code this} typed as the concrete fluent builder subtype. */
    @SuppressWarnings("unchecked")
    private B self() {
        return (B) this;
    }

    /**
     * Applies a validated {@link RuntimeSettings} snapshot onto this builder.
     *
     * <p>Starters bind Spring or Solon properties into {@link RuntimeSettings} first, then call
     * this method once before applying explicit bean overrides.
     */
    public B settings(RuntimeSettings value) {
        settings = Objects.requireNonNull(value, "settings");
        if (value.systemPrompt() != null) {
            systemPrompt = value.systemPrompt();
        }
        thinkingLevel = value.thinkingLevel();
        maxTokens = value.maxTokens();
        temperature = value.temperature();
        transportOptions = value.httpOptions();
        maxTurns = value.maxTurns();
        contextBudget = value.contextBudget();
        contextPolicy = value.contextPolicy();
        defaultBudget = value.runBudget();
        toolExecutionPolicy = value.toolExecutionPolicy();
        loopGuardPolicy = value.loopGuardPolicy();
        promptCachePolicy = value.promptCachePolicy();
        admissionPolicy = value.admissionPolicy();
        shutdownTimeout = value.shutdownTimeout();
        executingClaimLease = value.executingClaimLease();
        maxSubscriptionLifetime = value.sseMaxTimeout();
        ttftTimeout = value.ttftTimeout();
        contributorTimeout = value.contributorTimeout();
        return self();
    }

    /** Registers a server-owned {@link RunProfile} by its unique identifier. */
    public B profile(RunProfile value) {
        Objects.requireNonNull(value, "profile");
        if (profiles.containsKey(value.id())) {
            throw JaException.invalidArgument("Duplicate profile id: " + value.id());
        }
        profiles.put(value.id(), value);
        return self();
    }

    /**
     * Sets the session-scoped dynamic profile resolver.
     *
     * <p>Dynamic resolution and static {@link #profile(RunProfile)} registrations are mutually
     * exclusive and are rejected together at {@link #build()} time. This prevents a revoked
     * dynamic profile from silently falling back to a static definition. A separate
     * {@link #model(ModelRef)} remains allowed for compaction summary defaults and other
     * runtime-level model uses; it does not create a static run profile in dynamic mode.
     */
    public B profileResolver(RunProfileResolver value) {
        profileResolver = Objects.requireNonNull(value, "profileResolver");
        return self();
    }

    /** Sets the runtime-wide upper bound applied to every static or dynamic run profile. */
    public B profileCeiling(ProfileCeiling value) {
        profileCeiling = Objects.requireNonNull(value, "profileCeiling");
        return self();
    }

    /** Selects which registered profile serves as the default for runs omitting {@code profileId}. */
    public B defaultProfile(String profileId) {
        if (profileId == null || profileId.isBlank()) {
            throw JaException.invalidArgument("defaultProfile cannot be blank");
        }
        defaultProfileId = profileId.strip();
        return self();
    }

    /** Sets the default model route. */
    public B model(ModelRef value) {
        model = Objects.requireNonNull(value, "model");
        return self();
    }

    /** Sets an explicit provider registry, bypassing default provider discovery. */
    public B providerRegistry(ProviderRegistry value) {
        providerRegistry = Objects.requireNonNull(value, "providerRegistry");
        return self();
    }

    /** Sets the credential resolution port used by default providers. */
    public B credentialResolver(CredentialResolver value) {
        credentialResolver = Objects.requireNonNull(value, "credentialResolver");
        customCredentialResolver = true;
        return self();
    }

    /** Sets the base system prompt without replacing extension prompt sections. */
    public B systemPrompt(String value) {
        systemPrompt = Objects.requireNonNull(value, "systemPrompt");
        return self();
    }

    /** Adds one named prompt section. */
    public B promptSection(String name, int order, String content) {
        return promptSection(new PromptSection(name, order, content));
    }

    /** Adds one named prompt section. */
    public B promptSection(PromptSection value) {
        promptSections.add(Objects.requireNonNull(value, "promptSection"));
        return self();
    }

    /** Registers one tool strategy while reserving the synthetic structured-output tool name. */
    public B tool(AgentTool value) {
        Objects.requireNonNull(value, "tool");
        rejectReservedToolName(value.definition().name());
        tools.register(value);
        return self();
    }

    /** Scans and registers all {@code @JaTool}-annotated methods on an object. */
    public B toolsFromObject(Object bean) {
        tools.registerObject(bean);
        return self();
    }

    /**
     * Registers a dynamic extension whose snapshot tools and prompt sections are managed
     * atomically by {@link ExtensionRegistry} rather than copied statically at build time.
     */
    public B extension(AgentExtension value) {
        Objects.requireNonNull(value, "extension");
        var snapshot = Objects.requireNonNull(value.snapshot(), "extension snapshot");
        String id = snapshot.extensionId();
        if (!extensionIds.add(id)) {
            throw JaException.invalidArgument("Duplicate extension id: " + id);
        }
        extensions.add(value);
        return self();
    }

    /** Adds one middleware to the stable order chain. */
    public B middleware(AgentMiddleware value) {
        middlewares.add(Objects.requireNonNull(value, "middleware"));
        return self();
    }

    /** Adds one preflight guardrail. */
    public B guardrail(ToolGuardrail value) {
        guardrails.add(Objects.requireNonNull(value, "guardrail"));
        return self();
    }

    /** Appends one input content guardrail evaluated before user content enters model context. */
    public B inputGuardrail(InputGuardrail value) {
        inputGuardrails.add(Objects.requireNonNull(value, "inputGuardrail"));
        return self();
    }

    /** Appends multiple input content guardrails in declaration order. */
    public B inputGuardrails(List<InputGuardrail> values) {
        Objects.requireNonNull(values, "inputGuardrails");
        for (InputGuardrail value : values) {
            inputGuardrail(value);
        }
        return self();
    }

    /** Appends one output content guardrail evaluated before assistant output commits. */
    public B outputGuardrail(OutputGuardrail value) {
        outputGuardrails.add(Objects.requireNonNull(value, "outputGuardrail"));
        return self();
    }

    /** Appends multiple output content guardrails in declaration order. */
    public B outputGuardrails(List<OutputGuardrail> values) {
        Objects.requireNonNull(values, "outputGuardrails");
        for (OutputGuardrail value : values) {
            outputGuardrail(value);
        }
        return self();
    }

    /**
     * Sets the bounded retry ceiling for {@link OutputGuardrail} {@code Retry} decisions.
     *
     * @param value retry limit in {@code [0, 5]}
     */
    public B maxOutputGuardRetries(int value) {
        if (value < 0 || value > MAX_OUTPUT_GUARD_RETRIES_LIMIT) {
            throw JaException.invalidArgument(
                    "maxOutputGuardRetries must be between 0 and " + MAX_OUTPUT_GUARD_RETRIES_LIMIT);
        }
        maxOutputGuardRetries = value;
        return self();
    }

    /** Registers a dynamic token-budgeted context contributor. */
    public B contextContributor(ContextContributor value) {
        contextContributors.add(Objects.requireNonNull(value, "contextContributor"));
        return self();
    }

    /**
     * Sets an optional positive timeout applied to each {@link ContextContributor} invocation
     * during turn planning ({@code null} retains the default five-second ceiling).
     */
    public B contributorTimeout(Duration value) {
        if (value != null && (value.isZero() || value.isNegative())) {
            throw JaException.invalidArgument("contributorTimeout must be positive");
        }
        contributorTimeout = value;
        return self();
    }

    /**
     * Configures deferred tool search options for on-demand discovery of deferred tools.
     *
     * <p>Defaults to {@link ToolSearchOptions#disabled()}. When enabled and at least one
     * authorized deferred tool is present on a turn, {@code tool_search} is exposed in the
     * stable eager prefix and discovered tools append in discovery order.
     */
    public B toolSearch(ToolSearchOptions value) {
        toolSearchOptions = Objects.requireNonNull(value, "toolSearchOptions");
        return self();
    }

    /** Sets the optional per-turn planning hook constrained by frozen run profiles. */
    public B turnPlanner(TurnPlanner value) {
        turnPlanner = Objects.requireNonNull(value, "turnPlanner");
        return self();
    }

    /** Sets the model router ordering candidate fallback models. */
    public B modelRouter(ModelRouter value) {
        modelRouter = Objects.requireNonNull(value, "modelRouter");
        return self();
    }

    /** Sets the cost estimator used for monetary budget accounting. */
    public B costEstimator(CostEstimator value) {
        costEstimator = Objects.requireNonNull(value, "costEstimator");
        return self();
    }

    /** Sets the explicit pricing-strictness policy applied to default run budgets. */
    public B costPolicy(CostPolicy value) {
        costPolicy = Objects.requireNonNull(value, "costPolicy");
        return self();
    }

    /** Sets HTTP transport options used when this runtime creates its default provider registry. */
    public B transportOptions(OkHttpTransportOptions value) {
        transportOptions = Objects.requireNonNull(value, "transportOptions");
        return self();
    }

    /** Sets the positive journal catch-up poll interval used by {@link EventDeliveryOptions}. */
    public B journalPollInterval(Duration value) {
        Objects.requireNonNull(value, "journalPollInterval");
        if (value.isZero() || value.isNegative()) {
            throw JaException.invalidArgument("journalPollInterval must be positive");
        }
        journalPollInterval = value;
        return self();
    }

    /** Sets the positive maximum SSE subscription lifetime used by {@link EventDeliveryOptions}. */
    public B maxSubscriptionLifetime(Duration value) {
        Objects.requireNonNull(value, "maxSubscriptionLifetime");
        if (value.isZero() || value.isNegative()) {
            throw JaException.invalidArgument("maxSubscriptionLifetime must be positive");
        }
        maxSubscriptionLifetime = value;
        return self();
    }

    /** Sets the memory bounds enforced on per-session steering and follow-up queues. */
    public B pendingQueuePolicy(PendingQueuePolicy value) {
        pendingQueuePolicy = Objects.requireNonNull(value, "pendingQueuePolicy");
        return self();
    }

    /** Sets the framework-neutral trace propagation bridge. */
    public B traceBridge(ExecutionTraceBridge value) {
        traceBridge = Objects.requireNonNull(value, "traceBridge");
        return self();
    }

    /** Sets the framework-neutral operational metrics SPI wired into live runtime gauges. */
    public B operationalMetrics(OperationalMetrics value) {
        operationalMetrics = Objects.requireNonNull(value, "operationalMetrics");
        return self();
    }

    /**
     * Sets the authoritative positive stream epoch shared across live event publishing,
     * {@link EventDelivery}, and embedding application SSE headers.
     */
    public B streamEpoch(long value) {
        if (value <= 0L) {
            throw JaException.invalidArgument("streamEpoch must be positive");
        }
        streamEpoch = value;
        return self();
    }

    /**
     * Sets an optional positive time-to-first-token (TTFT) ceiling enforced on effective
     * streamed model output (never reset by keepalives or headers).
     */
    public B ttftTimeout(Duration value) {
        if (value != null && (value.isZero() || value.isNegative())) {
            throw JaException.invalidArgument("ttftTimeout must be positive");
        }
        ttftTimeout = value;
        return self();
    }

    /** Sets the unified durable {@link AgentStore} implementing all five storage ports. */
    public B store(AgentStore value) {
        store = Objects.requireNonNull(value, "store");
        return self();
    }

    /** Sets the transient live event channel backing real-time streaming delivery. */
    public B liveEventChannel(LiveEventChannel value) {
        liveEventChannel = Objects.requireNonNull(value, "liveEventChannel");
        return self();
    }

    /**
     * Supplies an externally owned (borrowed) {@link EventDelivery} instance.
     *
     * <p>The runtime requires the borrowed delivery to share the exact same store instance for
     * both {@link EventDelivery#runStore()} and {@link EventDelivery#journal()}, inherits
     * {@link EventDelivery#liveEventChannel()} when unset (rejecting mismatches), binds active
     * SSE subscription metrics to it, inherits its {@link EventDelivery#streamEpoch()}, and
     * delegates monotonic per-run live sequence allocation to it without closing it during
     * {@link AgentRuntime#close()}.
     *
     * @param value non-null borrowed delivery engine
     * @return this builder
     */
    public B eventDelivery(EventDelivery value) {
        eventDelivery = Objects.requireNonNull(value, "eventDelivery");
        return self();
    }

    /** Sets the default cumulative run budget. */
    public B budget(RunBudget value) {
        defaultBudget = Objects.requireNonNull(value, "budget");
        return self();
    }

    /** Sets the default tool execution timeout, concurrency, and replay policy. */
    public B toolExecutionPolicy(ToolExecutionPolicy value) {
        toolExecutionPolicy = Objects.requireNonNull(value, "toolExecutionPolicy");
        return self();
    }

    /** Sets the default loop-detection policy. */
    public B loopGuardPolicy(LoopGuardPolicy value) {
        loopGuardPolicy = Objects.requireNonNull(value, "loopGuardPolicy");
        return self();
    }

    /** Sets the default provider-neutral prompt-cache policy. */
    public B promptCachePolicy(PromptCachePolicy value) {
        promptCachePolicy = Objects.requireNonNull(value, "promptCachePolicy");
        return self();
    }

    /** Sets the concurrency admission policy governing runs and tool invocations. */
    public B admissionPolicy(ExecutionAdmissionPolicy value) {
        admissionPolicy = Objects.requireNonNull(value, "admissionPolicy");
        return self();
    }

    /**
     * Supplies a custom {@link ExecutionAdmission} (for example a distributed Redis semaphore
     * adapter). When omitted, {@link AgentRuntime} instantiates the single-node
     * {@code LocalExecutionAdmission} using {@link #admissionPolicy(ExecutionAdmissionPolicy)}.
     */
    public B executionAdmission(ExecutionAdmission value) {
        executionAdmission = Objects.requireNonNull(value, "executionAdmission");
        return self();
    }

    /** Sets the explicit context policy and compaction strategy. */
    public B compaction(ContextPolicy policy, CompactionStrategy strategy) {
        contextPolicy = Objects.requireNonNull(policy, "contextPolicy");
        contextBudget = policy.budget();
        compactionStrategy = Objects.requireNonNull(strategy, "compactionStrategy");
        return self();
    }

    /** Sets the approval timeout, argument projection, and policy revision. */
    public B approvalPolicy(ApprovalPolicy policy) {
        approvalPolicy = Objects.requireNonNull(policy, "approvalPolicy");
        return self();
    }

    /** Sets the child-run depth, concurrency, inheritance, and tool allow-list policy. */
    public B subRunPolicy(SubRunPolicy policy) {
        subRunPolicy = Objects.requireNonNull(policy, "subRunPolicy");
        return self();
    }

    /** Registers one structured-output contract by its stable identity. */
    public B outputContract(OutputContract<?> contract) {
        Objects.requireNonNull(contract, "outputContract");
        OutputContract<?> existing = outputContracts.get(contract.id());
        if (existing != null) {
            if (!existing.fingerprint().equals(contract.fingerprint())) {
                throw JaException.invalidArgument(
                        "OutputContract '" + contract.id()
                                + "' is already registered with a different fingerprint");
            }
            return self();
        }
        outputContracts.put(contract.id(), contract);
        return self();
    }

    /** Enables the built-in delegation, result, wait, and cancel subtask tools when true. */
    public B enableSubtaskTool(boolean enabled) {
        enableSubtaskTool = enabled;
        return self();
    }

    /** Enables the built-in interactive {@code ask_user} tool (enabled by default). */
    public B enableAskUserTool(boolean enabled) {
        enableAskUserTool = enabled;
        return self();
    }

    /** Enables automatic periodic background recovery scanning on build. */
    public B autoRecovery(boolean enabled) {
        autoRecovery = enabled;
        return self();
    }

    /** Sets the positive sweep interval used by the background recovery scanner. */
    public B recoveryInterval(Duration value) {
        Objects.requireNonNull(value, "recoveryInterval");
        if (value.isZero() || value.isNegative()) {
            throw JaException.invalidArgument("recoveryInterval must be positive");
        }
        recoveryInterval = value;
        return self();
    }

    /** Sets the maximum number of idle session facades retained in memory. */
    public B maxCachedSessions(int value) {
        if (value <= 0) {
            throw JaException.invalidArgument("maxCachedSessions must be positive");
        }
        maxCachedSessions = value;
        return self();
    }

    /** Sets the finite shutdown deadline applied by runtime closure. */
    public B shutdownTimeout(Duration value) {
        Objects.requireNonNull(value, "shutdownTimeout");
        if (value.isNegative()) {
            throw JaException.invalidArgument("shutdownTimeout cannot be negative");
        }
        shutdownTimeout = value;
        return self();
    }

    /** Sets the positive lease duration for active execution claims. */
    public B executingClaimLease(Duration value) {
        Objects.requireNonNull(value, "executingClaimLease");
        if (value.isNegative() || value.isZero()) {
            throw JaException.invalidArgument("executingClaimLease must be positive");
        }
        executingClaimLease = value;
        return self();
    }

    /** Sets an explicit stable identity for this runtime instance. */
    public B instanceId(String value) {
        if (value != null && value.isBlank()) {
            throw JaException.invalidArgument("instanceId cannot be blank");
        }
        instanceId = value;
        return self();
    }

    /** Sets the server clock used for durable timestamps and leases. */
    public B clock(Clock value) {
        clock = Objects.requireNonNull(value, "clock");
        return self();
    }

    /** Sets the attachment byte and count budget enforced before model requests. */
    public B attachmentLimits(AttachmentLimits limits) {
        attachmentLimits = Objects.requireNonNull(limits, "attachmentLimits");
        return self();
    }

    /** Sets the token estimator used for context budgeting and compaction decisions. */
    public B tokenEstimator(TokenEstimator value) {
        tokenEstimator = Objects.requireNonNull(value, "tokenEstimator");
        return self();
    }

    /** Sets the replaceable JSON Schema validator port. */
    public B schemaValidator(JsonSchemaValidator value) {
        schemaValidator = Objects.requireNonNull(value, "schemaValidator");
        return self();
    }

    /** Sets the tool output projection strategy. */
    public B toolOutputProjector(ToolOutputProjector value) {
        toolOutputProjector = Objects.requireNonNull(value, "toolOutputProjector");
        customToolOutputProjector = true;
        return self();
    }

    /**
     * Configures a {@link ToolOutputStore} for offloading oversized tool outputs and automatically
     * registers {@code read_tool_output} in the base tool catalog.
     */
    public B toolOutputStore(ToolOutputStore value) {
        toolOutputStore = Objects.requireNonNull(value, "toolOutputStore");
        return self();
    }

    /**
     * Enables or disables automatic tool-output offloading. When enabled without an explicit
     * {@link #toolOutputStore(ToolOutputStore)}, an {@code InMemoryToolOutputStore} is created.
     */
    public B toolOutputOffloadEnabled(boolean enabled) {
        toolOutputOffloadEnabled = enabled;
        return self();
    }

    /** Sets the inner-loop steering drain policy. */
    public B steeringMode(QueueDrainMode value) {
        steeringMode = Objects.requireNonNull(value, "steeringMode");
        return self();
    }

    /** Sets the outer-loop follow-up drain policy. */
    public B followUpMode(QueueDrainMode value) {
        followUpMode = Objects.requireNonNull(value, "followUpMode");
        return self();
    }

    /** Sets an explicit fail-fast circuit-breaker turn cap. */
    public B maxTurns(int value) {
        if (value <= 0) {
            throw JaException.invalidArgument("maxTurns must be positive");
        }
        maxTurns = value;
        return self();
    }

    /** Sets an optional explicit model output token cap forwarded to providers. */
    public B maxTokens(Integer value) {
        if (value != null && value <= 0) {
            throw JaException.invalidArgument("maxTokens must be positive");
        }
        maxTokens = value;
        return self();
    }

    /** Sets an optional default sampling temperature override forwarded to providers. */
    public B temperature(Double value) {
        if (value != null && (!Double.isFinite(value) || value < 0.0)) {
            throw JaException.invalidArgument("temperature must be finite and non-negative");
        }
        temperature = value;
        return self();
    }

    /** Sets the default reasoning effort level. */
    public B thinkingLevel(ThinkingLevel value) {
        thinkingLevel = Objects.requireNonNull(value, "thinkingLevel");
        return self();
    }

    /** Validates required state, synthesizes the default profile when needed, and builds. */
    public AgentRuntime build() {
        for (AgentTool tool : tools.tools()) {
            rejectReservedToolName(tool.definition().name());
        }
        ProfileResolution resolution = resolveProfiles();
        return new AgentRuntime(this, resolution);
    }

    /**
     * Resolves static profiles or selects pure dynamic mode without synthesizing a profile.
     *
     * <p>Static and dynamic ownership are mutually exclusive. Dynamic mode may retain an
     * independent model for compaction, but it never requires one and never creates a static
     * fallback which could resurrect a revoked dynamic profile.
     */
    ProfileResolution resolveProfiles() {
        boolean dynamic = profileResolver != null;
        if (dynamic && !profiles.isEmpty()) {
            throw JaException.invalidArgument(
                    "Static profile(...) registrations cannot be combined with profileResolver(...); "
                            + "choose one profile owner so revocation cannot fall back to static profiles");
        }
        ModelRef resolvedModel = model;
        CredentialResolver resolvedCredentials = credentialResolver;
        Map<String, RunProfile> resolvedProfiles = new LinkedHashMap<>(profiles);
        if (resolvedModel == null
                && settings != null
                && (settings.model() != null || (!dynamic && resolvedProfiles.isEmpty()))) {
            ModelRouteResolver.PrimaryRouteSpec routeSpec = primaryRouteSpec(settings);
            resolvedModel = ModelRouteResolver.resolvePrimary(routeSpec);
            if (!customCredentialResolver && settings.apiKey() != null) {
                String apiKey = settings.apiKey();
                String boundCredentialId = ModelRouteResolver.explicitCredentialId(routeSpec);
                CredentialResolver fallback = credentialResolver;
                resolvedCredentials = id -> Objects.equals(boundCredentialId, id)
                        ? Optional.of(apiKey)
                        : fallback.resolve(id);
            }
        }
        if (dynamic) {
            String resolvedDefaultId = defaultProfileId == null
                    ? AgentRuntime.DEFAULT_PROFILE_ID
                    : defaultProfileId;
            return new ProfileResolution(
                    Map.of(), resolvedDefaultId, resolvedModel, resolvedCredentials);
        }

        String resolvedDefaultId = defaultProfileId;
        if (resolvedDefaultId != null) {
            RunProfile selected = resolvedProfiles.get(resolvedDefaultId);
            if (selected == null) {
                throw JaException.invalidArgument(
                        "Default profile '" + resolvedDefaultId + "' is not registered");
            }
            if (resolvedModel == null) {
                resolvedModel = selected.defaultModel();
            }
        } else if (resolvedProfiles.containsKey(AgentRuntime.DEFAULT_PROFILE_ID)) {
            resolvedDefaultId = AgentRuntime.DEFAULT_PROFILE_ID;
            if (resolvedModel == null) {
                resolvedModel = resolvedProfiles.get(AgentRuntime.DEFAULT_PROFILE_ID).defaultModel();
            }
        } else if (resolvedModel == null && !resolvedProfiles.isEmpty()) {
            RunProfile first = resolvedProfiles.values().iterator().next();
            resolvedDefaultId = first.id();
            resolvedModel = first.defaultModel();
        } else {
            if (resolvedModel == null) {
                throw JaException.invalidArgument("model or profile is required");
            }
            resolvedDefaultId = AgentRuntime.DEFAULT_PROFILE_ID;
            RunBudget effectiveDefaultBudget = defaultBudget.costPolicy() == CostPolicy.REQUIRE_PRICING
                    || costPolicy == CostPolicy.TRACK_IF_AVAILABLE
                    ? defaultBudget
                    : new RunBudget(
                            defaultBudget.maxModelCalls(),
                            defaultBudget.maxToolCalls(),
                            defaultBudget.maxInputTokens(),
                            defaultBudget.maxOutputTokens(),
                            defaultBudget.maxTotalTokens(),
                            defaultBudget.maxActiveDuration(),
                            defaultBudget.deadline(),
                            defaultBudget.maxCost(),
                            costPolicy);
            RunProfile defaultProfile = RunProfile.builder(AgentRuntime.DEFAULT_PROFILE_ID, resolvedModel)
                    .displayName("Default")
                    .systemPrompt(systemPrompt)
                    .promptSections(promptSections)
                    .defaultBudget(effectiveDefaultBudget)
                    .toolExecutionPolicy(toolExecutionPolicy)
                    .loopGuardPolicy(loopGuardPolicy)
                    .cachePolicy(promptCachePolicy)
                    .thinkingLevel(thinkingLevel)
                    .subRunPolicy(subRunPolicy)
                    .build();
            resolvedProfiles.put(AgentRuntime.DEFAULT_PROFILE_ID, defaultProfile);
        }
        return new ProfileResolution(
                Map.copyOf(resolvedProfiles),
                resolvedDefaultId,
                resolvedModel,
                resolvedCredentials);
    }

    /**
     * Builds the canonical {@link ModelRouteResolver.PrimaryRouteSpec} from
     * {@link RuntimeSettings} without retaining plaintext secrets inside the spec.
     */
    private static ModelRouteResolver.PrimaryRouteSpec primaryRouteSpec(RuntimeSettings value) {
        return new ModelRouteResolver.PrimaryRouteSpec(
                value.apiProtocol(),
                value.provider(),
                value.model(),
                value.baseUrl(),
                value.credentialId(),
                value.apiKey() != null,
                value.anonymous());
    }

    /** Rejects user tools colliding with the synthetic structured-output protocol tool. */
    private static void rejectReservedToolName(String name) {
        if (ToolFallbackStrategy.isSyntheticTool(name)) {
            throw JaException.invalidArgument(
                    "Tool name '" + name + "' is reserved for structured-output submission");
        }
    }

    /** Internal result of normalizing builder profiles, default model, and settings credentials. */
    record ProfileResolution(
            Map<String, RunProfile> profiles,
            String defaultProfileId,
            ModelRef defaultModel,
            CredentialResolver credentialResolver) {
    }
}
