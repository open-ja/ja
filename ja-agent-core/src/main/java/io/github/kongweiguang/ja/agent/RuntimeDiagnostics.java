/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.DefaultCompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ModelSummaryGenerator;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.extension.ExtensionRegistry;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RuntimeDescription;
import io.github.kongweiguang.ja.agent.profile.ValidationIssue;
import io.github.kongweiguang.ja.agent.profile.ValidationReport;
import io.github.kongweiguang.ja.agent.run.RuntimeState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.subrun.CancelSubtaskTool;
import io.github.kongweiguang.ja.agent.subrun.DelegateSubtaskTool;
import io.github.kongweiguang.ja.agent.subrun.GetSubtaskResultTool;
import io.github.kongweiguang.ja.agent.subrun.WaitSubtasksTool;
import io.github.kongweiguang.ja.agent.suspension.AskUserTool;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Redacted, read-only diagnostics and local configuration validation for {@link AgentRuntime}.
 *
 * <p>Never invokes remote or paid model endpoints; reports resolver outages, revoked dynamic
 * profiles, missing credentials, and catalog conflicts directly as structured validation issues.
 *
 * @author kongweiguang
 */
final class RuntimeDiagnostics {
    private static final Set<String> BUILTIN_TOOL_NAMES = Set.of(
            AskUserTool.TOOL_NAME,
            DelegateSubtaskTool.TOOL_NAME,
            GetSubtaskResultTool.TOOL_NAME,
            WaitSubtasksTool.TOOL_NAME,
            CancelSubtaskTool.TOOL_NAME);
    private static final Set<String> STORE_CAPABILITIES =
            Set.of("session", "execution", "suspension", "journal", "maintenance");

    private final String instanceId;
    private final ModelRef model;
    private final Map<String, RunProfile> profiles;
    private final String defaultProfileId;
    private final boolean pureDynamicProfiles;
    private final ProfileCeiling profileCeiling;
    private final ExtensionRegistry extensionRegistry;
    private final ToolCatalog baseTools;
    private final List<PromptSection> basePromptSections;
    private final CompactionStrategy compactionStrategy;
    private final ProviderRegistry providerRegistry;
    private final CredentialResolver credentialResolver;
    private final Map<String, OutputContract<?>> outputContracts;
    private final ExecutionAdmissionController admissionController;
    private final Duration shutdownTimeout;
    private final Supplier<RuntimeState> stateSupplier;
    private final IntSupplier activeSessionsSupplier;
    private final BiFunction<SessionKey, String, Optional<RunProfile>> profileLookup;

    /** Creates a diagnostics collaborator backed by immutable runtime registries and live gauges. */
    RuntimeDiagnostics(
            String instanceId,
            ModelRef model,
            Map<String, RunProfile> profiles,
            String defaultProfileId,
            boolean pureDynamicProfiles,
            ProfileCeiling profileCeiling,
            ExtensionRegistry extensionRegistry,
            ToolCatalog baseTools,
            List<PromptSection> basePromptSections,
            CompactionStrategy compactionStrategy,
            ProviderRegistry providerRegistry,
            CredentialResolver credentialResolver,
            Map<String, OutputContract<?>> outputContracts,
            ExecutionAdmissionController admissionController,
            Duration shutdownTimeout,
            Supplier<RuntimeState> stateSupplier,
            IntSupplier activeSessionsSupplier,
            BiFunction<SessionKey, String, Optional<RunProfile>> profileLookup) {
        this.instanceId = instanceId;
        this.model = model;
        this.profiles = profiles;
        this.defaultProfileId = defaultProfileId;
        this.pureDynamicProfiles = pureDynamicProfiles;
        this.profileCeiling = profileCeiling;
        this.extensionRegistry = extensionRegistry;
        this.baseTools = baseTools;
        this.basePromptSections = basePromptSections;
        this.compactionStrategy = compactionStrategy;
        this.providerRegistry = providerRegistry;
        this.credentialResolver = credentialResolver;
        this.outputContracts = outputContracts;
        this.admissionController = admissionController;
        this.shutdownTimeout = shutdownTimeout;
        this.stateSupplier = stateSupplier;
        this.activeSessionsSupplier = activeSessionsSupplier;
        this.profileLookup = profileLookup;
    }

    /**
     * Builds a redacted, read-only diagnostic snapshot of profiles, tools, extensions, store and
     * model capabilities, and active session/run counts without leaking credentials or prompts.
     */
    RuntimeDescription describe() {
        ExtensionRegistry.CatalogView view = extensionRegistry.currentView();
        List<RuntimeDescription.ProfileSummary> profileSummaries = profiles.values().stream()
                .map(profile -> new RuntimeDescription.ProfileSummary(
                        profile.id(),
                        profile.displayName(),
                        profile.defaultModel().provider(),
                        profile.defaultModel().model(),
                        profile.candidateModels().stream()
                                .map(ref -> ref.provider() + ":" + ref.model())
                                .toList(),
                        profile.allowedTools(),
                        profile.mcpServerIds(),
                        profile.defaultOutputContractId() != null))
                .toList();

        List<RuntimeDescription.ToolSummary> toolSummaries = new ArrayList<>();
        for (AgentTool tool : baseTools.tools()) {
            String name = tool.definition().name();
            String source = BUILTIN_TOOL_NAMES.contains(name) ? "builtin" : "local";
            toolSummaries.add(new RuntimeDescription.ToolSummary(
                    name,
                    tool.definition().description(),
                    source,
                    tool.flags().requiresApproval(),
                    tool.flags().readOnly()));
        }
        for (AgentTool tool : view.tools()) {
            String name = tool.definition().name();
            toolSummaries.add(new RuntimeDescription.ToolSummary(
                    name,
                    tool.definition().description(),
                    "extension",
                    tool.flags().requiresApproval(),
                    tool.flags().readOnly()));
        }

        Map<String, String> modelCapabilities = new LinkedHashMap<>();
        recordModelCapabilities(modelCapabilities, model);
        for (RunProfile profile : profiles.values()) {
            recordModelCapabilities(modelCapabilities, profile.defaultModel());
            for (ModelRef candidate : profile.candidateModels()) {
                recordModelCapabilities(modelCapabilities, candidate);
            }
        }

        return new RuntimeDescription(
                instanceId,
                AgentRuntime.VERSION,
                profileSummaries,
                toolSummaries,
                extensionRegistry.summaries(),
                STORE_CAPABILITIES,
                modelCapabilities,
                activeSessionsSupplier.getAsInt(),
                admissionController.activeGlobalRuns());
    }

    /**
     * Validates local runtime configuration, providers, profiles, tool catalogs, and contracts
     * without making any remote or paid model calls.
     */
    ValidationReport validate() {
        List<ValidationIssue> issues = new ArrayList<>();
        RuntimeState currentState = stateSupplier.get();
        if (currentState != RuntimeState.RUNNING) {
            issues.add(ValidationIssue.error(
                    "RUNTIME_NOT_RUNNING",
                    "runtime",
                    "Agent runtime state is " + currentState,
                    "Build a new AgentRuntime instance before starting runs"));
            return new ValidationReport(issues);
        }
        if (!pureDynamicProfiles && !profiles.containsKey(defaultProfileId)) {
            issues.add(ValidationIssue.error(
                    "DEFAULT_PROFILE_MISSING",
                    "defaultProfileId",
                    "Default profile '" + defaultProfileId + "' is not registered",
                    "Register the profile or update defaultProfile(...)"));
        }
        Set<String> availableTools = new HashSet<>();
        try {
            ToolCatalog merged = extensionRegistry.currentToolCatalog(baseTools);
            for (AgentTool tool : merged.tools()) {
                availableTools.add(tool.definition().name());
            }
        } catch (RuntimeException error) {
            issues.add(ValidationIssue.error(
                    "TOOL_CATALOG_INVALID",
                    "tools",
                    RuntimeLifecycleManager.safeMessage(error),
                    "Resolve duplicate or reserved tool names across base and extension catalogs"));
        }
        try {
            extensionRegistry.currentPromptSections(basePromptSections);
        } catch (RuntimeException error) {
            issues.add(ValidationIssue.error(
                    "PROMPT_SECTION_DUPLICATE",
                    "promptSections",
                    RuntimeLifecycleManager.safeMessage(error),
                    "Assign unique names to all base and extension prompt sections"));
        }
        for (RunProfile profile : profiles.values()) {
            validateProfile(profile, availableTools, issues);
        }
        if (compactionStrategy instanceof DefaultCompactionStrategy defaultCompaction
                && defaultCompaction.summaryGenerator() instanceof ModelSummaryGenerator modelSummary) {
            validateModelWithProvider(
                    modelSummary.model(),
                    modelSummary.provider(),
                    "compaction.summaryModel",
                    issues);
        }
        if (shutdownTimeout.isZero()) {
            issues.add(ValidationIssue.warning(
                    "SHUTDOWN_TIMEOUT_ZERO",
                    "shutdownTimeout",
                    "shutdownTimeout is zero; active sessions will be detached immediately on close",
                    "Configure a positive shutdownTimeout for graceful termination"));
        }
        return new ValidationReport(issues);
    }

    /** Returns a redacted summary for an active scoped profile, or empty when absent/revoked. */
    Optional<RuntimeDescription.ProfileSummary> describeProfile(
            SessionKey sessionKey, String profileId) {
        return profileLookup.apply(sessionKey, profileId).map(RuntimeDiagnostics::summarizeProfile);
    }

    /**
     * Validates one scoped dynamic or static profile without making remote model calls.
     *
     * <p>Resolver outages and revocation are reported as diagnostics rather than being converted
     * into an allow-all fallback. Model, tool, MCP-origin, provider, and contract checks all use
     * the same runtime registries as execution.
     */
    ValidationReport validateProfile(SessionKey sessionKey, String profileId) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        String effectiveId = profileId == null || profileId.isBlank()
                ? defaultProfileId
                : profileId;
        List<ValidationIssue> issues = new ArrayList<>();
        Optional<RunProfile> resolved;
        try {
            resolved = profileLookup.apply(sessionKey, effectiveId);
        } catch (RuntimeException error) {
            issues.add(ValidationIssue.error(
                    "PROFILE_RESOLVER_UNAVAILABLE",
                    "profileId",
                    "Profile resolver failed for '" + effectiveId + "': "
                            + RuntimeLifecycleManager.safeMessage(error),
                    "Restore the resolver or retry after its transient failure clears"));
            return new ValidationReport(issues);
        }
        if (resolved.isEmpty()) {
            issues.add(ValidationIssue.error(
                    "PROFILE_MISSING",
                    "profileId",
                    "Run profile '" + effectiveId + "' is absent or revoked",
                    "Register or activate the profile in the supplied session scope"));
            return new ValidationReport(issues);
        }

        RunProfile profile = resolved.get();
        String prefix = "profiles." + profile.id();
        for (int index = 0; index < profile.candidateModels().size(); index++) {
            ModelRef candidate = profile.candidateModels().get(index);
            String field = prefix + ".candidateModels[" + index + "]";
            if (!profileCeiling.permitsModel(candidate)) {
                issues.add(ValidationIssue.error(
                        "MODEL_NOT_ALLOWED",
                        field,
                        "Model '" + candidate.model() + "' is outside the runtime profile ceiling",
                        "Remove the model or widen the explicitly authorized ceiling"));
            }
            if (index == 0 || !candidate.equals(profile.defaultModel())) {
                validateModel(candidate, field, issues);
            }
        }
        if (!profile.toolScope().isSubsetOf(profileCeiling.toolScope())) {
            issues.add(ValidationIssue.error(
                    "TOOL_NOT_ALLOWED",
                    prefix + ".toolScope",
                    "Profile tool scope exceeds the runtime ceiling",
                    "Narrow the profile tool scope or update the ceiling explicitly"));
        }
        if (!profile.mcpServerScope().isSubsetOf(profileCeiling.mcpServerScope())) {
            issues.add(ValidationIssue.error(
                    "MCP_SERVER_NOT_ALLOWED",
                    prefix + ".mcpServerScope",
                    "Profile MCP server scope exceeds the runtime ceiling",
                    "Narrow the profile MCP scope or update the ceiling explicitly"));
        }
        if (profile.defaultOutputContractId() != null
                && !outputContracts.containsKey(profile.defaultOutputContractId())) {
            issues.add(ValidationIssue.error(
                    "OUTPUT_CONTRACT_NOT_FOUND",
                    prefix + ".defaultOutputContractId",
                    "Output contract '" + profile.defaultOutputContractId()
                            + "' is not registered",
                    "Register the contract via outputContract(...) or clear the default"));
        }

        try {
            ToolCatalog catalog = extensionRegistry.currentToolCatalog(baseTools);
            Set<String> available = new HashSet<>();
            for (AgentTool tool : catalog.tools()) {
                String name = tool.definition().name();
                available.add(name);
                if (profile.isToolAllowed(name) && !profile.permits(tool)) {
                    issues.add(ValidationIssue.error(
                            "TOOL_NOT_ALLOWED",
                            prefix + ".toolScope",
                            "Tool '" + name + "' has an origin denied by the profile MCP scope",
                            "Authorize the originating MCP server or remove the tool"));
                }
                if (profileCeiling.toolScope().permits(name)
                        && !profileCeiling.permits(name, tool.origin())) {
                    issues.add(ValidationIssue.error(
                            "MCP_SERVER_NOT_ALLOWED",
                            prefix + ".mcpServerScope",
                            "Tool '" + name + "' has an origin denied by the runtime ceiling",
                            "Authorize the originating MCP server in the ceiling"));
                }
            }
            for (String toolName : profile.allowedTools()) {
                if (!available.contains(toolName)) {
                    issues.add(ValidationIssue.error(
                            "TOOL_NOT_ALLOWED",
                            prefix + ".allowedTools",
                            "Allowed tool '" + toolName + "' is not registered",
                            "Register the tool or remove it from the profile scope"));
                }
            }
        } catch (RuntimeException error) {
            issues.add(ValidationIssue.error(
                    "TOOL_CATALOG_INVALID",
                    "tools",
                    RuntimeLifecycleManager.safeMessage(error),
                    "Resolve duplicate or reserved tool names across runtime catalogs"));
        }
        return new ValidationReport(issues);
    }

    /** Creates the same redacted profile summary for static and session-scoped diagnostics. */
    private static RuntimeDescription.ProfileSummary summarizeProfile(RunProfile profile) {
        return new RuntimeDescription.ProfileSummary(
                profile.id(),
                profile.displayName(),
                profile.defaultModel().provider(),
                profile.defaultModel().model(),
                profile.candidateModels().stream()
                        .map(ref -> ref.provider() + ":" + ref.model())
                        .toList(),
                profile.allowedTools(),
                profile.mcpServerIds(),
                profile.defaultOutputContractId() != null);
    }

    /** Validates one profile locally without invoking remote providers. */
    private void validateProfile(
            RunProfile profile,
            Set<String> availableTools,
            List<ValidationIssue> issues) {
        String prefix = "profiles." + profile.id();
        validateModel(profile.defaultModel(), prefix + ".defaultModel", issues);
        for (int index = 0; index < profile.candidateModels().size(); index++) {
            ModelRef candidate = profile.candidateModels().get(index);
            if (!candidate.equals(profile.defaultModel())) {
                validateModel(candidate, prefix + ".candidateModels[" + index + "]", issues);
            }
        }
        if (profile.defaultOutputContractId() != null
                && !outputContracts.containsKey(profile.defaultOutputContractId())) {
            issues.add(ValidationIssue.error(
                    "OUTPUT_CONTRACT_NOT_FOUND",
                    prefix + ".defaultOutputContractId",
                    "Output contract '" + profile.defaultOutputContractId() + "' is not registered",
                    "Register the contract via outputContract(...) or clear defaultOutputContractId"));
        }
        for (String toolName : profile.allowedTools()) {
            if (!availableTools.contains(toolName)) {
                issues.add(ValidationIssue.warning(
                        "UNKNOWN_ALLOWED_TOOL",
                        prefix + ".allowedTools",
                        "Allowed tool '" + toolName + "' is not currently registered",
                        "Register the tool or refresh the extension supplying it"));
            }
        }
    }

    /** Validates provider resolution and local credential availability for one model reference. */
    private void validateModel(ModelRef modelRef, String field, List<ValidationIssue> issues) {
        ModelProvider provider = null;
        try {
            provider = providerRegistry.resolve(modelRef);
        } catch (RuntimeException error) {
            issues.add(ValidationIssue.error(
                    "PROVIDER_NOT_FOUND",
                    field,
                    "No provider registered for api '" + modelRef.api() + "'",
                    "Register a matching ModelProvider in providerRegistry"));
        }
        validateModelWithProvider(modelRef, provider, field, issues);
    }

    /**
     * Validates local credential availability against a concrete {@link ModelProvider} without
     * re-querying {@link ProviderRegistry}, allowing standalone providers (such as
     * {@link ModelSummaryGenerator}) to report accurate credential requirements.
     */
    private void validateModelWithProvider(
            ModelRef modelRef,
            ModelProvider provider,
            String field,
            List<ValidationIssue> issues) {
        boolean requiresCredential = provider != null
                ? provider.requiresCredential(modelRef)
                : (!ModelApi.MOCK.equals(modelRef.api()) && !modelRef.isAnonymous());
        if (!requiresCredential) {
            return;
        }
        String credentialId = modelRef.credentialId();
        if (credentialId == null || credentialId.isBlank()) {
            issues.add(ValidationIssue.warning(
                    "CREDENTIAL_ID_MISSING",
                    field + ".credentialId",
                    "Credential id is missing for built-in authenticated route",
                    "Configure a credentialId or call withoutCredential() for keyless endpoints"));
            return;
        }
        Optional<Boolean> providerAvailability =
                provider != null ? provider.hasCredential(modelRef) : Optional.empty();
        boolean credentialAvailable;
        if (providerAvailability.isPresent()) {
            credentialAvailable = Boolean.TRUE.equals(providerAvailability.get());
        } else {
            Optional<String> secret = credentialResolver.resolve(credentialId);
            credentialAvailable = secret != null && secret.isPresent() && !secret.get().isBlank();
        }
        if (!credentialAvailable) {
            issues.add(ValidationIssue.warning(
                    "CREDENTIAL_MISSING",
                    field + ".credentialId",
                    "Credential '" + credentialId + "' is not resolved locally",
                    "Provide the credential via environment or CredentialResolver"));
        }
    }

    /** Records a redacted capability summary for one model route. */
    private static void recordModelCapabilities(Map<String, String> target, ModelRef modelRef) {
        if (modelRef == null) {
            return;
        }
        String key = formatModelRef(modelRef);
        if (target.containsKey(key)) {
            return;
        }
        ModelCapabilities caps = modelRef.capabilities();
        target.put(
                key,
                "tools=" + caps.tools()
                        + ",nativeJsonSchema=" + caps.nativeJsonSchema()
                        + ",nativeJsonSchemaWithTools=" + caps.nativeJsonSchemaWithTools()
                        + ",namedToolChoice=" + caps.namedToolChoice()
                        + ",modalities=" + caps.inputModalities());
    }

    /** Formats a model reference without endpoint secrets. */
    private static String formatModelRef(ModelRef modelRef) {
        return modelRef.provider() + ":" + modelRef.api() + ":" + modelRef.model();
    }
}
