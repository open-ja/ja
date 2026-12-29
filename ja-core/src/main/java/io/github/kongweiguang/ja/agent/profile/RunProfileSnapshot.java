/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.profile;

import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalConstraints;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Frozen, serializable effective profile captured at run admission so recovery and auditing
 * evaluate against the exact ceilings and identity active when the run started.
 *
 * <p>Only immutable value data is stored here; live providers, credentials, and executable tools
 * must never be attached to a snapshot. Explicit {@link AccessScope} fields are authoritative and
 * {@code allowedTools} / {@code mcpServerIds} are derived projections so a persisted deny-all
 * decision remains deny-all after a round trip.
 *
 * @author kongweiguang
 * @param profileId non-blank source profile identifier
 * @param version non-blank profile version marker for recovery compatibility checks
 * @param fingerprint non-blank deterministic content fingerprint of the frozen profile
 * @param sessionKey trusted tenant, user, and session identity bound to the run
 * @param defaultModel default model reference selected at admission
 * @param candidateModels immutable ordered list of allowed models, always containing {@code defaultModel}
 * @param allowedTools immutable tool projection derived from {@code toolScope}
 * @param mcpServerIds immutable MCP projection derived from {@code mcpServerScope}
 * @param budget frozen effective run budget
 * @param toolExecutionPolicy frozen tool execution timeout, concurrency, and replay policy
 * @param loopGuardPolicy frozen loop-guard policy
 * @param cachePolicy frozen prompt-caching policy
 * @param thinkingLevel frozen default reasoning effort
 * @param subRunPolicy frozen child-run policy
 * @param outputContractId optional effective output contract id; blank normalizes to null
 * @param maxTokens optional effective maximum output token override; must be positive when set
 * @param temperature optional effective sampling temperature override; must be finite and non-negative when set
 * @param toolScope authoritative non-null frozen tool scope
 * @param mcpServerScope authoritative non-null frozen MCP-server scope
 * @param contextPolicy optional frozen context policy; null inherits the runtime default
 * @param approvalConstraints frozen approval tightening constraints
 * @param maxTurns optional positive frozen turn ceiling
 * @param fingerprintVersion fingerprint encoding version, defaulting to {@code "v3"}
 */
public record RunProfileSnapshot(
        String profileId,
        String version,
        String fingerprint,
        SessionKey sessionKey,
        ModelRef defaultModel,
        List<ModelRef> candidateModels,
        Set<String> allowedTools,
        Set<String> mcpServerIds,
        RunBudget budget,
        ToolExecutionPolicy toolExecutionPolicy,
        LoopGuardPolicy loopGuardPolicy,
        PromptCachePolicy cachePolicy,
        ThinkingLevel thinkingLevel,
        SubRunPolicy subRunPolicy,
        String outputContractId,
        Integer maxTokens,
        Double temperature,
        AccessScope toolScope,
        AccessScope mcpServerScope,
        ContextPolicy contextPolicy,
        ApprovalConstraints approvalConstraints,
        Integer maxTurns,
        String fingerprintVersion) {
    /**
     * Validates frozen identity, sampling bounds, policy references, and derives allowlist
     * projections from the authoritative non-null {@link AccessScope} fields.
     *
     * <p>Null {@code fingerprintVersion} defaults to {@code "v3"}.
     */
    public RunProfileSnapshot {
        profileId = RunProfile.requireNonBlank(profileId, "profileId");
        version = RunProfile.requireNonBlank(version, "version");
        fingerprint = RunProfile.requireNonBlank(fingerprint, "fingerprint");
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(defaultModel, "defaultModel");
        candidateModels = RunProfile.normalizeCandidateModels(defaultModel, candidateModels);
        Objects.requireNonNull(toolScope, "toolScope");
        Objects.requireNonNull(mcpServerScope, "mcpServerScope");
        allowedTools = RunProfile.verifyOrProjectScope(allowedTools, toolScope, "allowedTools");
        mcpServerIds = RunProfile.verifyOrProjectScope(mcpServerIds, mcpServerScope, "mcpServerIds");
        Objects.requireNonNull(budget, "budget");
        Objects.requireNonNull(toolExecutionPolicy, "toolExecutionPolicy");
        Objects.requireNonNull(loopGuardPolicy, "loopGuardPolicy");
        Objects.requireNonNull(cachePolicy, "cachePolicy");
        Objects.requireNonNull(thinkingLevel, "thinkingLevel");
        Objects.requireNonNull(subRunPolicy, "subRunPolicy");
        outputContractId = RunProfile.normalizeOptional(outputContractId);
        if (maxTokens != null && maxTokens <= 0) {
            throw JaException.invalidArgument("maxTokens must be positive");
        }
        if (temperature != null && (!Double.isFinite(temperature) || temperature < 0.0)) {
            throw JaException.invalidArgument("temperature must be finite and non-negative");
        }
        approvalConstraints = approvalConstraints == null
                ? ApprovalConstraints.none()
                : approvalConstraints;
        maxTurns = RunProfile.requirePositiveMaxTurns(maxTurns);
        fingerprintVersion = fingerprintVersion == null
                ? "v3"
                : RunProfile.requireNonBlank(fingerprintVersion, "fingerprintVersion");
    }

    /** Freezes a {@link RunProfile} directly for admission without per-run sampling overrides. */
    public static RunProfileSnapshot fromProfile(
            RunProfile profile, String version, String fingerprint, SessionKey sessionKey) {
        return fromProfile(profile, version, fingerprint, sessionKey, null, null);
    }

    /** Freezes a {@link RunProfile} along with effective per-run sampling overrides. */
    public static RunProfileSnapshot fromProfile(
            RunProfile profile,
            String version,
            String fingerprint,
            SessionKey sessionKey,
            Integer maxTokens,
            Double temperature) {
        return fromProfile(
                profile, version, fingerprint, sessionKey, maxTokens, temperature, "v3");
    }

    /** Freezes a profile with an explicit fingerprint version for legacy fixtures and tests. */
    public static RunProfileSnapshot fromProfile(
            RunProfile profile,
            String version,
            String fingerprint,
            SessionKey sessionKey,
            String fingerprintVersion) {
        return fromProfile(
                profile, version, fingerprint, sessionKey, null, null, fingerprintVersion);
    }

    /**
     * Freezes all profile fields and sampling overrides with an explicit fingerprint version.
     * The explicit version is useful for decoding old fixtures; normal admission uses {@code v3}.
     */
    public static RunProfileSnapshot fromProfile(
            RunProfile profile,
            String version,
            String fingerprint,
            SessionKey sessionKey,
            Integer maxTokens,
            Double temperature,
            String fingerprintVersion) {
        Objects.requireNonNull(profile, "profile");
        return new RunProfileSnapshot(
                profile.id(),
                version,
                fingerprint,
                sessionKey,
                profile.defaultModel(),
                profile.candidateModels(),
                profile.allowedTools(),
                profile.mcpServerIds(),
                profile.defaultBudget(),
                profile.toolExecutionPolicy(),
                profile.loopGuardPolicy(),
                profile.cachePolicy(),
                profile.thinkingLevel(),
                profile.subRunPolicy(),
                profile.defaultOutputContractId(),
                maxTokens,
                temperature,
                profile.toolScope(),
                profile.mcpServerScope(),
                profile.contextPolicy(),
                profile.approvalConstraints(),
                profile.maxTurns(),
                fingerprintVersion);
    }

    /** Returns whether the given model reference is allowed by this frozen snapshot. */
    public boolean isModelAllowed(ModelRef model) {
        Objects.requireNonNull(model, "model");
        return candidateModels.contains(model);
    }

    /** Returns whether the named tool is permitted by the frozen explicit tool scope. */
    public boolean isToolAllowed(String toolName) {
        Objects.requireNonNull(toolName, "toolName");
        return toolScope.permits(toolName);
    }

    /**
     * Returns whether a tool name and authoritative origin satisfy both frozen scopes.
     * Non-MCP origins remain governed only by the tool scope.
     */
    public boolean permits(String toolName, ToolOrigin origin) {
        Objects.requireNonNull(toolName, "toolName");
        Objects.requireNonNull(origin, "origin");
        return isToolAllowed(toolName) && isOriginAllowed(mcpServerScope, origin);
    }

    /** Returns whether the given tool is permitted using its declared name and origin. */
    public boolean permits(AgentTool tool) {
        Objects.requireNonNull(tool, "tool");
        return permits(tool.definition().name(), tool.origin());
    }

    /** Shared origin-based MCP enforcement using explicit scope semantics. */
    static boolean isOriginAllowed(AccessScope mcpServerScope, ToolOrigin origin) {
        Objects.requireNonNull(mcpServerScope, "mcpServerScope");
        Objects.requireNonNull(origin, "origin");
        return switch (origin) {
            case ToolOrigin.Mcp mcp -> mcpServerScope.permits(mcp.serverId());
            case ToolOrigin.Local ignored -> true;
            case ToolOrigin.Extension ignored -> true;
        };
    }
}
