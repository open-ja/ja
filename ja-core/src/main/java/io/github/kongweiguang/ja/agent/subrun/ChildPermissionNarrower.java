/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.subrun;

import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.AccessScope;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.suspension.ApprovalConstraints;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Computes monotonically narrowed v3 {@link RunProfileSnapshot}s for child runs by intersecting
 * parent profile, requested child profile, {@link SubRunPolicy}, and runtime {@link ProfileCeiling}.
 *
 * <p>Explicit {@link AccessScope#none()} never falls back to legacy allow-all projections, and
 * legacy inherited parents are upgraded only when the pinned definition can be verified.
 *
 * @author kongweiguang
 */
final class ChildPermissionNarrower {
    private ChildPermissionNarrower() {
    }

    /** Resolves an optional explicit profile id through the runtime adapter. */
    static RunProfile resolveTargetProfile(
            DefaultSubRunExecutor.SubRunRuntimeAdapter adapter, SessionKey parentKey, String profileId) {
        if (profileId == null) {
            return null;
        }
        return adapter.resolveProfile(parentKey, profileId)
                .orElseThrow(() -> JaException.invalidArgument(
                        "Unknown sub-run profile: " + profileId));
    }

    /**
     * Builds a v3 child snapshot by intersecting every authorization layer, including explicit
     * deny-all scopes and the runtime ceiling. Empty legacy projections are never reinterpreted
     * as allow-all when an authoritative scope says {@link AccessScope#none()}.
     */
    static RunProfileSnapshot buildEffectiveProfile(
            RunProfileSnapshot parentProfile,
            RunProfile childProfile,
            SubRunPolicy parentPolicy,
            SessionKey childKey,
            OutputContract<?> requestedOutput,
            DefaultSubRunExecutor.SubRunRuntimeAdapter adapter) {
        ProfileCeiling ceiling = adapter.profileCeiling();
        AccessScope effectiveTools = parentProfile.toolScope()
                .intersect(childProfile == null ? AccessScope.all() : childProfile.toolScope())
                .intersect(AccessScope.fromLegacyAllowlist(parentPolicy.allowedTools()))
                .intersect(ceiling.toolScope());
        AccessScope effectiveMcp = parentProfile.mcpServerScope()
                .intersect(childProfile == null
                        ? AccessScope.all()
                        : childProfile.mcpServerScope())
                .intersect(ceiling.mcpServerScope());
        SubRunPolicy effectiveSubRunPolicy = childProfile == null
                ? narrowSubRunPolicy(parentPolicy, parentPolicy, effectiveTools)
                : narrowSubRunPolicy(parentPolicy, childProfile.subRunPolicy(), effectiveTools);

        String profileId = childProfile == null ? parentProfile.profileId() : childProfile.id();
        String version = childProfile == null ? parentProfile.version() : childProfile.version();
        ModelRef defaultModel = childProfile == null
                ? parentProfile.defaultModel()
                : childProfile.defaultModel();
        List<ModelRef> requestedCandidates = childProfile == null
                ? parentProfile.candidateModels()
                : childProfile.candidateModels();
        if (childProfile != null && !parentProfile.isModelAllowed(defaultModel)) {
            throw JaException.executionRejected(
                    "Child profile '" + childProfile.id()
                            + "' defaultModel is outside parent profile '"
                            + parentProfile.profileId() + "' candidateModels");
        }
        List<ModelRef> candidateModels = new ArrayList<>();
        for (ModelRef candidate : requestedCandidates) {
            if (parentProfile.isModelAllowed(candidate)
                    && ceiling.permitsModel(candidate)
                    && !candidateModels.contains(candidate)) {
                candidateModels.add(candidate);
            }
        }
        if (!ceiling.permitsModel(defaultModel) || !candidateModels.contains(defaultModel)) {
            throw JaException.executionRejected(
                    "Child profile '" + profileId
                            + "' has no authorized default model after parent and ceiling narrowing");
        }

        RunBudget budget = childProfile == null
                ? parentProfile.budget()
                : RunBudget.narrow(parentProfile.budget(), childProfile.defaultBudget());
        budget = RunBudget.narrow(ceiling.budget(), budget);
        ApprovalConstraints approvalConstraints = ApprovalConstraints.merge(
                parentProfile.approvalConstraints(),
                childProfile == null
                        ? ApprovalConstraints.none()
                        : childProfile.approvalConstraints());
        approvalConstraints = ApprovalConstraints.merge(
                approvalConstraints, ceiling.approvalConstraints());
        Integer maxTurns = minNullable(
                parentProfile.maxTurns(),
                childProfile == null ? null : childProfile.maxTurns());
        maxTurns = minNullable(maxTurns, ceiling.maxTurns());
        var contextPolicy = childProfile != null && childProfile.contextPolicy() != null
                ? childProfile.contextPolicy()
                : parentProfile.contextPolicy();
        var toolPolicy = childProfile == null
                ? parentProfile.toolExecutionPolicy()
                : childProfile.toolExecutionPolicy();
        var loopGuard = childProfile == null
                ? parentProfile.loopGuardPolicy()
                : childProfile.loopGuardPolicy();
        var cachePolicy = childProfile == null
                ? parentProfile.cachePolicy()
                : childProfile.cachePolicy();
        var thinking = childProfile == null
                ? parentProfile.thinkingLevel()
                : childProfile.thinkingLevel();
        String outputContractId = requestedOutput != null ? requestedOutput.id() : null;
        // Keep the registered definition fingerprint: recovery separately verifies that the
        // narrowed snapshot remains within that definition and the currently active scope. When
        // inheriting a legacy parent, upgrade its fingerprint only if the scoped resolver can
        // supply the pinned definition; otherwise fail closed rather than emitting an
        // unverifiable v3 fingerprint or silently downgrading the child to v2.
        String fingerprint = childProfile == null
                ? parentProfile.fingerprint()
                : adapter.profileFingerprint(childProfile);
        String fingerprintVersion = "v3";
        if (childProfile == null && !"v3".equals(parentProfile.fingerprintVersion())) {
            Optional<RunProfile> pinnedParent = adapter.resolveProfileForRecovery(
                    parentProfile.sessionKey(),
                    parentProfile.profileId(),
                    parentProfile.version(),
                    parentProfile.fingerprint());
            if (pinnedParent.isPresent()) {
                if (!RunFingerprints.matches(pinnedParent.get(), parentProfile)) {
                    throw JaException.executionRejected(
                            "Legacy parent snapshot does not preserve the pinned dynamic policy fields");
                }
                fingerprint = adapter.profileFingerprint(pinnedParent.get());
            } else {
                throw JaException.executionRejected(
                        "Pinned parent profile '" + parentProfile.profileId()
                                + "' version '" + parentProfile.version()
                                + "' is unavailable for a v3 child snapshot");
            }
        }

        return new RunProfileSnapshot(
                profileId,
                version,
                fingerprint,
                childKey,
                defaultModel,
                List.copyOf(candidateModels),
                projectScope(effectiveTools),
                projectScope(effectiveMcp),
                budget,
                toolPolicy,
                loopGuard,
                cachePolicy,
                thinking,
                effectiveSubRunPolicy,
                outputContractId,
                parentProfile.maxTokens(),
                parentProfile.temperature(),
                effectiveTools,
                effectiveMcp,
                contextPolicy,
                approvalConstraints,
                maxTurns,
                fingerprintVersion);
    }

    /**
     * Computes the deterministic SHA-256 fingerprint for a registered {@link RunProfile} by
     * delegating directly to {@link RunFingerprints#profile(RunProfile)}.
     */
    static String computeRegisteredProfileFingerprint(RunProfile profile) {
        return RunFingerprints.profile(profile);
    }

    /** Projects an explicit scope without losing ALL versus NONE in the legacy collection. */
    private static Set<String> projectScope(AccessScope scope) {
        return scope.mode() == AccessScope.Mode.ONLY ? scope.allowedIds() : Set.of();
    }

    /** Returns the smallest non-null turn cap, preserving an entirely uncapped result as null. */
    private static Integer minNullable(Integer first, Integer second) {
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        return Math.min(first, second);
    }

    /** Narrows grandchild policy without allowing a deny-all scope to become inherit-all. */
    private static SubRunPolicy narrowSubRunPolicy(
            SubRunPolicy parentPolicy, SubRunPolicy childPolicy, AccessScope effectiveTools) {
        int maxDepth = Math.min(parentPolicy.maxDepth(), childPolicy.maxDepth());
        int maxConcurrent = Math.min(
                parentPolicy.maxConcurrentChildren(), childPolicy.maxConcurrentChildren());
        AccessScope narrowedTools = AccessScope.fromLegacyAllowlist(parentPolicy.allowedTools())
                .intersect(AccessScope.fromLegacyAllowlist(childPolicy.allowedTools()))
                .intersect(effectiveTools);
        if (maxDepth == 0 || maxConcurrent == 0 || narrowedTools.isNone()) {
            return SubRunPolicy.disabled();
        }
        boolean inheritAttachments =
                parentPolicy.inheritAttachments() && childPolicy.inheritAttachments();
        boolean forwardChildLiveEvents =
                parentPolicy.forwardChildLiveEvents() && childPolicy.forwardChildLiveEvents();
        return new SubRunPolicy(
                maxDepth,
                maxConcurrent,
                inheritAttachments,
                projectScope(narrowedTools),
                forwardChildLiveEvents);
    }
}
