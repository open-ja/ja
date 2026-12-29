/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.extension.ExtensionRegistry;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Builds per-session {@link AgentSession.SessionDependencies} bundles and atomic per-turn
 * extension catalog snapshots for {@link RuntimeAssembler}.
 *
 * @author kongweiguang
 */
final class RuntimeSessionSupport {
    private RuntimeSessionSupport() {
    }

    /** Captures one atomic extension view yielding aligned tools, sections, and contributors. */
    static RunEngine.TurnCatalogSnapshot captureTurnCatalog(
            RuntimeAssembler.AssembledRuntime rt, RunProfile profile) {
        ExtensionRegistry.CatalogView view = rt.extensionRegistry().currentView();
        ToolCatalog toolCatalog = rt.extensionRegistry().mergeToolCatalog(rt.baseTools(), view);
        Map<String, PromptSection> merged = new LinkedHashMap<>();
        for (PromptSection section : rt.basePromptSections()) {
            merged.put(section.name(), section);
        }
        if (profile != null) {
            for (PromptSection section : profile.promptSections()) {
                merged.put(section.name(), section);
            }
        }
        List<PromptSection> sections =
                rt.extensionRegistry().mergePromptSections(List.copyOf(merged.values()), view);
        List<ContextContributor> contributors =
                rt.extensionRegistry().mergeContextContributors(rt.contextContributors(), view);
        return new RunEngine.TurnCatalogSnapshot(toolCatalog, sections, contributors);
    }

    /** Builds the decoupled collaborator bundle passed into each {@link AgentSession}. */
    static AgentSession.SessionDependencies sessionDependencies(RuntimeAssembler.AssembledRuntime rt) {
        return new AgentSession.SessionDependencies(
                rt.store(),
                rt.store(),
                rt.store(),
                rt.store(),
                rt.liveEventChannel(),
                rt.streamEpoch(),
                rt.suspensionService(),
                rt.recoveryValidator(),
                rt.subRunExecutor(),
                rt.runEngine(),
                rt.runDispatcher(),
                rt.runReconciler(),
                rt.resultResolver(),
                rt.compactionStrategy(),
                rt.contextPolicy(),
                rt.tokenEstimator(),
                rt.providerRegistry(),
                rt.attachmentPolicy(),
                rt.profileResolver(),
                rt.profiles().get(rt.defaultProfileId()),
                rt.defaultProfileId(),
                rt.profileCeiling(),
                rt.maxTurns(),
                contractId -> contractId == null
                        ? Optional.empty()
                        : Optional.ofNullable(rt.outputContracts().get(contractId)),
                () -> rt.extensionRegistry().currentToolCatalog(rt.baseTools()),
                rt.approvalPolicy(),
                rt.systemPrompt(),
                rt.basePromptSections(),
                rt.extensionRegistry()::currentPromptSections,
                profile -> captureTurnCatalog(rt, profile),
                rt.maxTokens(),
                rt.temperature(),
                rt.pendingQueuePolicy(),
                rt.middlewares(),
                rt.executor(),
                rt.clock(),
                rt.instanceId(),
                rt.executingClaimLease(),
                rt.shutdownTimeout(),
                rt.sessionCache()::removeSession,
                rt.reconciliationService()::onRunParked,
                rt.admissionController(),
                rt.lifecycleManager()::isRunning,
                rt.reconciliationService()::enqueuePendingChild,
                new AgentSession.PendingResumeScheduler() {
                    @Override
                    public void enqueue(RunKey runKey) {
                        rt.reconciliationService().enqueuePendingResume(runKey);
                    }

                    @Override
                    public void scheduleRetry(RunKey runKey, long delayMillis) {
                        rt.reconciliationService().schedulePendingResumeRetry(runKey, delayMillis);
                    }
                },
                rt.lifecycleManager()::beginAdmission,
                rt.lifecycleManager()::endAdmission,
                rt.costEstimator(),
                rt.ttftTimeout(),
                rt.toolOutputProjector(),
                rt.compactionDeadlineScheduler(),
                rt.operationalMetrics(),
                rt.eventDelivery()::nextLiveSequence,
                rt.eventDelivery()::releaseLiveSequence,
                rt::publishLiveEnvelope,
                rt.deadlineCoordinator()::cancelScheduledDeadlinesForRun,
                rt.inputGuardrails());
    }
}
