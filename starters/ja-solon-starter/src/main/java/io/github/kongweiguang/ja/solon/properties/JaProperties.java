/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.starter.common.properties.JaCommonProperties;
import org.noear.solon.core.Props;

/**
 * External configuration for the Ja agent runtime in Solon applications.
 *
 * <p>All framework-neutral scalar fields, defaults, and {@link #toRuntimeSettings()} live in
 * {@link JaCommonProperties}; binding runs explicitly over Solon {@link Props} via
 * {@link JaPropertiesBinder} while nested compatibility subtypes remain preserved for callers.
 *
 * @author kongweiguang
 */
public class JaProperties extends JaCommonProperties {
    private final ModelProperties model = new ModelProperties();
    private final CompactionProperties compaction = new CompactionProperties();
    private final RetryProperties retry = new RetryProperties();
    private final BudgetProperties budget = new BudgetProperties();
    private final ToolExecutionProperties toolExecution = new ToolExecutionProperties();
    private final LoopGuardProperties loopGuard = new LoopGuardProperties();
    private final PromptCacheProperties promptCache = new PromptCacheProperties();
    private final AdmissionProperties admission = new AdmissionProperties();
    private final PendingQueueProperties pendingQueue = new PendingQueueProperties();
    private final HttpProperties http = new HttpProperties();
    private final SseProperties sse = new SseProperties();
    private final ObservabilityProperties observability = new ObservabilityProperties();
    private final ApprovalProperties approval = new ApprovalProperties();
    private final SubrunProperties subrun = new SubrunProperties();
    private final AttachmentProperties attachments = new AttachmentProperties();
    private final JaGuardrailProperties guardrail = new JaGuardrailProperties();
    private final JaToolOutputProperties toolOutput = new JaToolOutputProperties();
    private final JaBlobProperties blob = new JaBlobProperties();
    private final JaRedisProperties redis = new JaRedisProperties();

    /**
     * Binds {@code ja.agent.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound properties instance
     */
    public static JaProperties bind(Props rootProps) {
        if (rootProps == null) {
            return new JaProperties();
        }
        return bindPrefix(rootProps.getProp("ja.agent"));
    }

    /**
     * Binds keys relative to an already-scoped {@code ja.agent} {@link Props} slice.
     *
     * @param jaProps scoped properties slice; may be {@code null} for defaults
     * @return bound properties instance
     */
    public static JaProperties bindPrefix(Props jaProps) {
        return JaPropertiesBinder.bindPrefix(jaProps);
    }

    /** Builds the unified {@link ContextPolicy} while clamping reserves for small test windows. */
    public ContextPolicy toContextPolicy() {
        return compaction.toContextPolicy(compaction.toContextBudget());
    }

    /** Returns model route and request settings. */
    @Override
    public ModelProperties getModel() {
        return model;
    }

    /** Returns compaction settings. */
    @Override
    public CompactionProperties getCompaction() {
        return compaction;
    }

    /** Returns provider retry settings. */
    public RetryProperties getRetry() {
        return retry;
    }

    /** Returns default cumulative run budget settings. */
    @Override
    public BudgetProperties getBudget() {
        return budget;
    }

    /** Returns tool execution timeout, concurrency, and replay settings. */
    @Override
    public ToolExecutionProperties getToolExecution() {
        return toolExecution;
    }

    /** Returns loop-detection guard settings. */
    @Override
    public LoopGuardProperties getLoopGuard() {
        return loopGuard;
    }

    /** Returns provider-neutral prompt-cache settings. */
    @Override
    public PromptCacheProperties getPromptCache() {
        return promptCache;
    }

    /** Returns concurrency admission control settings. */
    @Override
    public AdmissionProperties getAdmission() {
        return admission;
    }

    /** Returns memory bounds enforced on pending steering and follow-up queues. */
    public PendingQueueProperties getPendingQueue() {
        return pendingQueue;
    }

    /** Returns OkHttp provider transport timeout, dispatcher, and connection-pool settings. */
    @Override
    public HttpProperties getHttp() {
        return http;
    }

    /** Returns SSE delivery buffer, heartbeat, poll interval, and maximum lifetime settings. */
    @Override
    public SseProperties getSse() {
        return sse;
    }

    /** Returns optional observability middleware settings. */
    public ObservabilityProperties getObservability() {
        return observability;
    }

    /** Returns approval policy settings. */
    public ApprovalProperties getApproval() {
        return approval;
    }

    /** Returns sub-run policy settings. */
    public SubrunProperties getSubrun() {
        return subrun;
    }

    /** Returns attachment budget settings. */
    public AttachmentProperties getAttachments() {
        return attachments;
    }

    /** Returns built-in content guardrail settings under {@code ja.agent.guardrail.*}. */
    public JaGuardrailProperties getGuardrail() {
        return guardrail;
    }

    /** Returns tool-output settings under {@code ja.agent.tool-output.*}. */
    public JaToolOutputProperties getToolOutput() {
        return toolOutput;
    }

    /** Returns attachment blob storage settings under {@code ja.agent.blob.*}. */
    public JaBlobProperties getBlob() {
        return blob;
    }

    /** Returns optional Redis cluster extension settings under {@code ja.agent.redis.*}. */
    public JaRedisProperties getRedis() {
        return redis;
    }

    /** Compatibility subtype preserving {@code JaProperties.ModelProperties}. */
    public static class ModelProperties extends JaModelProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.BudgetProperties}. */
    public static class BudgetProperties extends JaBudgetProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.ToolExecutionProperties}. */
    public static class ToolExecutionProperties extends JaToolExecutionProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.LoopGuardProperties}. */
    public static class LoopGuardProperties extends JaLoopGuardProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.PromptCacheProperties}. */
    public static class PromptCacheProperties extends JaPromptCacheProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.AdmissionProperties}. */
    public static class AdmissionProperties extends JaAdmissionProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.PendingQueueProperties}. */
    public static class PendingQueueProperties extends JaPendingQueueProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.HttpProperties}. */
    public static class HttpProperties extends JaHttpProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.SseProperties}. */
    public static class SseProperties extends JaSseProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.CompactionProperties}. */
    public static class CompactionProperties extends JaCompactionProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.RetryProperties}. */
    public static class RetryProperties extends JaRetryProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.ObservabilityProperties}. */
    public static class ObservabilityProperties extends JaObservabilityProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.ApprovalProperties}. */
    public static class ApprovalProperties extends JaApprovalProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.SubrunProperties}. */
    public static class SubrunProperties extends JaSubrunProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.AttachmentProperties}. */
    public static class AttachmentProperties extends JaAttachmentProperties {
    }
}
