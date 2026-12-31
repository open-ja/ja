/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import io.github.kongweiguang.ja.starter.common.properties.JaCommonProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * External Spring Boot configuration for the Ja 1.0 agent runtime.
 *
 * <p>All framework-neutral scalar fields, defaults, and {@link #toRuntimeSettings()} live in
 * {@link JaCommonProperties}; nested fields stay declared here to preserve Spring Boot
 * {@code @NestedConfigurationProperty} metadata and existing nested compatibility subtypes.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent")
public class JaProperties extends JaCommonProperties {
    @NestedConfigurationProperty
    private final ModelProperties model = new ModelProperties();
    @NestedConfigurationProperty
    private final CompactionProperties compaction = new CompactionProperties();
    @NestedConfigurationProperty
    private final RetryProperties retry = new RetryProperties();
    @NestedConfigurationProperty
    private final BudgetProperties budget = new BudgetProperties();
    @NestedConfigurationProperty
    private final ToolExecutionProperties toolExecution = new ToolExecutionProperties();
    @NestedConfigurationProperty
    private final LoopGuardProperties loopGuard = new LoopGuardProperties();
    @NestedConfigurationProperty
    private final PromptCacheProperties promptCache = new PromptCacheProperties();
    @NestedConfigurationProperty
    private final AdmissionProperties admission = new AdmissionProperties();
    @NestedConfigurationProperty
    private final PendingQueueProperties pendingQueue = new PendingQueueProperties();
    @NestedConfigurationProperty
    private final HttpProperties http = new HttpProperties();
    @NestedConfigurationProperty
    private final SseProperties sse = new SseProperties();
    @NestedConfigurationProperty
    private final ObservabilityProperties observability = new ObservabilityProperties();
    @NestedConfigurationProperty
    private final ApprovalProperties approval = new ApprovalProperties();
    @NestedConfigurationProperty
    private final SubrunProperties subrun = new SubrunProperties();
    @NestedConfigurationProperty
    private final AttachmentProperties attachments = new AttachmentProperties();
    @NestedConfigurationProperty
    private final JaGuardrailProperties guardrail = new JaGuardrailProperties();
    @NestedConfigurationProperty
    private final JaToolOutputProperties toolOutput = new JaToolOutputProperties();
    @NestedConfigurationProperty
    private final JaBlobProperties blob = new JaBlobProperties();
    @NestedConfigurationProperty
    private final JaRedisProperties redis = new JaRedisProperties();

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

    /** Returns input/output content guardrail settings. */
    public JaGuardrailProperties getGuardrail() {
        return guardrail;
    }

    /** Returns tool-output offloading and projection settings. */
    public JaToolOutputProperties getToolOutput() {
        return toolOutput;
    }

    /** Returns external attachment blob storage settings. */
    public JaBlobProperties getBlob() {
        return blob;
    }

    /** Returns optional Redis cluster extension settings. */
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
