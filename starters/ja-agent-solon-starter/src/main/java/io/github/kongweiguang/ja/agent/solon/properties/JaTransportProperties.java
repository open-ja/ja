/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import java.time.Duration;
import java.util.Set;

/**
 * Transport, delivery, observability, approval, sub-run, and attachment property groups extracted
 * from {@link JaAgentProperties}.
 *
 * <p>All exposed {@link Set} getters return {@link Set#copyOf(java.util.Collection)} snapshots
 * (O(1) on already-immutable sets) so callers cannot mutate state and SpotBugs flags stay clean.
 *
 * @author kongweiguang
 */
public final class JaTransportProperties {
    private JaTransportProperties() {
    }

    /**
     * OkHttp provider transport timeout, dispatcher, and connection-pool settings.
     *
     * @author kongweiguang
     */
    public static class HttpBase {
        private Duration connectTimeout = OkHttpTransportOptions.DEFAULT_CONNECT_TIMEOUT;
        private Duration readTimeout = OkHttpTransportOptions.DEFAULT_READ_TIMEOUT;
        private Duration writeTimeout = OkHttpTransportOptions.DEFAULT_WRITE_TIMEOUT;
        private Duration callTimeout;
        private int maxRequests = OkHttpTransportOptions.DEFAULT_MAX_REQUESTS;
        private int maxRequestsPerHost = OkHttpTransportOptions.DEFAULT_MAX_REQUESTS_PER_HOST;
        private int maxIdleConnections = OkHttpTransportOptions.DEFAULT_MAX_IDLE_CONNECTIONS;
        private Duration keepAliveDuration = OkHttpTransportOptions.DEFAULT_KEEP_ALIVE_DURATION;

        /** Builds an immutable validated {@link OkHttpTransportOptions} snapshot. */
        public OkHttpTransportOptions toTransportOptions() {
            return new OkHttpTransportOptions(
                    connectTimeout,
                    readTimeout,
                    writeTimeout,
                    callTimeout,
                    maxRequests,
                    maxRequestsPerHost,
                    maxIdleConnections,
                    keepAliveDuration);
        }

        /** Returns the TCP/TLS connect timeout. */
        public Duration getConnectTimeout() {
            return connectTimeout;
        }

        /** Sets the TCP/TLS connect timeout. */
        public void setConnectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
        }

        /** Returns the socket read timeout. */
        public Duration getReadTimeout() {
            return readTimeout;
        }

        /** Sets the socket read timeout. */
        public void setReadTimeout(Duration readTimeout) {
            this.readTimeout = readTimeout;
        }

        /** Returns the socket write timeout. */
        public Duration getWriteTimeout() {
            return writeTimeout;
        }

        /** Sets the socket write timeout. */
        public void setWriteTimeout(Duration writeTimeout) {
            this.writeTimeout = writeTimeout;
        }

        /** Returns the optional overall call timeout, or {@code null} when uncapped. */
        public Duration getCallTimeout() {
            return callTimeout;
        }

        /** Sets the optional overall call timeout ({@code null} disables it). */
        public void setCallTimeout(Duration callTimeout) {
            this.callTimeout = callTimeout;
        }

        /** Returns the maximum total concurrent dispatcher requests. */
        public int getMaxRequests() {
            return maxRequests;
        }

        /** Sets the maximum total concurrent dispatcher requests. */
        public void setMaxRequests(int maxRequests) {
            this.maxRequests = maxRequests;
        }

        /** Returns the maximum concurrent dispatcher requests per host. */
        public int getMaxRequestsPerHost() {
            return maxRequestsPerHost;
        }

        /** Sets the maximum concurrent dispatcher requests per host. */
        public void setMaxRequestsPerHost(int maxRequestsPerHost) {
            this.maxRequestsPerHost = maxRequestsPerHost;
        }

        /** Returns the maximum idle pooled connections. */
        public int getMaxIdleConnections() {
            return maxIdleConnections;
        }

        /** Sets the maximum idle pooled connections. */
        public void setMaxIdleConnections(int maxIdleConnections) {
            this.maxIdleConnections = maxIdleConnections;
        }

        /** Returns the idle connection keep-alive duration. */
        public Duration getKeepAliveDuration() {
            return keepAliveDuration;
        }

        /** Sets the idle connection keep-alive duration. */
        public void setKeepAliveDuration(Duration keepAliveDuration) {
            this.keepAliveDuration = keepAliveDuration;
        }
    }

    /**
     * SSE delivery buffering, heartbeat, journal poll interval, and maximum lifetime settings.
     *
     * @author kongweiguang
     */
    public static class SseBase {
        private int bufferSize = 256;
        private Duration heartbeatInterval = Duration.ofSeconds(15L);
        private Duration maxTimeout = Duration.ofMinutes(10L);
        private Duration journalPollInterval = EventDeliveryOptions.DEFAULT_JOURNAL_POLL_INTERVAL;

        /** Returns the per-subscriber live event buffer capacity. */
        public int getBufferSize() {
            return bufferSize;
        }

        /** Sets the per-subscriber live event buffer capacity. */
        public void setBufferSize(int bufferSize) {
            this.bufferSize = bufferSize;
        }

        /** Returns the interval between keep-alive heartbeat frames. */
        public Duration getHeartbeatInterval() {
            return heartbeatInterval;
        }

        /** Sets the interval between keep-alive heartbeat frames. */
        public void setHeartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
        }

        /** Returns the maximum lifetime for an SSE subscription. */
        public Duration getMaxTimeout() {
            return maxTimeout;
        }

        /** Sets the maximum lifetime for an SSE subscription. */
        public void setMaxTimeout(Duration maxTimeout) {
            this.maxTimeout = maxTimeout;
        }

        /** Returns the coalesced durable journal catch-up poll interval. */
        public Duration getJournalPollInterval() {
            return journalPollInterval;
        }

        /** Sets the coalesced durable journal catch-up poll interval. */
        public void setJournalPollInterval(Duration journalPollInterval) {
            this.journalPollInterval = journalPollInterval;
        }
    }

    /**
     * Bounded exponential retry policy for provider requests.
     *
     * @author kongweiguang
     */
    public static class RetryBase {
        private int maxAttempts = 3;
        private Duration initialDelay = Duration.ofMillis(300L);
        private Duration maxDelay = Duration.ofSeconds(10L);

        /** Returns the maximum attempts including the initial request. */
        public int getMaxAttempts() {
            return maxAttempts;
        }

        /** Sets the maximum attempts including the initial request. */
        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        /** Returns the initial retry delay. */
        public Duration getInitialDelay() {
            return initialDelay;
        }

        /** Sets the initial retry delay. */
        public void setInitialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        /** Returns the maximum retry delay. */
        public Duration getMaxDelay() {
            return maxDelay;
        }

        /** Sets the maximum retry delay. */
        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }
    }

    /**
     * Optional observability auto-configuration and low-cardinality allowlists.
     *
     * @author kongweiguang
     */
    public static class ObservabilityBase {
        private boolean enabled = true;
        private boolean metricsEnabled = true;
        private boolean tracingEnabled;
        private boolean histogramEnabled;
        private Set<String> allowedProviders = Set.of("openai", "anthropic", "google", "mock");
        private Set<String> allowedModels = Set.of();
        private Set<String> allowedToolNames = Set.of();

        /** Returns whether the observability auto-configuration is active. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether the observability auto-configuration is active. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns whether Micrometer metrics are enabled. */
        public boolean isMetricsEnabled() {
            return metricsEnabled;
        }

        /** Sets whether Micrometer metrics are enabled. */
        public void setMetricsEnabled(boolean metricsEnabled) {
            this.metricsEnabled = metricsEnabled;
        }

        /** Returns whether Micrometer Observation tracing is enabled. */
        public boolean isTracingEnabled() {
            return tracingEnabled;
        }

        /** Sets whether Micrometer Observation tracing is enabled. */
        public void setTracingEnabled(boolean tracingEnabled) {
            this.tracingEnabled = tracingEnabled;
        }

        /** Returns whether exported timers publish percentile histograms. */
        public boolean isHistogramEnabled() {
            return histogramEnabled;
        }

        /** Sets whether exported timers publish percentile histograms. */
        public void setHistogramEnabled(boolean histogramEnabled) {
            this.histogramEnabled = histogramEnabled;
        }

        /** Returns allowed provider tag values; everything else maps to other. */
        public Set<String> getAllowedProviders() {
            return Set.copyOf(allowedProviders);
        }

        /** Sets allowed provider tag values. */
        public void setAllowedProviders(Set<String> allowedProviders) {
            this.allowedProviders = PropsBindingSupport.copySet(allowedProviders);
        }

        /** Returns allowed model identifiers; everything else maps to other. */
        public Set<String> getAllowedModels() {
            return Set.copyOf(allowedModels);
        }

        /** Sets allowed model identifiers. */
        public void setAllowedModels(Set<String> allowedModels) {
            this.allowedModels = PropsBindingSupport.copySet(allowedModels);
        }

        /** Returns allowed tool names; everything else maps to other. */
        public Set<String> getAllowedToolNames() {
            return Set.copyOf(allowedToolNames);
        }

        /** Sets allowed tool names. */
        public void setAllowedToolNames(Set<String> allowedToolNames) {
            this.allowedToolNames = PropsBindingSupport.copySet(allowedToolNames);
        }
    }

    /**
     * Approval policy timeout, policy revision identity, and extra required-approval tool names.
     *
     * @author kongweiguang
     */
    public static class ApprovalBase {
        private Duration timeout = Duration.ofHours(24L);
        private String policyRevision = "v1";
        private Set<String> requiredTools = Set.of();

        /** Returns the lifetime applied to newly created approval requests. */
        public Duration getTimeout() {
            return timeout;
        }

        /** Sets the lifetime applied to newly created approval requests. */
        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        /** Returns the persisted approval policy revision. */
        public String getPolicyRevision() {
            return policyRevision;
        }

        /** Sets the persisted approval policy revision. */
        public void setPolicyRevision(String policyRevision) {
            this.policyRevision = policyRevision;
        }

        /** Returns tool names forced to require approval by policy. */
        public Set<String> getRequiredTools() {
            return Set.copyOf(requiredTools);
        }

        /** Sets tool names forced to require approval by policy. */
        public void setRequiredTools(Set<String> requiredTools) {
            this.requiredTools = PropsBindingSupport.copySet(requiredTools);
        }
    }

    /**
     * Sub-run depth, concurrency, attachment inheritance, and delegated tool settings.
     *
     * @author kongweiguang
     */
    public static class SubrunBase {
        private int maxDepth = 2;
        private int maxConcurrentChildren = 4;
        private boolean inheritAttachments;
        private boolean enableSubtaskTool;
        private Set<String> allowedTools = Set.of();

        /** Returns the maximum child run depth. */
        public int getMaxDepth() {
            return maxDepth;
        }

        /** Sets the maximum child run depth. */
        public void setMaxDepth(int maxDepth) {
            this.maxDepth = maxDepth;
        }

        /** Returns the maximum concurrent child runs per parent run. */
        public int getMaxConcurrentChildren() {
            return maxConcurrentChildren;
        }

        /** Sets the maximum concurrent child runs per parent run. */
        public void setMaxConcurrentChildren(int maxConcurrentChildren) {
            this.maxConcurrentChildren = maxConcurrentChildren;
        }

        /** Returns whether children may inherit authorized parent attachments. */
        public boolean isInheritAttachments() {
            return inheritAttachments;
        }

        /** Sets whether children may inherit authorized parent attachments. */
        public void setInheritAttachments(boolean inheritAttachments) {
            this.inheritAttachments = inheritAttachments;
        }

        /** Returns whether the built-in subtask tool is registered. */
        public boolean isEnableSubtaskTool() {
            return enableSubtaskTool;
        }

        /** Sets whether the built-in subtask tool is registered. */
        public void setEnableSubtaskTool(boolean enableSubtaskTool) {
            this.enableSubtaskTool = enableSubtaskTool;
        }

        /** Returns the delegated tool allowlist; empty inherits parent tools. */
        public Set<String> getAllowedTools() {
            return Set.copyOf(allowedTools);
        }

        /** Sets the delegated tool allowlist. */
        public void setAllowedTools(Set<String> allowedTools) {
            this.allowedTools = PropsBindingSupport.copySet(allowedTools);
        }
    }

    /**
     * Attachment byte, count, and format budget applied before provider mapping.
     *
     * @author kongweiguang
     */
    public static class AttachmentBase {
        private long maxFileBytes = AttachmentLimits.DEFAULT_MAX_FILE_BYTES;
        private long maxRequestBytes = AttachmentLimits.DEFAULT_MAX_REQUEST_BYTES;
        private int maxAttachmentsPerMessage = AttachmentLimits.DEFAULT_MAX_ATTACHMENTS_PER_MESSAGE;
        private int maxAttachmentsPerRequest = AttachmentLimits.DEFAULT_MAX_ATTACHMENTS_PER_REQUEST;

        /** Returns the decoded byte cap for one attachment. */
        public long getMaxFileBytes() {
            return maxFileBytes;
        }

        /** Sets the decoded byte cap for one attachment. */
        public void setMaxFileBytes(long maxFileBytes) {
            this.maxFileBytes = maxFileBytes;
        }

        /** Returns the decoded byte cap across one request. */
        public long getMaxRequestBytes() {
            return maxRequestBytes;
        }

        /** Sets the decoded byte cap across one request. */
        public void setMaxRequestBytes(long maxRequestBytes) {
            this.maxRequestBytes = maxRequestBytes;
        }

        /** Returns the attachment count cap for one message. */
        public int getMaxAttachmentsPerMessage() {
            return maxAttachmentsPerMessage;
        }

        /** Sets the attachment count cap for one message. */
        public void setMaxAttachmentsPerMessage(int maxAttachmentsPerMessage) {
            this.maxAttachmentsPerMessage = maxAttachmentsPerMessage;
        }

        /** Returns the attachment count cap across one request. */
        public int getMaxAttachmentsPerRequest() {
            return maxAttachmentsPerRequest;
        }

        /** Sets the attachment count cap across one request. */
        public void setMaxAttachmentsPerRequest(int maxAttachmentsPerRequest) {
            this.maxAttachmentsPerRequest = maxAttachmentsPerRequest;
        }
    }
}
