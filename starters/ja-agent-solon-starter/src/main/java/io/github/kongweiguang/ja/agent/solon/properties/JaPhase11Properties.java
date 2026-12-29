/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.kongweiguang.ja.agent.governance.guardrail.PromptInjectionGuardrail;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.ai.model.ModelRouteSupport;
import java.time.Duration;

/**
 * Phase 11 property groups for built-in content guardrails, tool-output offloading, and optional
 * S3-compatible attachment blob storage.
 *
 * <p>S3 defaults are declared as plain literals so loading this class never triggers linkage against
 * the optional {@code ja-agent-blob-s3} or AWS SDK jars. Secrets are excluded from JSON output and
 * always redacted in {@link S3BlobBase#toString()}.
 *
 * @author kongweiguang
 */
public final class JaPhase11Properties {
    private static final int DEFAULT_MAX_OUTPUT_GUARD_RETRIES = 2;
    private static final String DEFAULT_S3_PREFIX = "ja-attachments";
    private static final String DEFAULT_S3_REGION = "us-east-1";
    private static final Duration DEFAULT_S3_REQUEST_TIMEOUT = Duration.ofSeconds(30L);
    private static final long DEFAULT_S3_MAX_OBJECT_BYTES = 50L * 1024L * 1024L;

    private JaPhase11Properties() {
    }

    /**
     * Built-in input/output content guardrail switches under {@code ja.agent.guardrail.*}.
     *
     * @author kongweiguang
     */
    public static class GuardrailBase {
        private boolean enabled;
        private boolean promptInjectionEnabled = true;
        private PromptInjectionGuardrail.Mode promptInjectionMode = PromptInjectionGuardrail.Mode.BLOCK;
        private boolean piiRedactionEnabled = true;
        private Integer maxInputChars;
        private Integer maxOutputChars;
        private int maxOutputGuardRetries = DEFAULT_MAX_OUTPUT_GUARD_RETRIES;

        /** Returns whether built-in content guardrails are auto-registered. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether built-in content guardrails are auto-registered. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns whether {@link PromptInjectionGuardrail} is active when guardrails are enabled. */
        public boolean isPromptInjectionEnabled() {
            return promptInjectionEnabled;
        }

        /** Sets whether {@link PromptInjectionGuardrail} is active when guardrails are enabled. */
        public void setPromptInjectionEnabled(boolean promptInjectionEnabled) {
            this.promptInjectionEnabled = promptInjectionEnabled;
        }

        /** Returns the enforcement mode applied by the built-in prompt-injection guardrail. */
        public PromptInjectionGuardrail.Mode getPromptInjectionMode() {
            return promptInjectionMode;
        }

        /** Sets the enforcement mode applied by the built-in prompt-injection guardrail. */
        public void setPromptInjectionMode(PromptInjectionGuardrail.Mode promptInjectionMode) {
            this.promptInjectionMode = promptInjectionMode == null
                    ? PromptInjectionGuardrail.Mode.BLOCK
                    : promptInjectionMode;
        }

        /** Returns whether {@code PiiRedactionGuardrail} is active on both input and output. */
        public boolean isPiiRedactionEnabled() {
            return piiRedactionEnabled;
        }

        /** Sets whether {@code PiiRedactionGuardrail} is active on both input and output. */
        public void setPiiRedactionEnabled(boolean piiRedactionEnabled) {
            this.piiRedactionEnabled = piiRedactionEnabled;
        }

        /** Returns the optional maximum input character count, or {@code null} when uncapped. */
        public Integer getMaxInputChars() {
            return maxInputChars;
        }

        /** Sets the optional maximum input character count. */
        public void setMaxInputChars(Integer maxInputChars) {
            this.maxInputChars = maxInputChars;
        }

        /** Returns the optional maximum output character count, or {@code null} when uncapped. */
        public Integer getMaxOutputChars() {
            return maxOutputChars;
        }

        /** Sets the optional maximum output character count. */
        public void setMaxOutputChars(Integer maxOutputChars) {
            this.maxOutputChars = maxOutputChars;
        }

        /** Returns the bounded retry ceiling for {@code OutputGuardrail} retry decisions. */
        public int getMaxOutputGuardRetries() {
            return maxOutputGuardRetries;
        }

        /** Sets the bounded retry ceiling for {@code OutputGuardrail} retry decisions. */
        public void setMaxOutputGuardRetries(int maxOutputGuardRetries) {
            this.maxOutputGuardRetries = maxOutputGuardRetries;
        }
    }

    /**
     * Tool-output offloading thresholds and bounded store sizing under
     * {@code ja.agent.tool-output.offload.*}.
     *
     * @author kongweiguang
     */
    public static class ToolOutputOffloadBase {
        private boolean enabled;
        private int maxBytes = OffloadingToolOutputProjector.DEFAULT_MAX_BYTES;
        private int maxLines = OffloadingToolOutputProjector.DEFAULT_MAX_LINES;
        private int previewLines = OffloadingToolOutputProjector.DEFAULT_PREVIEW_HEAD_LINES;
        private int previewBytes = OffloadingToolOutputProjector.DEFAULT_PREVIEW_HEAD_BYTES;
        private int maxEntries = InMemoryToolOutputStore.DEFAULT_MAX_ENTRIES;
        private long maxTotalBytes = InMemoryToolOutputStore.DEFAULT_MAX_TOTAL_BYTES;

        /** Returns whether automatic oversized tool-output offloading is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether automatic oversized tool-output offloading is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the UTF-8 byte threshold above which tool output is offloaded. */
        public int getMaxBytes() {
            return maxBytes;
        }

        /** Sets the UTF-8 byte threshold above which tool output is offloaded. */
        public void setMaxBytes(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        /** Returns the line-count threshold above which tool output is offloaded. */
        public int getMaxLines() {
            return maxLines;
        }

        /** Sets the line-count threshold above which tool output is offloaded. */
        public void setMaxLines(int maxLines) {
            this.maxLines = maxLines;
        }

        /** Returns the number of head and tail preview lines kept inline after offloading. */
        public int getPreviewLines() {
            return previewLines;
        }

        /** Sets the number of head and tail preview lines kept inline after offloading. */
        public void setPreviewLines(int previewLines) {
            this.previewLines = previewLines;
        }

        /** Returns the UTF-8 byte cap applied to each inline head and tail preview section. */
        public int getPreviewBytes() {
            return previewBytes;
        }

        /** Sets the UTF-8 byte cap applied to each inline head and tail preview section. */
        public void setPreviewBytes(int previewBytes) {
            this.previewBytes = previewBytes;
        }

        /** Returns the maximum cached entries retained by the default {@link InMemoryToolOutputStore}. */
        public int getMaxEntries() {
            return maxEntries;
        }

        /** Sets the maximum cached entries retained by the default {@link InMemoryToolOutputStore}. */
        public void setMaxEntries(int maxEntries) {
            this.maxEntries = maxEntries;
        }

        /** Returns the cumulative UTF-8 byte budget for the default {@link InMemoryToolOutputStore}. */
        public long getMaxTotalBytes() {
            return maxTotalBytes;
        }

        /** Sets the cumulative UTF-8 byte budget for the default {@link InMemoryToolOutputStore}. */
        public void setMaxTotalBytes(long maxTotalBytes) {
            this.maxTotalBytes = maxTotalBytes;
        }
    }

    /**
     * S3-compatible attachment blob storage settings under {@code ja.agent.blob.s3.*}.
     *
     * @author kongweiguang
     */
    public static class S3BlobBase {
        private boolean enabled;
        private String bucket;
        private String prefix = DEFAULT_S3_PREFIX;
        private String region = DEFAULT_S3_REGION;
        private String endpointOverride;
        private boolean forcePathStyle;
        private String accessKeyId;
        private String secretAccessKey;
        private Duration requestTimeout = DEFAULT_S3_REQUEST_TIMEOUT;
        private long maxObjectBytes = DEFAULT_S3_MAX_OBJECT_BYTES;

        /** Returns whether external S3-compatible attachment storage is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether external S3-compatible attachment storage is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the target S3 bucket name. */
        public String getBucket() {
            return bucket;
        }

        /** Sets the target S3 bucket name. */
        public void setBucket(String bucket) {
            this.bucket = bucket;
        }

        /** Returns the object key prefix partitioning attachments. */
        public String getPrefix() {
            return prefix;
        }

        /** Sets the object key prefix partitioning attachments. */
        public void setPrefix(String prefix) {
            this.prefix = prefix;
        }

        /** Returns the AWS signing region identifier. */
        public String getRegion() {
            return region;
        }

        /** Sets the AWS signing region identifier. */
        public void setRegion(String region) {
            this.region = region;
        }

        /** Returns the optional S3-compatible endpoint override URL. */
        public String getEndpointOverride() {
            return endpointOverride;
        }

        /** Sets the optional S3-compatible endpoint override URL. */
        public void setEndpointOverride(String endpointOverride) {
            this.endpointOverride = endpointOverride;
        }

        /** Returns whether path-style addressing is forced for S3-compatible endpoints. */
        public boolean isForcePathStyle() {
            return forcePathStyle;
        }

        /** Sets whether path-style addressing is forced for S3-compatible endpoints. */
        public void setForcePathStyle(boolean forcePathStyle) {
            this.forcePathStyle = forcePathStyle;
        }

        /** Returns the optional static access key ID without exposing it to JSON serialization. */
        @JsonIgnore
        public String getAccessKeyId() {
            return accessKeyId;
        }

        /** Sets the optional static access key ID. */
        public void setAccessKeyId(String accessKeyId) {
            this.accessKeyId = accessKeyId;
        }

        /** Returns the optional static secret access key without exposing it to JSON serialization. */
        @JsonIgnore
        public String getSecretAccessKey() {
            return secretAccessKey;
        }

        /** Sets the optional static secret access key. */
        public void setSecretAccessKey(String secretAccessKey) {
            this.secretAccessKey = secretAccessKey;
        }

        /** Returns the per-request API and socket timeout. */
        public Duration getRequestTimeout() {
            return requestTimeout;
        }

        /** Sets the per-request API and socket timeout. */
        public void setRequestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
        }

        /** Returns the maximum allowed single-object payload size in bytes. */
        public long getMaxObjectBytes() {
            return maxObjectBytes;
        }

        /** Sets the maximum allowed single-object payload size in bytes. */
        public void setMaxObjectBytes(long maxObjectBytes) {
            this.maxObjectBytes = maxObjectBytes;
        }

        /** Returns a diagnostic summary with credentials always redacted. */
        @Override
        public String toString() {
            return "S3Properties(enabled=" + enabled
                    + ", bucket=" + bucket
                    + ", prefix=" + prefix
                    + ", region=" + region
                    + ", endpointOverride=" + (endpointOverride == null
                            ? null
                            : ModelRouteSupport.redactEndpoint(endpointOverride))
                    + ", forcePathStyle=" + forcePathStyle
                    + ", accessKeyId=" + redactSecret(accessKeyId)
                    + ", secretAccessKey=" + redactSecret(secretAccessKey)
                    + ", requestTimeout=" + requestTimeout
                    + ", maxObjectBytes=" + maxObjectBytes
                    + ")";
        }

        /** Replaces secret values with a fixed status marker for safe diagnostic printing. */
        private static String redactSecret(String value) {
            return value == null || value.isBlank() ? "<empty>" : "<redacted>";
        }
    }
}
