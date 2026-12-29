/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.spring.properties;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.time.Duration;

/**
 * S3-compatible object storage settings bound under {@code ja.agent.blob.s3.*}.
 *
 * <p>Kept free of AWS SDK types so applications omitting optional {@code ja-agent-blob-s3} bind
 * cleanly without linkage errors. {@link #toString()} never exposes static credentials and
 * sanitizes endpoint diagnostics.
 *
 * @author kongweiguang
 */
public class S3BlobStoreProperties {
    /** Default S3 object key prefix matching {@code S3BlobStoreOptions.DEFAULT_PREFIX}. */
    public static final String DEFAULT_PREFIX = "ja-attachments";
    /** Default AWS signing region matching {@code S3BlobStoreOptions.DEFAULT_REGION}. */
    public static final String DEFAULT_REGION = "us-east-1";
    /** Default per-request timeout matching {@code S3BlobStoreOptions.DEFAULT_REQUEST_TIMEOUT}. */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30L);
    /** Default single-object byte ceiling (50 MiB). */
    public static final long DEFAULT_MAX_OBJECT_BYTES = 50L * 1024L * 1024L;

    private boolean enabled;
    private String bucket;
    private String prefix = DEFAULT_PREFIX;
    private String region = DEFAULT_REGION;
    private String endpointOverride;
    private boolean forcePathStyle;
    private String accessKeyId;
    private String secretAccessKey;
    private Duration requestTimeout = DEFAULT_REQUEST_TIMEOUT;
    private long maxObjectBytes = DEFAULT_MAX_OBJECT_BYTES;

    /** Returns whether {@code S3AttachmentBlobStore} auto-configuration is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether {@code S3AttachmentBlobStore} auto-configuration is enabled. */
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

    /** Returns the key prefix applied to stored attachment objects. */
    public String getPrefix() {
        return prefix;
    }

    /** Sets the key prefix applied to stored attachment objects. */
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

    /** Returns the optional S3-compatible endpoint override URL (for OSS, COS, MinIO, or R2). */
    public String getEndpointOverride() {
        return endpointOverride;
    }

    /** Sets the optional S3-compatible endpoint override URL. */
    public void setEndpointOverride(String endpointOverride) {
        this.endpointOverride = endpointOverride;
    }

    /** Returns whether path-style bucket URLs are forced. */
    public boolean isForcePathStyle() {
        return forcePathStyle;
    }

    /** Sets whether path-style bucket URLs are forced. */
    public void setForcePathStyle(boolean forcePathStyle) {
        this.forcePathStyle = forcePathStyle;
    }

    /** Returns the optional static access key ID without exposing it to JSON serialization. */
    @JsonIgnore
    public String getAccessKeyId() {
        return accessKeyId;
    }

    /** Sets the optional static access key ID (leave blank to use the AWS default credential chain). */
    public void setAccessKeyId(String accessKeyId) {
        this.accessKeyId = accessKeyId;
    }

    /** Returns the optional static secret access key without exposing it to JSON serialization. */
    @JsonIgnore
    public String getSecretAccessKey() {
        return secretAccessKey;
    }

    /** Sets the optional static secret access key (leave blank to use the AWS default credential chain). */
    public void setSecretAccessKey(String secretAccessKey) {
        this.secretAccessKey = secretAccessKey;
    }

    /** Returns the positive per-request API and socket timeout. */
    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    /** Sets the positive per-request API and socket timeout. */
    public void setRequestTimeout(Duration requestTimeout) {
        this.requestTimeout = requestTimeout;
    }

    /** Returns the positive maximum allowed single-object payload size in bytes. */
    public long getMaxObjectBytes() {
        return maxObjectBytes;
    }

    /** Sets the positive maximum allowed single-object payload size in bytes. */
    public void setMaxObjectBytes(long maxObjectBytes) {
        this.maxObjectBytes = maxObjectBytes;
    }

    /** Returns a diagnostic summary with static credentials always redacted. */
    @Override
    public String toString() {
        String sanitizedEndpoint = endpointOverride == null || endpointOverride.isBlank()
                ? null
                : SensitiveDataSanitizer.sanitize(endpointOverride);
        return "S3BlobStoreProperties(enabled=" + enabled
                + ", bucket=" + bucket
                + ", prefix=" + prefix
                + ", region=" + region
                + ", endpointOverride=" + sanitizedEndpoint
                + ", forcePathStyle=" + forcePathStyle
                + ", accessKeyId=" + redactSecret(accessKeyId)
                + ", secretAccessKey=" + redactSecret(secretAccessKey)
                + ", requestTimeout=" + requestTimeout
                + ", maxObjectBytes=" + maxObjectBytes
                + ")";
    }

    /** Masks non-blank credentials while distinguishing unset values cleanly. */
    private static String redactSecret(String value) {
        return value == null || value.isBlank() ? "<empty>" : "<redacted>";
    }
}
