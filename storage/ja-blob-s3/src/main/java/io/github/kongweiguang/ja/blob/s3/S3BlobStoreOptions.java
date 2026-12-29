/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.blob.s3;

import io.github.kongweiguang.ja.blob.s3.internal.S3AttachmentKeyLayout;

import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import software.amazon.awssdk.regions.Region;

/**
 * Immutable configuration for {@link S3AttachmentBlobStore}.
 *
 * <p>Leaving {@code accessKeyId} and {@code secretAccessKey} unset or blank delegates credential
 * resolution to the AWS SDK default provider chain (IAM role, IRSA, environment, or profile).
 * Static credentials must be provided as a complete pair so misconfiguration fails fast at startup.
 * {@link #toString()} never prints credential values and redacts endpoint diagnostics.
 *
 * @author kongweiguang
 */
public final class S3BlobStoreOptions {
    /** Default key prefix applied when no explicit prefix is configured. */
    public static final String DEFAULT_PREFIX = "ja-attachments";
    /** Default AWS region used when callers target S3-compatible endpoints without overriding it. */
    public static final Region DEFAULT_REGION = Region.US_EAST_1;
    /** Default per-request API and HTTP timeout. */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30L);
    /** Default maximum single attachment object size (50 MiB). */
    public static final long DEFAULT_MAX_OBJECT_BYTES = 50L * 1024L * 1024L;

    private final String bucket;
    private final String prefix;
    private final Region region;
    private final URI endpointOverride;
    private final boolean forcePathStyle;
    private final String accessKeyId;
    private final String secretAccessKey;
    private final Duration requestTimeout;
    private final long maxObjectBytes;

    private S3BlobStoreOptions(Builder builder) {
        this.bucket = validateBucket(builder.bucket);
        this.prefix = S3AttachmentKeyLayout.normalizePrefix(builder.prefix);
        this.region = Objects.requireNonNull(builder.region, "region");
        this.endpointOverride = validateEndpointOverride(builder.endpointOverride);
        this.forcePathStyle = builder.forcePathStyle;
        this.accessKeyId = normalizeOptionalCredential(builder.accessKeyId, "accessKeyId");
        this.secretAccessKey = normalizeOptionalCredential(builder.secretAccessKey, "secretAccessKey");
        if ((this.accessKeyId == null) != (this.secretAccessKey == null)) {
            throw new IllegalArgumentException(
                    "accessKeyId and secretAccessKey must both be provided or both be blank");
        }
        Objects.requireNonNull(builder.requestTimeout, "requestTimeout");
        if (builder.requestTimeout.isZero() || builder.requestTimeout.isNegative()) {
            throw new IllegalArgumentException("requestTimeout must be positive");
        }
        this.requestTimeout = builder.requestTimeout;
        if (builder.maxObjectBytes <= 0L) {
            throw new IllegalArgumentException("maxObjectBytes must be positive");
        }
        this.maxObjectBytes = builder.maxObjectBytes;
    }

    /** Creates a builder initialized with safe defaults for the given required bucket name. */
    public static Builder builder(String bucket) {
        return new Builder(bucket);
    }

    /** Returns a builder pre-populated with every field from this immutable snapshot. */
    public Builder toBuilder() {
        return new Builder(bucket)
                .prefix(prefix)
                .region(region)
                .endpointOverride(endpointOverride)
                .forcePathStyle(forcePathStyle)
                .accessKeyId(accessKeyId)
                .secretAccessKey(secretAccessKey)
                .requestTimeout(requestTimeout)
                .maxObjectBytes(maxObjectBytes);
    }

    /** Returns the target S3 bucket name. */
    public String bucket() {
        return bucket;
    }

    /** Returns the normalized key prefix without leading or trailing slashes (may be empty). */
    public String prefix() {
        return prefix;
    }

    /** Returns the configured AWS signing region. */
    public Region region() {
        return region;
    }

    /** Returns the optional S3-compatible endpoint override, or {@code null} for AWS defaults. */
    public URI endpointOverride() {
        return endpointOverride;
    }

    /** Returns whether path-style bucket addressing is forced (useful for MinIO or custom proxies). */
    public boolean forcePathStyle() {
        return forcePathStyle;
    }

    /** Returns the optional static access key ID, or {@code null} when using the default chain. */
    public String accessKeyId() {
        return accessKeyId;
    }

    /** Returns the optional static secret access key, or {@code null} when using the default chain. */
    public String secretAccessKey() {
        return secretAccessKey;
    }

    /** Returns whether static credentials are configured instead of the default IAM/IRSA chain. */
    public boolean hasStaticCredentials() {
        return accessKeyId != null && secretAccessKey != null;
    }

    /** Returns the positive per-request API and socket timeout. */
    public Duration requestTimeout() {
        return requestTimeout;
    }

    /** Returns the positive maximum allowed single-object payload size in bytes. */
    public long maxObjectBytes() {
        return maxObjectBytes;
    }

    /** Validates bucket name syntax so requests cannot inject path segments or NUL bytes. */
    private static String validateBucket(String value) {
        Objects.requireNonNull(value, "bucket");
        if (value.isBlank()) {
            throw new IllegalArgumentException("bucket cannot be blank");
        }
        if (!value.equals(value.trim())) {
            throw new IllegalArgumentException("bucket cannot have leading or trailing whitespace");
        }
        if (value.indexOf('/') >= 0 || value.indexOf('\\') >= 0 || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("bucket cannot contain path separators or NUL bytes");
        }
        return value;
    }

    /** Validates optional endpoint overrides and blocks embedded URL userinfo credentials. */
    private static URI validateEndpointOverride(URI value) {
        if (value == null) {
            return null;
        }
        String scheme = value.getScheme();
        if (scheme == null) {
            throw new IllegalArgumentException("endpointOverride must specify http or https scheme");
        }
        String normalizedScheme = scheme.toLowerCase(Locale.ROOT);
        if (!"http".equals(normalizedScheme) && !"https".equals(normalizedScheme)) {
            throw new IllegalArgumentException("endpointOverride scheme must be http or https");
        }
        String host = value.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("endpointOverride must include a non-blank host");
        }
        if (value.getRawUserInfo() != null) {
            throw new IllegalArgumentException("endpointOverride cannot contain embedded credentials");
        }
        return value;
    }

    /** Normalizes blank optional credentials to {@code null} and rejects padding or NUL bytes. */
    private static String normalizeOptionalCredential(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            return null;
        }
        if (!value.equals(value.trim())) {
            throw new IllegalArgumentException(fieldName + " cannot have leading or trailing whitespace");
        }
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(fieldName + " cannot contain NUL bytes");
        }
        return value;
    }

    /** Returns value-based equality across every option field. */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof S3BlobStoreOptions that)) {
            return false;
        }
        return forcePathStyle == that.forcePathStyle
                && maxObjectBytes == that.maxObjectBytes
                && bucket.equals(that.bucket)
                && prefix.equals(that.prefix)
                && region.equals(that.region)
                && Objects.equals(endpointOverride, that.endpointOverride)
                && Objects.equals(accessKeyId, that.accessKeyId)
                && Objects.equals(secretAccessKey, that.secretAccessKey)
                && requestTimeout.equals(that.requestTimeout);
    }

    /** Returns a hash code consistent with {@link #equals(Object)}. */
    @Override
    public int hashCode() {
        return Objects.hash(
                bucket,
                prefix,
                region,
                endpointOverride,
                forcePathStyle,
                accessKeyId,
                secretAccessKey,
                requestTimeout,
                maxObjectBytes);
    }

    /** Summarizes options without exposing access keys or secret keys. */
    @Override
    public String toString() {
        String sanitizedEndpoint = endpointOverride == null
                ? "default"
                : SensitiveDataSanitizer.sanitize(endpointOverride.toString());
        return "S3BlobStoreOptions[bucket=" + bucket
                + ", prefix=" + prefix
                + ", region=" + region
                + ", endpointOverride=" + sanitizedEndpoint
                + ", forcePathStyle=" + forcePathStyle
                + ", credentialsMode=" + (hasStaticCredentials() ? "static" : "default-chain")
                + ", requestTimeout=" + requestTimeout
                + ", maxObjectBytes=" + maxObjectBytes + "]";
    }

    /**
     * Mutable builder for {@link S3BlobStoreOptions}.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private String bucket;
        private String prefix = DEFAULT_PREFIX;
        private Region region = DEFAULT_REGION;
        private URI endpointOverride;
        private boolean forcePathStyle;
        private String accessKeyId;
        private String secretAccessKey;
        private Duration requestTimeout = DEFAULT_REQUEST_TIMEOUT;
        private long maxObjectBytes = DEFAULT_MAX_OBJECT_BYTES;

        private Builder(String bucket) {
            this.bucket = bucket;
        }

        /** Sets the target S3 bucket name. */
        public Builder bucket(String value) {
            this.bucket = value;
            return this;
        }

        /** Sets the optional object key prefix; {@code null} or blank stores keys at bucket root. */
        public Builder prefix(String value) {
            this.prefix = value;
            return this;
        }

        /** Sets the AWS signing region. */
        public Builder region(Region value) {
            this.region = value;
            return this;
        }

        /** Sets the AWS signing region from a non-blank region identifier string. */
        public Builder region(String value) {
            Objects.requireNonNull(value, "region");
            if (value.isBlank()) {
                throw new IllegalArgumentException("region cannot be blank");
            }
            this.region = Region.of(value);
            return this;
        }

        /** Sets an optional S3-compatible endpoint override (for OSS, COS, MinIO, or R2). */
        public Builder endpointOverride(URI value) {
            this.endpointOverride = value;
            return this;
        }

        /** Controls whether path-style bucket URLs are forced. */
        public Builder forcePathStyle(boolean value) {
            this.forcePathStyle = value;
            return this;
        }

        /** Sets the optional static access key ID (blank falls back to default chain). */
        public Builder accessKeyId(String value) {
            this.accessKeyId = value;
            return this;
        }

        /** Sets the optional static secret access key (blank falls back to default chain). */
        public Builder secretAccessKey(String value) {
            this.secretAccessKey = value;
            return this;
        }

        /** Sets the positive per-request timeout applied to API and HTTP calls. */
        public Builder requestTimeout(Duration value) {
            this.requestTimeout = value;
            return this;
        }

        /** Sets the positive maximum allowed single-object payload size in bytes. */
        public Builder maxObjectBytes(long value) {
            this.maxObjectBytes = value;
            return this;
        }

        /** Validates and creates an immutable {@link S3BlobStoreOptions} snapshot. */
        public S3BlobStoreOptions build() {
            return new S3BlobStoreOptions(this);
        }
    }
}
