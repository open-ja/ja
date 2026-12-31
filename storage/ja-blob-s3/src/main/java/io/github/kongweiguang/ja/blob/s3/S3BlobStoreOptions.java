/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.blob.s3;

import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.blob.s3.internal.S3AttachmentKeyLayout;
import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import software.amazon.awssdk.regions.Region;

/**
 * Immutable configuration for {@link S3AttachmentBlobStore}.
 *
 * <p>Blank {@code accessKeyId}/{@code secretAccessKey} delegate to the AWS SDK default credential
 * chain; static credentials must be supplied as a complete pair. {@link #toString()} never prints
 * credential values and redacts endpoint diagnostics.
 *
 * @author kongweiguang
 */
public final class S3BlobStoreOptions {
    public static final String DEFAULT_PREFIX = "ja-attachments";
    public static final Region DEFAULT_REGION = Region.US_EAST_1;
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30L);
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

    public static Builder builder(String bucket) {
        return new Builder(bucket);
    }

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

    public String bucket() {
        return bucket;
    }

    public String prefix() {
        return prefix;
    }

    public Region region() {
        return region;
    }

    public URI endpointOverride() {
        return endpointOverride;
    }

    public boolean forcePathStyle() {
        return forcePathStyle;
    }

    public String accessKeyId() {
        return accessKeyId;
    }

    public String secretAccessKey() {
        return secretAccessKey;
    }

    public boolean hasStaticCredentials() {
        return accessKeyId != null && secretAccessKey != null;
    }

    public Duration requestTimeout() {
        return requestTimeout;
    }

    public long maxObjectBytes() {
        return maxObjectBytes;
    }

    private static String validateBucket(String value) {
        Objects.requireNonNull(value, "bucket");
        if (value.isBlank()) {
            throw new IllegalArgumentException("bucket cannot be blank");
        }
        requireTrimmedNoNul(value, "bucket");
        if (value.indexOf('/') >= 0 || value.indexOf('\\') >= 0) {
            throw new IllegalArgumentException("bucket cannot contain path separators or NUL bytes");
        }
        return value;
    }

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
        if (value.getHost() == null || value.getHost().isBlank()) {
            throw new IllegalArgumentException("endpointOverride must include a non-blank host");
        }
        if (value.getRawUserInfo() != null) {
            throw new IllegalArgumentException("endpointOverride cannot contain embedded credentials");
        }
        return value;
    }

    private static String normalizeOptionalCredential(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return requireTrimmedNoNul(value, fieldName);
    }

    private static String requireTrimmedNoNul(String value, String fieldName) {
        if (!value.equals(value.trim())) {
            throw new IllegalArgumentException(fieldName + " cannot have leading or trailing whitespace");
        }
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(fieldName + " cannot contain NUL bytes");
        }
        return value;
    }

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

    @Override
    public int hashCode() {
        return Objects.hash(bucket, prefix, region, endpointOverride, forcePathStyle,
                accessKeyId, secretAccessKey, requestTimeout, maxObjectBytes);
    }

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

    /** Mutable builder for {@link S3BlobStoreOptions}. */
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

        public Builder bucket(String value) {
            this.bucket = value;
            return this;
        }

        public Builder prefix(String value) {
            this.prefix = value;
            return this;
        }

        public Builder region(Region value) {
            this.region = value;
            return this;
        }

        public Builder region(String value) {
            Objects.requireNonNull(value, "region");
            if (value.isBlank()) {
                throw new IllegalArgumentException("region cannot be blank");
            }
            this.region = Region.of(value);
            return this;
        }

        public Builder endpointOverride(URI value) {
            this.endpointOverride = value;
            return this;
        }

        public Builder forcePathStyle(boolean value) {
            this.forcePathStyle = value;
            return this;
        }

        public Builder accessKeyId(String value) {
            this.accessKeyId = value;
            return this;
        }

        public Builder secretAccessKey(String value) {
            this.secretAccessKey = value;
            return this;
        }

        public Builder requestTimeout(Duration value) {
            this.requestTimeout = value;
            return this;
        }

        public Builder maxObjectBytes(long value) {
            this.maxObjectBytes = value;
            return this;
        }

        public S3BlobStoreOptions build() {
            return new S3BlobStoreOptions(this);
        }
    }
}
