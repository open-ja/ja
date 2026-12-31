/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.blob.s3;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.blob.s3.internal.S3AttachmentKeyLayout;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * S3-compatible {@link AttachmentBlobStore} powered by AWS SDK v2 and {@link UrlConnectionHttpClient}.
 *
 * <p>Objects are partitioned under {@link S3AttachmentKeyLayout} with ownership validated on reads
 * and deletes. Surfaced failures pass through {@link SensitiveDataSanitizer#sanitize(String)} and
 * never chain raw SDK exceptions.
 *
 * @author kongweiguang
 */
public final class S3AttachmentBlobStore implements AttachmentBlobStore {
    static final String SHA256_METADATA_KEY = "ja-sha256";
    static final int MAX_BATCH_DELETE_KEYS = 1000;

    private static final Logger LOG = LoggerFactory.getLogger(S3AttachmentBlobStore.class);
    private static final int HTTP_NOT_FOUND = 404;

    private final S3Client s3Client;
    private final SdkHttpClient ownedHttpClient;
    private final AutoCloseable ownedCredentialsProvider;
    private final S3BlobStoreOptions options;
    private final S3AttachmentKeyLayout keyLayout;
    private final boolean ownsClient;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /** Creates a store building and owning its {@link S3Client}, HTTP client, and credentials provider. */
    public S3AttachmentBlobStore(S3BlobStoreOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        this.keyLayout = new S3AttachmentKeyLayout(options.prefix());
        OwnedClientBundle bundle = buildClient(options);
        this.s3Client = bundle.client();
        this.ownedHttpClient = bundle.httpClient();
        this.ownedCredentialsProvider = bundle.credentialsProvider();
        this.ownsClient = true;
    }

    /** Creates a store wrapping a caller-owned {@link S3Client} (never closed by {@link #close()}). */
    public S3AttachmentBlobStore(S3Client s3Client, S3BlobStoreOptions options) {
        this.s3Client = Objects.requireNonNull(s3Client, "s3Client");
        this.ownedHttpClient = null;
        this.ownedCredentialsProvider = null;
        this.options = Objects.requireNonNull(options, "options");
        this.keyLayout = new S3AttachmentKeyLayout(options.prefix());
        this.ownsClient = false;
    }

    @Override
    public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(content, "content");
        if (content.length > options.maxObjectBytes()) {
            throw new IllegalArgumentException(
                    "Attachment payload size " + content.length + " exceeds maxObjectBytes " + options.maxObjectBytes());
        }
        if (content.length != ref.sizeBytes()) {
            throw new IllegalArgumentException(
                    "Attachment payload length " + content.length + " does not match declared sizeBytes " + ref.sizeBytes());
        }
        String actualSha256 = S3AttachmentKeyLayout.sha256Hex(content);
        if (!actualSha256.equalsIgnoreCase(ref.sha256())) {
            throw new IllegalArgumentException("Attachment payload SHA-256 digest does not match declared metadata");
        }
        String storageKey = keyLayout.objectKey(sessionKey, ref.attachmentId());
        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(options.bucket())
                .key(storageKey)
                .contentType(ref.mimeType())
                .contentLength((long) content.length)
                .metadata(Map.of(SHA256_METADATA_KEY, actualSha256))
                .build();
        try {
            // RequestBody.fromBytes already copies internally; avoid a redundant clone of large payloads.
            s3Client.putObject(request, RequestBody.fromBytes(content));
            return storageKey;
        } catch (SdkException error) {
            throw sanitizedFailure("put", storageKey, error);
        }
    }

    @Override
    public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
        ensureOpen();
        keyLayout.validateOwnership(sessionKey, storageKey);
        GetObjectRequest request = GetObjectRequest.builder().bucket(options.bucket()).key(storageKey).build();
        try (ResponseInputStream<GetObjectResponse> response = s3Client.getObject(request)) {
            GetObjectResponse metadata = response.response();
            Long declaredLength = metadata == null ? null : metadata.contentLength();
            if (declaredLength != null && declaredLength > options.maxObjectBytes()) {
                response.abort();
                throw JaException.invalidAttachment("Stored attachment blob exceeds maxObjectBytes: " + declaredLength);
            }
            byte[] bytes = readBounded(response, options.maxObjectBytes());
            String expectedSha256 = findMetadataValueIgnoreCase(metadata, SHA256_METADATA_KEY);
            if (expectedSha256 != null && !expectedSha256.isBlank()
                    && !S3AttachmentKeyLayout.sha256Hex(bytes).equalsIgnoreCase(expectedSha256.trim())) {
                throw JaException.invalidAttachment("Stored attachment SHA-256 digest does not match persisted metadata");
            }
            return Optional.of(bytes);
        } catch (IOException error) {
            throw new IllegalStateException(
                    "S3 get stream read failed for bucket=" + options.bucket()
                            + ", key=" + storageKey + ": "
                            + SensitiveDataSanitizer.sanitizeDiagnostic(error.getMessage(), 160));
        } catch (NoSuchKeyException missing) {
            return Optional.empty();
        } catch (S3Exception error) {
            if (error.statusCode() == HTTP_NOT_FOUND) {
                return Optional.empty();
            }
            throw sanitizedFailure("get", storageKey, error);
        } catch (SdkException error) {
            throw sanitizedFailure("get", storageKey, error);
        }
    }

    @Override
    public Optional<String> resolveStorageKey(SessionKey sessionKey, String objectId) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(objectId, "objectId");
        try {
            return Optional.of(keyLayout.objectKey(sessionKey, objectId));
        } catch (IllegalArgumentException | SecurityException invalid) {
            return Optional.empty();
        }
    }

    @Override
    public void delete(SessionKey sessionKey, String storageKey) {
        ensureOpen();
        keyLayout.validateOwnership(sessionKey, storageKey);
        try {
            s3Client.deleteObject(DeleteObjectRequest.builder().bucket(options.bucket()).key(storageKey).build());
        } catch (NoSuchKeyException missing) {
            // Idempotent delete.
        } catch (S3Exception error) {
            if (error.statusCode() != HTTP_NOT_FOUND) {
                throw sanitizedFailure("delete", storageKey, error);
            }
        } catch (SdkException error) {
            throw sanitizedFailure("delete", storageKey, error);
        }
    }

    @Override
    public void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix) {
        ensureOpen();
        Objects.requireNonNull(sessionKey, "sessionKey");
        String safePrefix = S3AttachmentKeyLayout.validateObjectIdPrefix(objectIdPrefix);
        deleteAllUnderPrefix(keyLayout.sessionPrefix(sessionKey) + safePrefix, "deleteByPrefix");
    }

    @Override
    public void deleteSession(SessionKey sessionKey) {
        ensureOpen();
        deleteAllUnderPrefix(keyLayout.sessionPrefix(sessionKey), "listSession");
    }

    /** Paginates and deletes every object strictly starting with {@code prefix} in bounded batches. */
    private void deleteAllUnderPrefix(String prefix, String listOperation) {
        String continuationToken = null;
        while (true) {
            ListObjectsV2Request.Builder listBuilder = ListObjectsV2Request.builder()
                    .bucket(options.bucket())
                    .prefix(prefix)
                    .maxKeys(MAX_BATCH_DELETE_KEYS);
            if (continuationToken != null) {
                listBuilder.continuationToken(continuationToken);
            }
            ListObjectsV2Response page;
            try {
                page = s3Client.listObjectsV2(listBuilder.build());
            } catch (SdkException error) {
                throw sanitizedFailure(listOperation, prefix, error);
            }
            List<ObjectIdentifier> identifiers = collectOwnedIdentifiers(page.contents(), prefix);
            deleteInBatches(prefix, identifiers);
            if (!Boolean.TRUE.equals(page.isTruncated())) {
                break;
            }
            if (!identifiers.isEmpty()) {
                // Re-list from the start after deleting so offset-based servers never skip shifted keys.
                continuationToken = null;
                continue;
            }
            String nextToken = page.nextContinuationToken();
            if (nextToken == null || nextToken.isBlank() || nextToken.equals(continuationToken)) {
                throw new IllegalStateException(
                        "S3 listObjectsV2 reported truncated results without a progressing continuation token");
            }
            continuationToken = nextToken;
        }
    }

    private static String findMetadataValueIgnoreCase(GetObjectResponse response, String key) {
        if (response == null || !response.hasMetadata()) {
            return null;
        }
        Map<String, String> metadata = response.metadata();
        String direct = metadata.get(key);
        if (direct != null) {
            return direct;
        }
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /** Streams at most {@code maxBytes} from S3, aborting the underlying response immediately on overflow. */
    private static byte[] readBounded(ResponseInputStream<GetObjectResponse> stream, long maxBytes)
            throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream((int) Math.min(Math.max(maxBytes, 0L), 8192L));
        byte[] chunk = new byte[8192];
        long totalRead = 0L;
        int read;
        while ((read = stream.read(chunk)) >= 0) {
            totalRead += read;
            if (totalRead > maxBytes) {
                stream.abort();
                throw JaException.invalidAttachment("Stored attachment blob exceeds maxObjectBytes: " + totalRead);
            }
            buffer.write(chunk, 0, read);
        }
        return buffer.toByteArray();
    }

    /** Releases internally constructed AWS SDK resources once; leaves caller-owned clients open. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true) || !ownsClient) {
            return;
        }
        RuntimeException failure = null;
        failure = closeResource(s3Client, null, failure);
        failure = closeResource(ownedHttpClient, null, failure);
        failure = closeResource(ownedCredentialsProvider, "Failed to close S3 credentials provider", failure);
        if (failure != null) {
            throw failure;
        }
    }

    private static RuntimeException closeResource(
            AutoCloseable resource, String wrapMessage, RuntimeException existing) {
        if (resource == null) {
            return existing;
        }
        try {
            resource.close();
            return existing;
        } catch (Exception error) {
            RuntimeException runtime = error instanceof RuntimeException rt
                    ? rt
                    : new IllegalStateException(wrapMessage == null ? "Failed to close S3 resource" : wrapMessage, error);
            if (existing == null) {
                return runtime;
            }
            existing.addSuppressed(runtime);
            return existing;
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("S3AttachmentBlobStore is closed");
        }
    }

    private static List<ObjectIdentifier> collectOwnedIdentifiers(List<S3Object> objects, String prefix) {
        if (objects == null || objects.isEmpty()) {
            return List.of();
        }
        List<ObjectIdentifier> identifiers = new ArrayList<>(objects.size());
        for (S3Object object : objects) {
            if (object != null && object.key() != null && !object.key().isBlank() && object.key().startsWith(prefix)) {
                identifiers.add(ObjectIdentifier.builder().key(object.key()).build());
            }
        }
        return identifiers;
    }

    private void deleteInBatches(String prefix, List<ObjectIdentifier> identifiers) {
        for (int start = 0; start < identifiers.size(); start += MAX_BATCH_DELETE_KEYS) {
            List<ObjectIdentifier> batch = identifiers.subList(start, Math.min(start + MAX_BATCH_DELETE_KEYS, identifiers.size()));
            DeleteObjectsRequest request = DeleteObjectsRequest.builder()
                    .bucket(options.bucket())
                    .delete(Delete.builder().objects(batch).quiet(true).build())
                    .build();
            DeleteObjectsResponse response;
            try {
                response = s3Client.deleteObjects(request);
            } catch (SdkException error) {
                throw sanitizedFailure("deleteSessionBatch", prefix, error);
            }
            if (response != null && response.hasErrors() && !response.errors().isEmpty()) {
                String summary = summarizeDeleteErrors(response.errors());
                LOG.warn("S3 batch delete reported {} error(s) for bucket={} prefix={}: {}",
                        response.errors().size(), options.bucket(), prefix, summary);
                throw new IllegalStateException(
                        "S3 deleteObjects failed for " + response.errors().size() + " object(s): " + summary);
            }
        }
    }

    private static String summarizeDeleteErrors(List<S3Error> errors) {
        int limit = Math.min(errors.size(), 5);
        StringBuilder summary = new StringBuilder();
        for (int index = 0; index < limit; index++) {
            S3Error error = errors.get(index);
            if (index > 0) {
                summary.append("; ");
            }
            summary.append(error.code() == null ? "unknown" : error.code());
            String message = error.message() == null ? "" : SensitiveDataSanitizer.sanitizeDiagnostic(error.message(), 160);
            if (message != null && !message.isBlank()) {
                summary.append(": ").append(message);
            }
        }
        return summary.toString();
    }

    private IllegalStateException sanitizedFailure(String operation, String targetKey, SdkException error) {
        String rawMessage = error.getMessage();
        String sanitizedMessage = rawMessage == null || rawMessage.isBlank()
                ? error.getClass().getSimpleName()
                : SensitiveDataSanitizer.sanitize(rawMessage);
        String detail = "S3 " + operation + " failed for bucket=" + options.bucket()
                + ", key=" + targetKey + ": " + sanitizedMessage;
        LOG.warn("{}", detail);
        return new IllegalStateException(detail);
    }

    private record OwnedClientBundle(
            S3Client client, SdkHttpClient httpClient, AutoCloseable credentialsProvider) {
    }

    private static OwnedClientBundle buildClient(S3BlobStoreOptions options) {
        SdkHttpClient httpClient = UrlConnectionHttpClient.builder()
                .connectionTimeout(options.requestTimeout())
                .socketTimeout(options.requestTimeout())
                .build();
        AwsCredentialsProvider credentialsProvider = null;
        try {
            credentialsProvider = options.hasStaticCredentials()
                    ? StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(options.accessKeyId(), options.secretAccessKey()))
                    : DefaultCredentialsProvider.create();
            S3ClientBuilder builder = S3Client.builder()
                    .httpClient(httpClient)
                    .region(options.region())
                    .credentialsProvider(credentialsProvider)
                    .overrideConfiguration(ClientOverrideConfiguration.builder()
                            .apiCallTimeout(options.requestTimeout())
                            .build())
                    .serviceConfiguration(S3Configuration.builder()
                            .pathStyleAccessEnabled(options.forcePathStyle())
                            .build());
            if (options.endpointOverride() != null) {
                builder.endpointOverride(options.endpointOverride());
            }
            AutoCloseable closeableCredentials = credentialsProvider instanceof AutoCloseable c ? c : null;
            return new OwnedClientBundle(builder.build(), httpClient, closeableCredentials);
        } catch (RuntimeException error) {
            if (credentialsProvider instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception ignored) {
                    // Best-effort cleanup on construction failure.
                }
            }
            httpClient.close();
            String message = error.getMessage() == null
                    ? error.getClass().getSimpleName()
                    : SensitiveDataSanitizer.sanitize(error.getMessage());
            throw new IllegalStateException("Failed to initialize S3Client: " + message);
        }
    }
}
