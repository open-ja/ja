/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.blob.s3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.InlineAttachmentBlobStore;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * Unit tests for {@link S3AttachmentBlobStore}, {@link S3AttachmentKeyLayout},
 * {@link S3BlobStoreOptions}, and {@link InlineAttachmentBlobStore} using an in-memory
 * {@link S3Client} proxy.
 *
 * @author kongweiguang
 */
class S3AttachmentBlobStoreTest {
    private static final SessionKey SESSION_A = new SessionKey("tenant-a", "user-1", "session-1");
    private static final SessionKey SESSION_B = new SessionKey("tenant-b", "user-1", "session-1");

    @Test
    void inlineBlobStoreSignalsInlineAndRejectsDirectPut() {
        InlineAttachmentBlobStore inline = InlineAttachmentBlobStore.instance();
        byte[] payload = "inline".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-inline", "text/plain", payload);

        assertTrue(inline.isInline());
        assertThrows(UnsupportedOperationException.class, () -> inline.put(SESSION_A, ref, payload));
        assertEquals(Optional.empty(), inline.get(SESSION_A, "any-key"));
        inline.delete(SESSION_A, "any-key");
        inline.deleteSession(SESSION_A);
    }

    @Test
    void putGetAndDeleteRoundTripPreservesContentTypeAndSha256Metadata() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket")
                .prefix("custom/prefix")
                .region(Region.US_WEST_2)
                .build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] payload = "hello s3 attachments".getBytes(StandardCharsets.UTF_8);
            AttachmentRef ref = refFor("att-01.bin", "application/octet-stream", payload);

            String key = store.put(SESSION_A, ref, payload);
            assertTrue(key.startsWith("custom/prefix/"));
            assertTrue(key.endsWith("/att-01.bin"));
            assertFalse(key.contains("tenant-a"));

            StoredObject stored = stub.objects.get(key);
            assertEquals("application/octet-stream", stored.contentType);
            assertEquals(ref.sha256(), stored.metadata.get(S3AttachmentBlobStore.SHA256_METADATA_KEY));

            Optional<byte[]> loaded = store.get(SESSION_A, key);
            assertTrue(loaded.isPresent());
            assertArrayEquals(payload, loaded.get());

            store.delete(SESSION_A, key);
            assertEquals(Optional.empty(), store.get(SESSION_A, key));
            // Second delete is idempotent.
            store.delete(SESSION_A, key);
        }
    }

    @Test
    void missingKeyAndHttp404ReturnEmptyOptional() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket").build();
        S3AttachmentKeyLayout layout = new S3AttachmentKeyLayout(options.prefix());
        String missingKey = layout.objectKey(SESSION_A, "does-not-exist");

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            assertEquals(Optional.empty(), store.get(SESSION_A, missingKey));
        }

        stub.throw404OnGet = true;
        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            assertEquals(Optional.empty(), store.get(SESSION_A, missingKey));
        }
    }

    @Test
    void crossTenantGetAndDeleteAreRejected() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket").build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] payload = "secret".getBytes(StandardCharsets.UTF_8);
            String keyA = store.put(SESSION_A, refFor("att-secret", "text/plain", payload), payload);

            assertThrows(SecurityException.class, () -> store.get(SESSION_B, keyA));
            assertThrows(SecurityException.class, () -> store.delete(SESSION_B, keyA));
            assertTrue(store.get(SESSION_A, keyA).isPresent());
        }
    }

    @Test
    void deleteSessionPaginatesBeyond1000ObjectsWithoutAffectingOtherTenants() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        stub.listPageSize = 400;
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket").build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] payload = "x".getBytes(StandardCharsets.UTF_8);
            for (int index = 0; index < 1205; index++) {
                store.put(SESSION_A, refFor("att-" + index, "text/plain", payload), payload);
            }
            String otherKey = store.put(SESSION_B, refFor("att-keep", "text/plain", payload), payload);

            store.deleteSession(SESSION_A);

            assertEquals(1, stub.objects.size());
            assertTrue(stub.objects.containsKey(otherKey));
            assertTrue(stub.listCallCount.get() >= 4);
        }
    }

    @Test
    void deleteSessionBatchesUpTo1000KeysAndSurfacesPartialErrors() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        stub.listPageSize = 1500;
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket").build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] payload = "y".getBytes(StandardCharsets.UTF_8);
            for (int index = 0; index < 1005; index++) {
                store.put(SESSION_A, refFor("bulk-" + index, "text/plain", payload), payload);
            }
            store.deleteSession(SESSION_A);
            assertTrue(stub.objects.isEmpty());
            assertTrue(stub.maxDeleteBatchSize.get() <= S3AttachmentBlobStore.MAX_BATCH_DELETE_KEYS);
            assertEquals(2, stub.deleteBatchCallCount.get());

            store.put(SESSION_A, refFor("fail-1", "text/plain", payload), payload);
            stub.failDeleteObjectsWithError = true;
            IllegalStateException error = assertThrows(
                    IllegalStateException.class, () -> store.deleteSession(SESSION_A));
            assertTrue(error.getMessage().contains("AccessDenied"));
            assertFalse(error.getMessage().contains("leak-me"));
            assertTrue(error.getMessage().contains("[redacted]"));
        }
    }

    @Test
    void keyLayoutRejectsPathTraversalAndCrossPartitionKeys() {
        S3AttachmentKeyLayout layout = new S3AttachmentKeyLayout("ja-attachments");
        assertThrows(IllegalArgumentException.class, () -> layout.objectKey(SESSION_A, "../escape"));
        assertThrows(IllegalArgumentException.class, () -> layout.objectKey(SESSION_A, "a/b"));
        assertThrows(IllegalArgumentException.class, () -> layout.objectKey(SESSION_A, "a\\b"));
        assertThrows(IllegalArgumentException.class, () -> layout.objectKey(SESSION_A, "."));
        assertThrows(IllegalArgumentException.class, () -> layout.objectKey(SESSION_A, ".."));
        assertThrows(IllegalArgumentException.class, () -> new S3AttachmentKeyLayout("a/../b"));

        String prefix = layout.sessionPrefix(SESSION_A);
        assertThrows(SecurityException.class, () -> layout.validateOwnership(SESSION_A, prefix));
        assertThrows(SecurityException.class, () -> layout.validateOwnership(SESSION_A, prefix + "sub/att"));
        assertThrows(SecurityException.class, () -> layout.validateOwnership(SESSION_A, prefix + "../att"));
    }

    @Test
    void putEnforcesMaxObjectBytesAndDeclaredSize() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket")
                .maxObjectBytes(5L)
                .build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] tooLarge = "123456".getBytes(StandardCharsets.UTF_8);
            AttachmentRef largeRef = refFor("att-big", "text/plain", tooLarge);
            assertThrows(IllegalArgumentException.class, () -> store.put(SESSION_A, largeRef, tooLarge));

            byte[] mismatch = "1234".getBytes(StandardCharsets.UTF_8);
            assertThrows(IllegalArgumentException.class, () -> store.put(SESSION_A, largeRef, mismatch));
            assertTrue(stub.objects.isEmpty());
        }
    }

    @Test
    void optionsValidateEndpointForcePathStyleAndRedactCredentialsInToString() {
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("my-bucket")
                .region("ap-southeast-1")
                .endpointOverride(URI.create("https://minio.internal:9000"))
                .forcePathStyle(true)
                .accessKeyId("AKIAEXAMPLEKEYID")
                .secretAccessKey("SuperSecretValue12345")
                .requestTimeout(Duration.ofSeconds(10L))
                .maxObjectBytes(1024L)
                .build();

        assertTrue(options.forcePathStyle());
        assertTrue(options.hasStaticCredentials());
        assertEquals(URI.create("https://minio.internal:9000"), options.endpointOverride());
        assertEquals(Region.AP_SOUTHEAST_1, options.region());

        String text = options.toString();
        assertFalse(text.contains("AKIAEXAMPLEKEYID"));
        assertFalse(text.contains("SuperSecretValue12345"));
        assertTrue(text.contains("credentialsMode=static"));

        assertThrows(IllegalArgumentException.class, () -> S3BlobStoreOptions.builder("my-bucket")
                .accessKeyId("only-access-key")
                .build());
        assertThrows(IllegalArgumentException.class, () -> S3BlobStoreOptions.builder("my-bucket")
                .endpointOverride(URI.create("ftp://minio.internal"))
                .build());
        assertThrows(IllegalArgumentException.class, () -> S3BlobStoreOptions.builder("my-bucket")
                .endpointOverride(URI.create("https://user:pass@minio.internal"))
                .build());

        S3BlobStoreOptions blankCreds = S3BlobStoreOptions.builder("my-bucket")
                .accessKeyId("   ")
                .secretAccessKey("")
                .build();
        assertFalse(blankCreds.hasStaticCredentials());
        assertTrue(blankCreds.toString().contains("credentialsMode=default-chain"));
    }

    @Test
    void sdkExceptionsAreSanitizedAndCallerOwnedClientIsNotClosed() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        stub.putException = SdkClientException.create(
                "Authorization: Bearer sk-live-secret-token secretKey=very-secret");
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket").build();

        S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options);
        byte[] payload = "ok".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-err", "text/plain", payload);

        IllegalStateException thrown = assertThrows(
                IllegalStateException.class, () -> store.put(SESSION_A, ref, payload));
        assertFalse(thrown.getMessage().contains("sk-live-secret-token"));
        assertFalse(thrown.getMessage().contains("very-secret"));
        assertTrue(thrown.getMessage().contains("[redacted]"));
        assertEquals(null, thrown.getCause());

        store.close();
        assertEquals(0, stub.closeCount.get());
        assertThrows(IllegalStateException.class, () -> store.put(SESSION_A, ref, payload));
    }

    @Test
    void ownedClientConstructorClosesSafely() {
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket")
                .region(Region.US_EAST_1)
                .endpointOverride(URI.create("http://127.0.0.1:9000"))
                .forcePathStyle(true)
                .accessKeyId("test-access")
                .secretAccessKey("test-secret")
                .build();
        S3AttachmentBlobStore store = new S3AttachmentBlobStore(options);
        store.close();
        store.close();
    }

    private static AttachmentRef refFor(String attachmentId, String mimeType, byte[] payload) {
        return new AttachmentRef(
                attachmentId,
                MediaModality.TEXT_DOCUMENT,
                mimeType,
                attachmentId,
                payload.length,
                sha256Hex(payload));
    }

    private static String sha256Hex(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private record StoredObject(byte[] bytes, String contentType, Map<String, String> metadata) {
    }

    private static final class InMemoryS3Stub {
        final Map<String, StoredObject> objects = new ConcurrentHashMap<>();
        final AtomicInteger closeCount = new AtomicInteger();
        final AtomicInteger listCallCount = new AtomicInteger();
        final AtomicInteger deleteBatchCallCount = new AtomicInteger();
        final AtomicInteger maxDeleteBatchSize = new AtomicInteger();
        int listPageSize = 1000;
        boolean throw404OnGet;
        boolean failDeleteObjectsWithError;
        RuntimeException putException;

        S3Client client() {
            InvocationHandler handler = (proxy, method, args) -> switch (method.getName()) {
                case "putObject" -> handlePut((PutObjectRequest) args[0], (RequestBody) args[1]);
                case "getObjectAsBytes" -> handleGet((GetObjectRequest) args[0]);
                case "deleteObject" -> handleDelete((DeleteObjectRequest) args[0]);
                case "listObjectsV2" -> handleList((ListObjectsV2Request) args[0]);
                case "deleteObjects" -> handleDeleteObjects((DeleteObjectsRequest) args[0]);
                case "close" -> {
                    closeCount.incrementAndGet();
                    yield null;
                }
                case "serviceName" -> "s3";
                case "toString" -> "InMemoryS3Stub";
                case "hashCode" -> System.identityHashCode(this);
                case "equals" -> proxy == args[0];
                default -> throw new UnsupportedOperationException("Unexpected S3Client call: " + method.getName());
            };
            return (S3Client) Proxy.newProxyInstance(
                    S3Client.class.getClassLoader(),
                    new Class<?>[] {S3Client.class},
                    handler);
        }

        private PutObjectResponse handlePut(PutObjectRequest request, RequestBody body) throws IOException {
            if (putException != null) {
                throw putException;
            }
            byte[] bytes = body.contentStreamProvider().newStream().readAllBytes();
            objects.put(request.key(), new StoredObject(
                    bytes,
                    request.contentType(),
                    new HashMap<>(request.metadata())));
            return PutObjectResponse.builder().build();
        }

        private ResponseBytes<GetObjectResponse> handleGet(GetObjectRequest request) {
            if (throw404OnGet) {
                throw S3Exception.builder().statusCode(404).message("Not Found").build();
            }
            StoredObject stored = objects.get(request.key());
            if (stored == null) {
                throw NoSuchKeyException.builder().statusCode(404).message("NoSuchKey").build();
            }
            GetObjectResponse response = GetObjectResponse.builder()
                    .contentType(stored.contentType)
                    .metadata(stored.metadata)
                    .build();
            return ResponseBytes.fromByteArray(response, stored.bytes.clone());
        }

        private DeleteObjectResponse handleDelete(DeleteObjectRequest request) {
            objects.remove(request.key());
            return DeleteObjectResponse.builder().build();
        }

        private ListObjectsV2Response handleList(ListObjectsV2Request request) {
            listCallCount.incrementAndGet();
            String prefix = request.prefix() == null ? "" : request.prefix();
            List<String> keys = new ArrayList<>();
            for (String key : objects.keySet()) {
                if (key.startsWith(prefix)) {
                    keys.add(key);
                }
            }
            keys.sort(Comparator.naturalOrder());
            int start = request.continuationToken() == null
                    ? 0
                    : Integer.parseInt(request.continuationToken());
            int pageSize = Math.min(listPageSize, request.maxKeys() == null ? listPageSize : request.maxKeys());
            int end = Math.min(keys.size(), start + pageSize);
            List<S3Object> contents = new ArrayList<>(Math.max(0, end - start));
            for (int index = start; index < end; index++) {
                String key = keys.get(index);
                contents.add(S3Object.builder().key(key).size((long) objects.get(key).bytes.length).build());
            }
            boolean truncated = end < keys.size();
            return ListObjectsV2Response.builder()
                    .contents(contents)
                    .isTruncated(truncated)
                    .nextContinuationToken(truncated ? Integer.toString(end) : null)
                    .build();
        }

        private DeleteObjectsResponse handleDeleteObjects(DeleteObjectsRequest request) {
            deleteBatchCallCount.incrementAndGet();
            List<ObjectIdentifier> targets = request.delete().objects();
            maxDeleteBatchSize.accumulateAndGet(targets.size(), Math::max);
            if (failDeleteObjectsWithError) {
                return DeleteObjectsResponse.builder()
                        .errors(S3Error.builder()
                                .key(targets.get(0).key())
                                .code("AccessDenied")
                                .message("secretKey=leak-me")
                                .build())
                        .build();
            }
            for (ObjectIdentifier identifier : targets) {
                objects.remove(identifier.key());
            }
            return DeleteObjectsResponse.builder().deleted(List.of()).build();
        }
    }
}
