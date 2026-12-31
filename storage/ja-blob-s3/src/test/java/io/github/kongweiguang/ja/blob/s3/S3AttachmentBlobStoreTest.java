/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.blob.s3;

import io.github.kongweiguang.ja.blob.s3.internal.S3AttachmentKeyLayout;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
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
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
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
 * Unit tests for {@link S3AttachmentBlobStore}, {@link S3AttachmentKeyLayout}, and
 * {@link S3BlobStoreOptions} using an in-memory {@link S3Client} proxy.
 *
 * @author kongweiguang
 */
class S3AttachmentBlobStoreTest {
    private static final SessionKey SESSION_A = new SessionKey("tenant-a", "user-1", "session-1");
    private static final SessionKey SESSION_B = new SessionKey("tenant-b", "user-1", "session-1");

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

    /** Verifies oversized S3 responses abort the stream immediately without buffering past limit. */
    @Test
    void getAbortsStreamWhenActualBytesExceedMaxObjectBytes() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket")
                .maxObjectBytes(1024L)
                .build();
        byte[] payload = "ok".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-big.bin", "application/octet-stream", payload);
        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            String key = store.put(SESSION_A, ref, payload);
            stub.contentLengthOverride = 2048L;
            assertThrows(JaException.class, () -> store.get(SESSION_A, key));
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

    @Test
    void resolveStorageKeyMatchesPutRejectsUnsafeSegmentsAndSupportsCrossNodeToolOutputs() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket")
                .prefix("ja-out")
                .build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] payload = "s3-det".getBytes(StandardCharsets.UTF_8);
            String putKey = store.put(SESSION_A, refFor("att-s3.txt", "text/plain", payload), payload);
            assertEquals(Optional.of(putKey), store.resolveStorageKey(SESSION_A, "att-s3.txt"));

            for (String unsafe : new String[] {"", "   ", "../etc/passwd", "a/b", "a\\b", "..", "."}) {
                assertEquals(Optional.empty(), store.resolveStorageKey(SESSION_A, unsafe));
            }
            assertThrows(NullPointerException.class, () -> store.resolveStorageKey(null, "ok"));
            assertThrows(NullPointerException.class, () -> store.resolveStorageKey(SESSION_A, null));

            BlobToolOutputStore nodeA = new BlobToolOutputStore(store);
            BlobToolOutputStore nodeB = new BlobToolOutputStore(store);
            String content = "row-1\nRow-2 match\nrow-3\nROW-4 match";
            StoredToolOutputRef first = nodeA.save(SESSION_A, "run-1", "call-1", "shell", content);
            nodeA.save(SESSION_A, "run-1", "call-2", "shell", "second");
            nodeA.save(SESSION_A, "run-1", "call-3", "shell", "third");

            // nodeB reads & searches statelessly directly from S3 with zero shared local index.
            assertEquals(4, stub.objects.size());
            ToolOutputSlice page = nodeB.readLines(SESSION_A, first.outputId(), 2, 2).orElseThrow();
            assertEquals("Row-2 match\nrow-3", page.content());
            assertEquals(4, page.totalLines());
            assertEquals(content.getBytes(StandardCharsets.UTF_8).length, page.totalBytes());
            ToolOutputSlice hits = nodeB.search(SESSION_A, first.outputId(), "match", 5).orElseThrow();
            assertEquals(2, hits.matchCount());

            assertTrue(nodeB.readLines(SESSION_B, first.outputId(), 1, 5).isEmpty());
            assertTrue(nodeB.search(SESSION_B, first.outputId(), "match", 5).isEmpty());
            assertTrue(nodeB.readLines(SESSION_A, "../etc/passwd", 1, 5).isEmpty());
            assertTrue(nodeB.readLines(SESSION_A, "  ", 1, 5).isEmpty());

            store.close();
            assertThrows(IllegalStateException.class, () -> store.resolveStorageKey(SESSION_A, "ok"));
        }
    }

    @Test
    void deleteByPrefixIsIsolatedPaginatedAndRejectsUnsafePrefixes() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        stub.listPageSize = 400;
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket").build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] payload = "prefix".getBytes(StandardCharsets.UTF_8);
            for (int index = 0; index < 1005; index++) {
                store.put(SESSION_A, refFor("out-" + index, "text/plain", payload), payload);
            }
            String attKey = store.put(SESSION_A, refFor("att-keep", "application/octet-stream", payload), payload);
            String otherOutKey = store.put(SESSION_B, refFor("out-keep", "text/plain", payload), payload);

            // Non-matching prefix succeeds idempotently without touching any object.
            store.deleteByPrefix(SESSION_A, "none-");
            assertEquals(1007, stub.objects.size());

            store.deleteByPrefix(SESSION_A, "out-");
            assertEquals(2, stub.objects.size());
            assertTrue(stub.objects.containsKey(attKey));
            assertTrue(stub.objects.containsKey(otherOutKey));
            assertTrue(stub.deleteBatchCallCount.get() >= 2);

            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, ""));
            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, "../escape"));
            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, "out/sub"));
            assertThrows(IllegalArgumentException.class, () -> store.deleteByPrefix(SESSION_A, "out\\sub"));
            assertThrows(NullPointerException.class, () -> store.deleteByPrefix(null, "out-"));
            assertThrows(NullPointerException.class, () -> store.deleteByPrefix(SESSION_A, null));

            store.close();
            assertThrows(IllegalStateException.class, () -> store.deleteByPrefix(SESSION_A, "out-"));
        }
    }

    @Test
    void putAndGetVerifySha256IntegrityAndGetEnforcesMaxObjectBytes() {
        InMemoryS3Stub stub = new InMemoryS3Stub();
        S3BlobStoreOptions options = S3BlobStoreOptions.builder("test-bucket")
                .maxObjectBytes(16L)
                .build();

        try (S3AttachmentBlobStore store = new S3AttachmentBlobStore(stub.client(), options)) {
            byte[] valid = "integrity-ok".getBytes(StandardCharsets.UTF_8);
            AttachmentRef wrongHash = new AttachmentRef(
                    "bad-hash", MediaModality.TEXT_DOCUMENT, "text/plain", "bad-hash", valid.length,
                    "0".repeat(64));
            assertThrows(IllegalArgumentException.class, () -> store.put(SESSION_A, wrongHash, valid));
            assertTrue(stub.objects.isEmpty());

            String key = store.put(SESSION_A, refFor("doc-ok", "text/plain", valid), valid);

            // Corrupt stored bytes while keeping original ja-sha256 metadata.
            StoredObject original = stub.objects.get(key);
            byte[] tampered = valid.clone();
            tampered[0] ^= 0x5A;
            stub.objects.put(key, new StoredObject(tampered, original.contentType, original.metadata));
            JaException hashMismatch = assertThrows(JaException.class, () -> store.get(SESSION_A, key));
            assertTrue(hashMismatch.getMessage().contains("SHA-256"));

            // Exceed maxObjectBytes via actual stored payload length.
            byte[] oversized = "01234567890123456789".getBytes(StandardCharsets.UTF_8);
            stub.objects.put(key, new StoredObject(
                    oversized, original.contentType, Map.of(S3AttachmentBlobStore.SHA256_METADATA_KEY, sha256Hex(oversized))));
            JaException tooLarge = assertThrows(JaException.class, () -> store.get(SESSION_A, key));
            assertTrue(tooLarge.getMessage().contains("maxObjectBytes"));

            // Exceed maxObjectBytes via reported contentLength header.
            stub.objects.put(key, original);
            stub.contentLengthOverride = 100L;
            JaException headerTooLarge = assertThrows(JaException.class, () -> store.get(SESSION_A, key));
            assertTrue(headerTooLarge.getMessage().contains("maxObjectBytes"));
        }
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
        Long contentLengthOverride;
        RuntimeException putException;

        S3Client client() {
            InvocationHandler handler = (proxy, method, args) -> switch (method.getName()) {
                case "putObject" -> handlePut((PutObjectRequest) args[0], (RequestBody) args[1]);
                case "getObject" -> handleGet((GetObjectRequest) args[0]);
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

        private ResponseInputStream<GetObjectResponse> handleGet(GetObjectRequest request) {
            if (throw404OnGet) {
                throw S3Exception.builder().statusCode(404).message("Not Found").build();
            }
            StoredObject stored = objects.get(request.key());
            if (stored == null) {
                throw NoSuchKeyException.builder().statusCode(404).message("NoSuchKey").build();
            }
            GetObjectResponse response = GetObjectResponse.builder()
                    .contentType(stored.contentType)
                    .contentLength(contentLengthOverride != null ? contentLengthOverride : (long) stored.bytes.length)
                    .metadata(stored.metadata)
                    .build();
            InputStream stream = new ByteArrayInputStream(stored.bytes.clone());
            return new ResponseInputStream<>(response, AbortableInputStream.create(stream));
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
