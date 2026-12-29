/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.session.attachment;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for {@link InMemoryAttachmentBlobStore} verifying isolation, defensive copying,
 * validation, and idempotent cleanup.
 *
 * @author kongweiguang
 */
class InMemoryAttachmentBlobStoreTest {
    private static final SessionKey SESSION_A = new SessionKey("t1", "u1", "s1");
    private static final SessionKey SESSION_B = new SessionKey("t1", "u1", "s2");
    private static final SessionKey OTHER_TENANT = new SessionKey("t2", "u1", "s1");

    @Test
    void roundTripAndDefensiveCopyPreventMutationCorruption() {
        byte[] original = "hello-blob".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-1", original);
        try (InMemoryAttachmentBlobStore store = new InMemoryAttachmentBlobStore()) {
            String key = store.put(SESSION_A, ref, original);
            assertEquals("mem/att-1", key);
            assertTrue(key.length() <= 512);

            original[0] = 'X';
            byte[] firstRead = store.get(SESSION_A, key).orElseThrow();
            assertArrayEquals("hello-blob".getBytes(StandardCharsets.UTF_8), firstRead);

            firstRead[0] = 'Z';
            byte[] secondRead = store.get(SESSION_A, key).orElseThrow();
            assertArrayEquals("hello-blob".getBytes(StandardCharsets.UTF_8), secondRead);
        }
    }

    @Test
    void enforcesStrictSessionAndTenantIsolation() {
        byte[] payload = "secret".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-iso", payload);
        try (InMemoryAttachmentBlobStore store = new InMemoryAttachmentBlobStore()) {
            String key = store.put(SESSION_A, ref, payload);
            assertEquals(Optional.empty(), store.get(SESSION_B, key));
            assertEquals(Optional.empty(), store.get(OTHER_TENANT, key));

            store.delete(SESSION_B, key);
            store.delete(OTHER_TENANT, key);
            assertArrayEquals(payload, store.get(SESSION_A, key).orElseThrow());

            store.deleteSession(SESSION_B);
            assertArrayEquals(payload, store.get(SESSION_A, key).orElseThrow());
        }
    }

    @Test
    void deleteDeleteSessionAndCloseAreIdempotent() {
        byte[] payloadA = "payload-a".getBytes(StandardCharsets.UTF_8);
        byte[] payloadB = "payload-b".getBytes(StandardCharsets.UTF_8);
        InMemoryAttachmentBlobStore store = new InMemoryAttachmentBlobStore();

        String keyA = store.put(SESSION_A, refFor("a", payloadA), payloadA);
        String keyB = store.put(SESSION_B, refFor("b", payloadB), payloadB);

        store.delete(SESSION_A, keyA);
        store.delete(SESSION_A, keyA);
        store.delete(SESSION_A, "mem/missing");
        assertTrue(store.get(SESSION_A, keyA).isEmpty());
        assertArrayEquals(payloadB, store.get(SESSION_B, keyB).orElseThrow());

        store.deleteSession(SESSION_B);
        store.deleteSession(SESSION_B);
        store.deleteSession(OTHER_TENANT);
        assertTrue(store.get(SESSION_B, keyB).isEmpty());

        store.close();
        store.close();
    }

    @Test
    void rejectsInvalidArguments() {
        byte[] payload = "ok".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-ok", payload);
        try (InMemoryAttachmentBlobStore store = new InMemoryAttachmentBlobStore()) {
            assertThrows(NullPointerException.class, () -> store.put(null, ref, payload));
            assertThrows(NullPointerException.class, () -> store.put(SESSION_A, null, payload));
            assertThrows(NullPointerException.class, () -> store.put(SESSION_A, ref, null));
            assertThrows(NullPointerException.class, () -> store.get(null, "mem/x"));
            assertThrows(NullPointerException.class, () -> store.get(SESSION_A, null));
            assertThrows(IllegalArgumentException.class, () -> store.get(SESSION_A, " "));
            assertThrows(IllegalArgumentException.class, () -> store.delete(SESSION_A, ""));
            String overlong = "k".repeat(513);
            assertThrows(IllegalArgumentException.class, () -> store.get(SESSION_A, overlong));
            assertThrows(IllegalArgumentException.class, () -> store.delete(SESSION_A, overlong));
            assertThrows(NullPointerException.class, () -> store.resolveStorageKey(null, "att-ok"));
            assertThrows(NullPointerException.class, () -> store.resolveStorageKey(SESSION_A, null));
        }
    }

    @Test
    void resolveStorageKeyMatchesPutAndRejectsBlankOrOverlongKeys() {
        byte[] payload = "deterministic".getBytes(StandardCharsets.UTF_8);
        AttachmentRef ref = refFor("att-det", payload);
        try (InMemoryAttachmentBlobStore store = new InMemoryAttachmentBlobStore()) {
            String putKey = store.put(SESSION_A, ref, payload);
            assertEquals(Optional.of(putKey), store.resolveStorageKey(SESSION_A, "att-det"));
            assertEquals(Optional.empty(), store.resolveStorageKey(SESSION_A, ""));
            assertEquals(Optional.empty(), store.resolveStorageKey(SESSION_A, "   "));
            assertEquals(Optional.empty(), store.resolveStorageKey(SESSION_A, "k".repeat(509)));
            assertEquals(
                    Optional.of("mem/" + "k".repeat(508)),
                    store.resolveStorageKey(SESSION_A, "k".repeat(508)));
        }
    }

    private static AttachmentRef refFor(String id, byte[] content) {
        return new AttachmentRef(
                id,
                MediaModality.TEXT_DOCUMENT,
                "text/plain",
                id + ".txt",
                content.length,
                sha256Hex(content));
    }

    private static String sha256Hex(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required", error);
        }
    }
}
