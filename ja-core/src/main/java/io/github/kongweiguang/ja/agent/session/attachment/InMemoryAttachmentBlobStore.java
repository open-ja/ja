/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.session.attachment;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link AttachmentBlobStore} enforcing strict {@link SessionKey} isolation
 * and defensive byte-array copying.
 *
 * <p>Intended as a zero-dependency default store for local runtimes, tests, and single-process
 * deployments that do not configure external object storage. Every {@link #put} and {@link #get}
 * copies payloads so callers mutating returned or supplied arrays cannot corrupt stored blobs.
 *
 * @author kongweiguang
 */
public final class InMemoryAttachmentBlobStore implements AttachmentBlobStore {
    private static final String KEY_PREFIX = "mem/";
    private static final int MAX_STORAGE_KEY_LENGTH = 512;

    private final ConcurrentHashMap<SessionKey, ConcurrentHashMap<String, byte[]>> sessions =
            new ConcurrentHashMap<>();

    /** Creates an empty thread-safe in-memory attachment blob store. */
    public InMemoryAttachmentBlobStore() {
    }

    /**
     * Copies {@code content} into the owning session partition and returns an opaque key.
     *
     * @throws IllegalArgumentException if the derived storage key exceeds 512 characters
     */
    @Override
    public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(content, "content");
        String storageKey = KEY_PREFIX + ref.attachmentId();
        validateStorageKey(storageKey);
        byte[] copy = Arrays.copyOf(content, content.length);
        sessions.computeIfAbsent(sessionKey, ignored -> new ConcurrentHashMap<>())
                .put(storageKey, copy);
        return storageKey;
    }

    /** Returns a defensive copy of stored bytes scoped strictly to {@code sessionKey}. */
    @Override
    public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        validateStorageKey(storageKey);
        ConcurrentHashMap<String, byte[]> bucket = sessions.get(sessionKey);
        if (bucket == null) {
            return Optional.empty();
        }
        byte[] stored = bucket.get(storageKey);
        if (stored == null) {
            return Optional.empty();
        }
        return Optional.of(Arrays.copyOf(stored, stored.length));
    }

    /**
     * Computes the deterministic {@code mem/{objectId}} key matching {@link #put}.
     *
     * <p>Returns {@link Optional#empty()} when {@code objectId} is blank, contains path traversal
     * or separator characters, or produces a key exceeding the schema's 512-character ceiling.
     */
    @Override
    public Optional<String> resolveStorageKey(SessionKey sessionKey, String objectId) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(objectId, "objectId");
        if (objectId.isBlank()
                || objectId.contains("/")
                || objectId.contains("\\")
                || objectId.contains("..")) {
            return Optional.empty();
        }
        String storageKey = KEY_PREFIX + objectId;
        if (storageKey.length() > MAX_STORAGE_KEY_LENGTH) {
            return Optional.empty();
        }
        return Optional.of(storageKey);
    }

    /** Deletes one object under {@code sessionKey}, treating missing keys as an idempotent no-op. */
    @Override
    public void delete(SessionKey sessionKey, String storageKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        validateStorageKey(storageKey);
        ConcurrentHashMap<String, byte[]> bucket = sessions.get(sessionKey);
        if (bucket != null) {
            bucket.remove(storageKey);
        }
    }

    /**
     * Deletes every object in {@code sessionKey}'s partition whose logical object id starts with
     * {@code objectIdPrefix}, without affecting sibling objects, sessions, users, or tenants.
     */
    @Override
    public void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(objectIdPrefix, "objectIdPrefix");
        if (objectIdPrefix.isBlank()
                || objectIdPrefix.contains("/")
                || objectIdPrefix.contains("\\")
                || objectIdPrefix.contains("..")) {
            throw new IllegalArgumentException("Invalid objectIdPrefix: " + objectIdPrefix);
        }
        ConcurrentHashMap<String, byte[]> bucket = sessions.get(sessionKey);
        if (bucket == null) {
            return;
        }
        String fullPrefix = KEY_PREFIX + objectIdPrefix;
        bucket.keySet().removeIf(key -> key.startsWith(fullPrefix));
    }

    /** Deletes every object owned by {@code sessionKey} without affecting sibling sessions. */
    @Override
    public void deleteSession(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        sessions.remove(sessionKey);
    }

    /** Clears all in-memory session partitions idempotently. */
    @Override
    public void close() {
        sessions.clear();
    }

    /** Enforces non-blank storage keys within the schema's 512-character ceiling. */
    private static void validateStorageKey(String storageKey) {
        Objects.requireNonNull(storageKey, "storageKey");
        if (storageKey.isBlank()) {
            throw new IllegalArgumentException("storageKey cannot be blank");
        }
        if (storageKey.length() > MAX_STORAGE_KEY_LENGTH) {
            throw new IllegalArgumentException(
                    "storageKey length cannot exceed " + MAX_STORAGE_KEY_LENGTH);
        }
    }
}
