/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.session.attachment;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Optional;

/**
 * Externalizable binary storage SPI for session-scoped attachment payloads.
 *
 * <p>Implementations own binary byte storage behind an opaque {@code storageKey} so primary
 * session stores (such as JDBC tables) can offload media blobs to object storage or an in-memory
 * store without coupling storage callers to inline binary columns. Every operation accepts the
 * owning {@link SessionKey} so backends can enforce strict tenant, user, and session isolation.
 *
 * @author kongweiguang
 */
public interface AttachmentBlobStore extends AutoCloseable {
    /**
     * Persists the raw attachment bytes under the owning session partition.
     *
     * @param sessionKey owning tenant, user, and session identity
     * @param ref validated attachment metadata reference
     * @param content raw decoded payload bytes
     * @return opaque backend storage key scoped to {@code sessionKey}
     */
    String put(SessionKey sessionKey, AttachmentRef ref, byte[] content);

    /**
     * Loads raw attachment bytes for a storage key owned by {@code sessionKey}.
     *
     * @param sessionKey owning tenant, user, and session identity
     * @param storageKey opaque storage key previously returned by {@link #put}
     * @return stored bytes, or {@link Optional#empty()} when the object does not exist
     */
    Optional<byte[]> get(SessionKey sessionKey, String storageKey);

    /**
     * Computes the deterministic storage key that {@link #put} assigns for
     * {@code (sessionKey, objectId)}, enabling stateless cross-node lookup without a shared
     * in-memory index.
     *
     * <p>Implementations must return {@link Optional#empty()} when {@code objectId} is invalid for
     * the backend's key layout (such as blank, overlong, or containing traversal segments) rather
     * than throwing.
     *
     * @param sessionKey owning tenant, user, and session identity
     * @param objectId logical object identifier (such as {@link AttachmentRef#attachmentId()})
     * @return deterministic storage key, or {@link Optional#empty()} when invalid
     */
    Optional<String> resolveStorageKey(SessionKey sessionKey, String objectId);

    /**
     * Deletes one attachment object owned by {@code sessionKey}.
     *
     * <p>Implementations must treat missing objects as an idempotent success.
     *
     * @param sessionKey owning tenant, user, and session identity
     * @param storageKey opaque storage key previously returned by {@link #put}
     */
    void delete(SessionKey sessionKey, String storageKey);

    /**
     * Deletes every object owned by {@code sessionKey} whose logical object identifier starts with
     * {@code objectIdPrefix}, leaving sibling objects, sessions, users, and tenants untouched.
     *
     * <p>Enables stateless prefix cleanup (for example {@code "out-"} tool outputs) when sharing
     * one blob store with session media attachments.
     *
     * @param sessionKey owning tenant, user, and session identity
     * @param objectIdPrefix non-blank prefix matching logical object identifiers to remove
     */
    void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix);

    /**
     * Deletes every attachment object belonging to {@code sessionKey}.
     *
     * <p>Implementations must handle empty sessions idempotently and avoid affecting sibling
     * sessions, users, or tenants.
     *
     * @param sessionKey owning tenant, user, and session identity
     */
    void deleteSession(SessionKey sessionKey);

    /** Releases any underlying network or client resources owned by this store. */
    @Override
    default void close() {
    }
}
