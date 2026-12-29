/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.session.attachment;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Optional;

/**
 * Externalizable binary storage SPI for session-scoped attachment payloads.
 *
 * <p>Implementations own durable byte storage behind an opaque {@code storageKey} so primary
 * session stores (such as JDBC tables) can offload large media blobs to S3-compatible object
 * storage without storing binary payloads inline in every row. Every operation accepts the owning
 * {@link SessionKey} so backends can enforce strict tenant, user, and session isolation.
 *
 * <p>When {@link #isInline()} returns {@code true}, the primary store keeps binary bytes inline
 * instead of delegating {@link #put(SessionKey, AttachmentRef, byte[])} to this store.
 *
 * @author kongweiguang
 */
public interface AttachmentBlobStore extends AutoCloseable {
    /**
     * Reports whether attachment payloads stay inline in the primary session store table.
     *
     * <p>Callers such as {@code JdbcAttachmentDao} check this flag before invoking {@link #put}
     * so inline deployments persist raw bytes directly without double-buffering or inventing
     * synthetic storage keys.
     *
     * @return {@code true} when payloads are stored inline; {@code false} for external stores
     */
    default boolean isInline() {
        return false;
    }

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
     * Deletes one attachment object owned by {@code sessionKey}.
     *
     * <p>Implementations must treat missing objects as an idempotent success.
     *
     * @param sessionKey owning tenant, user, and session identity
     * @param storageKey opaque storage key previously returned by {@link #put}
     */
    void delete(SessionKey sessionKey, String storageKey);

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
