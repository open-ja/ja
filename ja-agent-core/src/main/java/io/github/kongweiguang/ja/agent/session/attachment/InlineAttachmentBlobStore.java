/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.session.attachment;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Objects;
import java.util.Optional;

/**
 * Zero-dependency default {@link AttachmentBlobStore} signaling inline persistence in the primary
 * session store.
 *
 * <p>{@link #isInline()} returns {@code true}, directing primary stores such as
 * {@code JdbcAttachmentDao} to persist binary bytes directly in their own attachment table.
 * Calling {@link #put(SessionKey, AttachmentRef, byte[])} directly throws
 * {@link UnsupportedOperationException} so misuse fails loudly instead of silently dropping bytes.
 *
 * @author kongweiguang
 */
public final class InlineAttachmentBlobStore implements AttachmentBlobStore {

    /** Prevents external instantiation of the stateless inline sentinel store. */
    private InlineAttachmentBlobStore() {
    }

    /** Returns a stateless {@link InlineAttachmentBlobStore} marker instance. */
    public static InlineAttachmentBlobStore instance() {
        return new InlineAttachmentBlobStore();
    }

    /** Always returns {@code true} so primary stores persist payloads inline. */
    @Override
    public boolean isInline() {
        return true;
    }

    /**
     * Rejects external writes because inline mode stores bytes in the primary session store table.
     *
     * @throws UnsupportedOperationException always, after checking arguments are non-null
     */
    @Override
    public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(content, "content");
        throw new UnsupportedOperationException(
                "InlineAttachmentBlobStore delegates payload storage to the primary store table; "
                        + "check isInline() before calling put");
    }

    /** Always returns {@link Optional#empty()} because no external blob exists in inline mode. */
    @Override
    public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        requireStorageKey(storageKey);
        return Optional.empty();
    }

    /** No-op because inline payloads are deleted together with their primary store rows. */
    @Override
    public void delete(SessionKey sessionKey, String storageKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        requireStorageKey(storageKey);
    }

    /** No-op because inline session payloads are deleted by the primary session store. */
    @Override
    public void deleteSession(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
    }

    /** Rejects missing or blank storage keys consistently with external blob stores. */
    private static String requireStorageKey(String storageKey) {
        Objects.requireNonNull(storageKey, "storageKey");
        if (storageKey.isBlank()) {
            throw new IllegalArgumentException("storageKey cannot be blank");
        }
        return storageKey;
    }
}
