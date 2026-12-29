/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.util.Optional;

/**
 * Storage port for offloading oversized tool outputs outside model context.
 *
 * <p>Every read and search operation MUST enforce strict {@link SessionKey} tenant, user, and
 * session isolation and return {@link Optional#empty()} when the entry does not exist or belongs
 * to a different session partition.
 *
 * @author kongweiguang
 */
public interface ToolOutputStore {
    /**
     * Persists full textual tool output under the owning session partition.
     *
     * @param sessionKey owning tenant-, user-, and session-scoped key
     * @param runId run identifier which produced the output
     * @param toolCallId provider-assigned tool-call identifier
     * @param toolName name of the producing tool
     * @param content full textual output to store
     * @return immutable reference carrying exact byte/line statistics
     */
    StoredToolOutputRef save(
            SessionKey sessionKey, String runId, String toolCallId, String toolName, String content);

    /**
     * Reads a 1-indexed page of lines from a stored output owned by {@code sessionKey}.
     *
     * @param sessionKey caller session partition used for ownership verification
     * @param outputId identifier returned by {@link #save}
     * @param startLine 1-indexed starting line number
     * @param maxLines maximum number of lines to return
     * @return matching slice, or empty if absent or owned by another session
     */
    Optional<ToolOutputSlice> readLines(
            SessionKey sessionKey, String outputId, int startLine, int maxLines);

    /**
     * Performs a case-insensitive literal substring search within a stored output owned by
     * {@code sessionKey}.
     *
     * @param sessionKey caller session partition used for ownership verification
     * @param outputId identifier returned by {@link #save}
     * @param query non-empty literal substring to match
     * @param maxMatches maximum number of matching lines to include in the returned content
     * @return search slice, or empty if absent or owned by another session
     */
    Optional<ToolOutputSlice> search(
            SessionKey sessionKey, String outputId, String query, int maxMatches);

    /**
     * Deletes all stored outputs belonging to {@code sessionKey}.
     *
     * @param sessionKey session partition to purge
     */
    void deleteBySession(SessionKey sessionKey);
}
