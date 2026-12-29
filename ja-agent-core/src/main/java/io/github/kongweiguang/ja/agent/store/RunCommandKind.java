/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store;

/**
 * Discriminator for durable per-run control commands queued through {@link RunExecutionStore}.
 *
 * @author kongweiguang
 */
public enum RunCommandKind {
    /** Inner-loop steering message injected before the next model turn inside an active run. */
    STEER,
    /** Outer-loop follow-up message processed after the current turn settles. */
    FOLLOW_UP,
    /** Cooperative pause request persisted for cross-node execution control. */
    PAUSE,
    /** Cooperative resume request pairing with a prior {@link #PAUSE} command. */
    RESUME
}
