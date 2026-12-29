/* SPDX-License-Identifier: Apache-2.0 */
/**
 * Optional Redis-backed distributed extensions for {@code ja-core}.
 *
 * <p>Provides cross-node {@link io.github.kongweiguang.ja.agent.delivery.LiveEventChannel}
 * streaming fan-out and atomic Lua-scripted
 * {@link io.github.kongweiguang.ja.agent.governance.ExecutionAdmission} without pulling Spring,
 * Solon, or Netty onto the classpath.
 *
 * @author kongweiguang
 */
package io.github.kongweiguang.ja.redis;
