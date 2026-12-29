/* SPDX-License-Identifier: Apache-2.0 */
/**
 * Kubernetes Pod-backed {@link io.github.kongweiguang.ja.sandbox.backend.SandboxBackend}
 * isolating tenant workspaces and commands in hardened ephemeral Pods without mounting host
 * {@code docker.sock}.
 *
 * @author kongweiguang
 */
package io.github.kongweiguang.ja.sandbox.k8s;
