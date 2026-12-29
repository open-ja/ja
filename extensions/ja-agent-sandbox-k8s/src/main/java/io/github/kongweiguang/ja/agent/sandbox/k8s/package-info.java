/* SPDX-License-Identifier: Apache-2.0 */
/**
 * Kubernetes Pod-backed {@link io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxBackend}
 * isolating tenant workspaces and commands in hardened ephemeral Pods without mounting host
 * {@code docker.sock}.
 *
 * @author kongweiguang
 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;
