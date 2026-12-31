/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.error.JaException;

/**
 * Security policy governing inbound multimodal media URLs and inline base64 payloads.
 *
 * <p>Defaults are intentionally fail-closed ({@code allowRemoteMediaUrls = false}) to protect
 * server-side deployments against SSRF via untrusted client image or document URLs while capping
 * decoded inline base64 payloads at 20 MiB.
 *
 * <p><strong>Security note:</strong> {@link ProtocolMediaGuard} applies minimal baseline checks
 * (HTTP(S) scheme, no userinfo/zone IDs/empty labels, and rejecting obvious local/private addresses
 * via JDK {@code InetAddress}). When {@code allowRemoteMediaUrls = true}, supply a custom
 * {@link MediaUrlPolicy} for enterprise SSRF firewalling, DNS pinning, and redirect validation.
 *
 * @author kongweiguang
 * @param allowRemoteMediaUrls whether {@code http://} and {@code https://} media URLs are permitted
 * @param maxInlineBytes strictly positive maximum decoded size in bytes for inline data payloads
 */
public record ProtocolMediaPolicy(boolean allowRemoteMediaUrls, long maxInlineBytes) {
    /** Default inline payload ceiling (20 MiB). */
    public static final long DEFAULT_MAX_INLINE_BYTES = 20L * 1024L * 1024L;

    /** Rejects non-positive inline byte limits at policy construction time. */
    public ProtocolMediaPolicy {
        if (maxInlineBytes <= 0L) {
            throw JaException.invalidArgument("maxInlineBytes must be positive");
        }
    }

    /** Returns the fail-closed default policy disallowing remote media URLs with a 20 MiB cap. */
    public static ProtocolMediaPolicy defaults() {
        return new ProtocolMediaPolicy(false, DEFAULT_MAX_INLINE_BYTES);
    }
}
