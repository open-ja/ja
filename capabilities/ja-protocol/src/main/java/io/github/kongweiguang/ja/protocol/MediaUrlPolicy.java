/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.URI;

/**
 * Functional SPI for validating remote media URLs beyond {@link ProtocolMediaGuard}'s built-in
 * syntactic and JDK {@link java.net.InetAddress} checks.
 *
 * <p>Enterprise deployments can supply a custom policy to enforce domain allowlists, custom DNS
 * resolution, NAT64/6to4/Teredo CIDR blocking, or SSRF firewall rules without bloating the core
 * protocol guard.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface MediaUrlPolicy {

    /**
     * Validates an inbound remote media URL that has already passed baseline scheme, host, and
     * local/private address checks.
     *
     * @param url parsed remote media URI to validate
     * @throws JaException if the URL is disallowed by this policy
     */
    void validate(URI url);
}
