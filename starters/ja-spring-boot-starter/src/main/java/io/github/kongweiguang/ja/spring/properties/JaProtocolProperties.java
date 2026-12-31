/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * External Spring Boot configuration for optional wire protocol adapters bound under
 * {@code ja.agent.protocol.*}.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent.protocol")
public class JaProtocolProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaProtocolPropertiesBase {
}
