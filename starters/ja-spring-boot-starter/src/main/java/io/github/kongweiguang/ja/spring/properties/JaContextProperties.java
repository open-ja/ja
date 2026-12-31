/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * External Spring Boot configuration for per-turn context assembly bound under
 * {@code ja.agent.context.*}.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent.context")
public class JaContextProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaContextPropertiesBase {
}
