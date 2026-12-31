/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * External Spring Boot configuration for deferred tool search bound under
 * {@code ja.agent.tool-search.*}.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent.tool-search")
public class JaToolSearchProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaToolSearchPropertiesBase {
}
