/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.starter.common.autoconfigure.ModelRouteResolverSupport;
import io.github.kongweiguang.ja.starter.common.properties.JaCompactionProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaModelProperties;

/**
 * Thin Spring Boot adapter delegating primary and summary route resolution to
 * {@link ModelRouteResolverSupport}.
 *
 * @author kongweiguang
 */
final class ModelRouteResolver {
    /** Forwarded route-scoped credential id for explicit inline API keys. */
    static final String EXPLICIT_API_KEY_CREDENTIAL_ID =
            ModelRouteResolverSupport.EXPLICIT_API_KEY_CREDENTIAL_ID;

    private ModelRouteResolver() {
    }

    /** Resolves the primary model reference from bound Spring Boot model properties. */
    static ModelRef resolvePrimary(JaModelProperties model) {
        return ModelRouteResolverSupport.resolvePrimary(model);
    }

    /** Resolves the optional dedicated summary route against the resolved primary model. */
    static ModelRef resolveSummary(
            JaCompactionProperties.SummaryProperties summary,
            ModelRef primaryModel) {
        return ModelRouteResolverSupport.resolveSummary(summary, primaryModel);
    }

    /** Resolves the credential id for an explicit inline API key with core parity. */
    static String explicitCredentialId(JaModelProperties model) {
        return ModelRouteResolverSupport.explicitCredentialId(model);
    }
}
