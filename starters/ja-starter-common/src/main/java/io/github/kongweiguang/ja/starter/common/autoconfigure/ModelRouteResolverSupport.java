/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver;
import io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver.PrimaryRouteSpec;
import io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver.SummaryRouteSpec;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.starter.common.properties.JaCompactionPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaModelPropertiesBase;
import java.util.Objects;

/**
 * Shared adapter projecting bound starter properties into {@code ja-core}'s
 * {@link ModelRouteResolver} specifications.
 *
 * @author kongweiguang
 */
public final class ModelRouteResolverSupport {
    /** Forwarded route-scoped credential id for explicit inline API keys. */
    public static final String EXPLICIT_API_KEY_CREDENTIAL_ID =
            ModelRouteResolver.EXPLICIT_API_KEY_CREDENTIAL_ID;

    private ModelRouteResolverSupport() {
    }

    /** Resolves the primary model reference from bound starter model properties. */
    public static ModelRef resolvePrimary(JaModelPropertiesBase model) {
        return ModelRouteResolver.resolvePrimary(primarySpec(model));
    }

    /** Resolves the optional dedicated summary route against the resolved primary model. */
    public static ModelRef resolveSummary(
            JaCompactionPropertiesBase.SummaryProperties summary,
            ModelRef primaryModel) {
        return ModelRouteResolver.resolveSummary(summarySpec(summary), primaryModel);
    }

    /** Resolves the credential id for an explicit inline API key with core parity. */
    public static String explicitCredentialId(JaModelPropertiesBase model) {
        return ModelRouteResolver.explicitCredentialId(primarySpec(model));
    }

    /** Projects bound model properties into the shared primary route specification. */
    private static PrimaryRouteSpec primarySpec(JaModelPropertiesBase model) {
        Objects.requireNonNull(model, "model");
        String apiKey = model.getApiKey();
        boolean hasInlineApiKey = apiKey != null && !apiKey.isBlank();
        return new PrimaryRouteSpec(
                model.getApi(),
                model.getProvider(),
                model.getName(),
                model.getBaseUrl(),
                model.getCredentialId(),
                hasInlineApiKey,
                model.isAnonymous());
    }

    /** Projects bound summary properties into the shared summary route specification. */
    private static SummaryRouteSpec summarySpec(JaCompactionPropertiesBase.SummaryProperties summary) {
        Objects.requireNonNull(summary, "summary");
        return new SummaryRouteSpec(
                summary.getModelApi(),
                summary.getModelProvider(),
                summary.getModelName(),
                summary.getModelBaseUrl(),
                summary.getModelCredentialId(),
                summary.isModelAnonymous());
    }
}
