/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver.PrimaryRouteSpec;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.starter.common.properties.JaCompactionProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaModelProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Verifies the Spring Boot {@link ModelRouteResolver} adapter delegates to core routing.
 *
 * @author kongweiguang
 */
class ModelRouteResolverTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JaAutoConfiguration.class));

    /** Delegates primary, summary, and explicit-key credential resolution to core parity. */
    @Test
    void delegatesRoutingToCoreResolver() {
        JaModelProperties model = new JaModelProperties();
        model.setProvider("custom");
        model.setApi(ModelApi.OPENAI_COMPLETIONS);
        model.setName("gpt-4.1");
        model.setBaseUrl("https://proxy.internal/v1");
        ModelRef resolved = ModelRouteResolver.resolvePrimary(model);

        ModelRef expected = io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver
                .resolvePrimary(new PrimaryRouteSpec(
                        ModelApi.OPENAI_COMPLETIONS,
                        "custom",
                        "gpt-4.1",
                        "https://proxy.internal/v1",
                        null,
                        false,
                        false));
        assertThat(resolved).isEqualTo(expected);
        assertThat(resolved.endpoint())
                .isEqualTo(URI.create("https://proxy.internal/v1/chat/completions"));
        assertThat(resolved.capabilities()).isEqualTo(ModelCapabilities.conservative());

        JaCompactionProperties.SummaryProperties summary =
                new JaCompactionProperties.SummaryProperties();
        summary.setModelName("gpt-4.1-mini");
        ModelRef resolvedSummary = ModelRouteResolver.resolveSummary(summary, resolved);
        assertThat(resolvedSummary.model()).isEqualTo("gpt-4.1-mini");
        assertThat(resolvedSummary.endpoint()).isEqualTo(resolved.endpoint());
        assertThat(resolvedSummary.credentialId()).isEqualTo(resolved.credentialId());

        JaModelProperties inlineKey = new JaModelProperties();
        inlineKey.setName("gpt-4.1");
        inlineKey.setApiKey("sk-official-secret");
        String explicitId = ModelRouteResolver.explicitCredentialId(inlineKey);
        assertThat(explicitId).isEqualTo(ModelRouteResolver.EXPLICIT_API_KEY_CREDENTIAL_ID);
        assertThat(ModelRouteResolver.resolvePrimary(inlineKey).credentialId())
                .isEqualTo(explicitId);
    }

    /** Resolves anonymous routes across all four built-in protocols without credentials. */
    @Test
    void resolvesAnonymousRoutesAcrossAllFourProtocols() {
        List<String> apis = List.of(
                ModelApi.OPENAI_COMPLETIONS,
                ModelApi.OPENAI_RESPONSES,
                ModelApi.ANTHROPIC_MESSAGES,
                ModelApi.GOOGLE_GEMINI);
        for (String api : apis) {
            JaModelProperties model = new JaModelProperties();
            model.setApi(api);
            model.setName(ModelApi.GOOGLE_GEMINI.equals(api) ? "gemini-2.5-flash" : "local-model");
            model.setBaseUrl("http://localhost:8080/v1");
            model.setAnonymous(true);

            ModelRef resolved = ModelRouteResolver.resolvePrimary(model);
            assertThat(resolved.credentialId()).isEqualTo(ModelRef.ANONYMOUS_CREDENTIAL_ID);
            assertThat(ModelRouteResolver.explicitCredentialId(model))
                    .isEqualTo(ModelRef.ANONYMOUS_CREDENTIAL_ID);
        }
    }

    /** Rejects contradictory anonymous plus inline key or explicit credential id combinations. */
    @Test
    void rejectsContradictoryAnonymousCredentialCombinations() {
        JaModelProperties withApiKey = new JaModelProperties();
        withApiKey.setName("local-model");
        withApiKey.setAnonymous(true);
        withApiKey.setApiKey("sk-should-fail");
        assertThatThrownBy(() -> ModelRouteResolver.resolvePrimary(withApiKey))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ModelRouteResolver.explicitCredentialId(withApiKey))
                .isInstanceOf(IllegalArgumentException.class);

        JaModelProperties withCredId = new JaModelProperties();
        withCredId.setName("local-model");
        withCredId.setAnonymous(true);
        withCredId.setCredentialId("OPENAI_API_KEY");
        assertThatThrownBy(() -> ModelRouteResolver.resolvePrimary(withCredId))
                .isInstanceOf(IllegalArgumentException.class);

        JaCompactionProperties.SummaryProperties summaryConflict =
                new JaCompactionProperties.SummaryProperties();
        summaryConflict.setModelAnonymous(true);
        summaryConflict.setModelCredentialId("OTHER_KEY");
        ModelRef primary = ModelRef.mock("primary");
        assertThatThrownBy(() -> ModelRouteResolver.resolveSummary(summaryConflict, primary))
                .isInstanceOf(IllegalArgumentException.class);

        contextRunner
                .withPropertyValues(
                        "ja.agent.model.name=local-model",
                        "ja.agent.model.anonymous=true",
                        "ja.agent.model.api-key=sk-should-fail")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalArgumentException.class);
                });
    }

    /** Verifies anonymous auto-config does not bind inline keys onto {@code ja:anonymous}. */
    @Test
    void anonymousAutoConfigDoesNotBindCredential() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.model.provider=local-ollama",
                        "ja.agent.model.name=llama3",
                        "ja.agent.model.base-url=http://localhost:11434/v1",
                        "ja.agent.model.anonymous=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    CredentialResolver resolver = context.getBean(CredentialResolver.class);
                    assertThat(resolver.resolve(ModelRef.ANONYMOUS_CREDENTIAL_ID))
                            .isEqualTo(Optional.empty());
                    JaProperties props = context.getBean(JaProperties.class);
                    assertThat(props.getModel().isAnonymous()).isTrue();
                    RuntimeSettings settings = props.toRuntimeSettings();
                    assertThat(settings.provider()).isEqualTo("local-ollama");
                    assertThat(settings.anonymous()).isTrue();
                    assertThat(settings.credentialId()).isNull();
                });
    }

    /** Verifies explicit credential id wins over inline API key and official origin defaults. */
    @Test
    void inlineKeyPrecedenceMatchesCore() {
        JaModelProperties explicit = new JaModelProperties();
        explicit.setName("gpt-4.1");
        explicit.setApiKey("sk-inline");
        explicit.setCredentialId("CUSTOM_CRED_ID");
        assertThat(ModelRouteResolver.explicitCredentialId(explicit)).isEqualTo("CUSTOM_CRED_ID");
        assertThat(ModelRouteResolver.resolvePrimary(explicit).credentialId())
                .isEqualTo("CUSTOM_CRED_ID");

        JaModelProperties inlineOnly = new JaModelProperties();
        inlineOnly.setName("gpt-4.1");
        inlineOnly.setApiKey("sk-inline");
        assertThat(ModelRouteResolver.explicitCredentialId(inlineOnly))
                .isEqualTo(ModelRouteResolver.EXPLICIT_API_KEY_CREDENTIAL_ID);
        assertThat(ModelRouteResolver.resolvePrimary(inlineOnly).credentialId())
                .isEqualTo(ModelRouteResolver.EXPLICIT_API_KEY_CREDENTIAL_ID);
    }

    /** Verifies same-origin, cross-origin, cross-protocol, anonymous, and opaque Gemini summary routes. */
    @Test
    void resolvesSummaryRoutesAcrossOriginProtocolAnonymousAndOpaqueGemini() {
        JaModelProperties primaryProps = new JaModelProperties();
        primaryProps.setApi(ModelApi.OPENAI_COMPLETIONS);
        primaryProps.setName("gpt-4.1");
        primaryProps.setBaseUrl("https://proxy.internal/v1");
        primaryProps.setAnonymous(true);
        ModelRef primaryAnon = ModelRouteResolver.resolvePrimary(primaryProps);

        JaCompactionProperties.SummaryProperties sameOrigin =
                new JaCompactionProperties.SummaryProperties();
        sameOrigin.setModelName("gpt-4.1-mini");
        assertThat(ModelRouteResolver.resolveSummary(sameOrigin, primaryAnon).credentialId())
                .isEqualTo(ModelRef.ANONYMOUS_CREDENTIAL_ID);

        JaCompactionProperties.SummaryProperties crossOrigin =
                new JaCompactionProperties.SummaryProperties();
        crossOrigin.setModelName("gpt-4.1-mini");
        crossOrigin.setModelBaseUrl("https://other.internal/v1");
        assertThat(ModelRouteResolver.resolveSummary(crossOrigin, primaryAnon).credentialId())
                .isNull();

        JaCompactionProperties.SummaryProperties crossProtocol =
                new JaCompactionProperties.SummaryProperties();
        crossProtocol.setModelApi(ModelApi.ANTHROPIC_MESSAGES);
        crossProtocol.setModelName("claude-3-5-haiku");
        assertThat(ModelRouteResolver.resolveSummary(crossProtocol, primaryAnon).credentialId())
                .isEqualTo("ANTHROPIC_API_KEY");

        ModelRef geminiOpaque = ModelRouteResolver.resolvePrimary(geminiOpaqueProps());
        JaCompactionProperties.SummaryProperties unchangedGemini =
                new JaCompactionProperties.SummaryProperties();
        unchangedGemini.setModelName("gemini-2.5-flash");
        assertThat(ModelRouteResolver.resolveSummary(unchangedGemini, geminiOpaque).endpoint())
                .isEqualTo(geminiOpaque.endpoint());

        JaCompactionProperties.SummaryProperties changedGemini =
                new JaCompactionProperties.SummaryProperties();
        changedGemini.setModelName("gemini-2.5-pro");
        assertThatThrownBy(() -> ModelRouteResolver.resolveSummary(changedGemini, geminiOpaque))
                .isInstanceOf(io.github.kongweiguang.ja.ai.error.JaException.class)
                .hasMessageContaining("opaque Gemini endpoint");
    }

    private static JaModelProperties geminiOpaqueProps() {
        JaModelProperties props = new JaModelProperties();
        props.setApi(ModelApi.GOOGLE_GEMINI);
        props.setName("gemini-2.5-flash");
        props.setBaseUrl("https://proxy.internal/gemini/opaque-action:streamGenerateContent");
        props.setAnonymous(true);
        return props;
    }
}
