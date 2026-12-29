/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.delivery.ModelRouteResolver.PrimaryRouteSpec;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.solon.properties.JaProperties;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies the Solon {@link ModelRouteResolver} adapter delegates to core routing and rejects
 * obsolete endpoint properties during property binding.
 *
 * @author kongweiguang
 */
class ModelRouteResolverTest {
    /** Delegates primary, summary, and explicit-key credential resolution to core parity. */
    @Test
    void delegatesRoutingToCoreResolver() {
        JaProperties.ModelProperties model = new JaProperties.ModelProperties();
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

        JaProperties.CompactionProperties.SummaryProperties summary =
                new JaProperties.CompactionProperties.SummaryProperties();
        summary.setModelName("gpt-4.1-mini");
        ModelRef resolvedSummary = ModelRouteResolver.resolveSummary(summary, resolved);
        assertThat(resolvedSummary.model()).isEqualTo("gpt-4.1-mini");
        assertThat(resolvedSummary.endpoint()).isEqualTo(resolved.endpoint());
        assertThat(resolvedSummary.credentialId()).isEqualTo(resolved.credentialId());

        JaProperties.ModelProperties inlineKey = new JaProperties.ModelProperties();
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
            JaProperties.ModelProperties model = new JaProperties.ModelProperties();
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
        JaProperties.ModelProperties withApiKey = new JaProperties.ModelProperties();
        withApiKey.setName("local-model");
        withApiKey.setAnonymous(true);
        withApiKey.setApiKey("sk-should-fail");
        assertThatThrownBy(() -> ModelRouteResolver.resolvePrimary(withApiKey))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ModelRouteResolver.explicitCredentialId(withApiKey))
                .isInstanceOf(IllegalArgumentException.class);

        JaProperties.ModelProperties withCredId = new JaProperties.ModelProperties();
        withCredId.setName("local-model");
        withCredId.setAnonymous(true);
        withCredId.setCredentialId("OPENAI_API_KEY");
        assertThatThrownBy(() -> ModelRouteResolver.resolvePrimary(withCredId))
                .isInstanceOf(IllegalArgumentException.class);

        JaProperties.CompactionProperties.SummaryProperties summaryConflict =
                new JaProperties.CompactionProperties.SummaryProperties();
        summaryConflict.setModelAnonymous(true);
        summaryConflict.setModelCredentialId("OTHER_KEY");
        ModelRef primary = ModelRef.mock("primary");
        assertThatThrownBy(() -> ModelRouteResolver.resolveSummary(summaryConflict, primary))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** Binds anonymous flags from Props into RuntimeSettings and skips inline-key binding. */
    @Test
    void bindsAnonymousFlagsAndDoesNotBindCredentialInAutoConfig() throws Exception {
        Props props = new Props();
        props.setProperty("ja.agent.model.provider", "local-ollama");
        props.setProperty("ja.agent.model.name", "llama3");
        props.setProperty("ja.agent.model.base-url", "http://localhost:11434/v1");
        props.setProperty("ja.agent.model.anonymous", "true");
        props.setProperty("ja.agent.compaction.summary.model-anonymous", "true");

        JaProperties bound = JaProperties.bind(props);
        assertThat(bound.getModel().isAnonymous()).isTrue();
        assertThat(bound.getCompaction().getSummary().isModelAnonymous()).isTrue();
        RuntimeSettings settings = bound.toRuntimeSettings();
        assertThat(settings.provider()).isEqualTo("local-ollama");
        assertThat(settings.anonymous()).isTrue();
        assertThat(settings.credentialId()).isNull();

        AppContext ctx = new AppContext();
        ctx.cfg().putAll(props);
        Deque<AutoCloseable> owned = new ArrayDeque<>();
        try {
            JaAutoConfiguration.initialize(ctx, owned);
            CredentialResolver resolver = ctx.getBean(CredentialResolver.class);
            assertThat(resolver.resolve(ModelRef.ANONYMOUS_CREDENTIAL_ID))
                    .isEqualTo(Optional.empty());
        } finally {
            while (!owned.isEmpty()) {
                owned.pop().close();
            }
        }
    }

    /** Verifies explicit credential id wins over inline API key and official origin defaults. */
    @Test
    void inlineKeyPrecedenceMatchesCore() {
        JaProperties.ModelProperties explicit = new JaProperties.ModelProperties();
        explicit.setName("gpt-4.1");
        explicit.setApiKey("sk-inline");
        explicit.setCredentialId("CUSTOM_CRED_ID");
        assertThat(ModelRouteResolver.explicitCredentialId(explicit)).isEqualTo("CUSTOM_CRED_ID");
        assertThat(ModelRouteResolver.resolvePrimary(explicit).credentialId())
                .isEqualTo("CUSTOM_CRED_ID");

        JaProperties.ModelProperties inlineOnly = new JaProperties.ModelProperties();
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
        JaProperties.ModelProperties primaryProps = new JaProperties.ModelProperties();
        primaryProps.setApi(ModelApi.OPENAI_COMPLETIONS);
        primaryProps.setName("gpt-4.1");
        primaryProps.setBaseUrl("https://proxy.internal/v1");
        primaryProps.setAnonymous(true);
        ModelRef primaryAnon = ModelRouteResolver.resolvePrimary(primaryProps);

        JaProperties.CompactionProperties.SummaryProperties sameOrigin =
                new JaProperties.CompactionProperties.SummaryProperties();
        sameOrigin.setModelName("gpt-4.1-mini");
        assertThat(ModelRouteResolver.resolveSummary(sameOrigin, primaryAnon).credentialId())
                .isEqualTo(ModelRef.ANONYMOUS_CREDENTIAL_ID);

        JaProperties.CompactionProperties.SummaryProperties crossOrigin =
                new JaProperties.CompactionProperties.SummaryProperties();
        crossOrigin.setModelName("gpt-4.1-mini");
        crossOrigin.setModelBaseUrl("https://other.internal/v1");
        assertThat(ModelRouteResolver.resolveSummary(crossOrigin, primaryAnon).credentialId())
                .isNull();

        JaProperties.CompactionProperties.SummaryProperties crossProtocol =
                new JaProperties.CompactionProperties.SummaryProperties();
        crossProtocol.setModelApi(ModelApi.ANTHROPIC_MESSAGES);
        crossProtocol.setModelName("claude-3-5-haiku");
        assertThat(ModelRouteResolver.resolveSummary(crossProtocol, primaryAnon).credentialId())
                .isEqualTo("ANTHROPIC_API_KEY");

        ModelRef geminiOpaque = ModelRouteResolver.resolvePrimary(geminiOpaqueProps());
        JaProperties.CompactionProperties.SummaryProperties unchangedGemini =
                new JaProperties.CompactionProperties.SummaryProperties();
        unchangedGemini.setModelName("gemini-2.5-flash");
        assertThat(ModelRouteResolver.resolveSummary(unchangedGemini, geminiOpaque).endpoint())
                .isEqualTo(geminiOpaque.endpoint());

        JaProperties.CompactionProperties.SummaryProperties changedGemini =
                new JaProperties.CompactionProperties.SummaryProperties();
        changedGemini.setModelName("gemini-2.5-pro");
        assertThatThrownBy(() -> ModelRouteResolver.resolveSummary(changedGemini, geminiOpaque))
                .isInstanceOf(io.github.kongweiguang.ja.ai.error.JaException.class)
                .hasMessageContaining("opaque Gemini endpoint");
    }

    /** Fails fast during {@link JaProperties#bindPrefix(Props)} for removed keys, even when blank. */
    @Test
    void rejectsObsoleteRoutingPropertiesViaBindPrefix() {
        List<String> relativeKeys = List.of(
                "model.endpoint",
                "compaction.summary.model-endpoint",
                "compaction.summary.modelEndpoint");
        List<String> values = List.of("https://api.deepseek.com/v1", "", "   ");
        for (String relativeKey : relativeKeys) {
            String fullKey = "ja.agent." + relativeKey;
            String replacement = relativeKey.startsWith("compaction.summary.")
                    ? "ja.agent.compaction.summary.model-base-url"
                    : "ja.agent.model.base-url";
            for (String value : values) {
                Props scoped = new Props();
                scoped.setProperty(relativeKey, value);
                assertThatThrownBy(() -> JaProperties.bindPrefix(scoped))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Property '" + fullKey + "' was removed in Ja 1.0; use '"
                                + replacement + "' instead");
            }
        }
    }

    /** Fails fast during {@link JaProperties#bind(Props)} for removed keys, even when blank. */
    @Test
    void rejectsObsoleteRoutingPropertiesAtStartup() {
        List<String> obsolete = List.of(
                "ja.agent.model.endpoint",
                "ja.agent.compaction.summary.model-endpoint",
                "ja.agent.compaction.summary.modelEndpoint");
        List<String> values = List.of("https://api.deepseek.com/v1", "", "   ");
        for (String key : obsolete) {
            String replacement = key.startsWith("ja.agent.compaction.summary.")
                    ? "ja.agent.compaction.summary.model-base-url"
                    : "ja.agent.model.base-url";
            for (String value : values) {
                Props props = new Props();
                props.setProperty(key, value);
                assertThatThrownBy(() -> JaProperties.bind(props))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Property '" + key + "' was removed in Ja 1.0; use '"
                                + replacement + "' instead");
            }
        }
    }

    private static JaProperties.ModelProperties geminiOpaqueProps() {
        JaProperties.ModelProperties props = new JaProperties.ModelProperties();
        props.setApi(ModelApi.GOOGLE_GEMINI);
        props.setName("gemini-2.5-flash");
        props.setBaseUrl("https://proxy.internal/gemini/opaque-action:streamGenerateContent");
        props.setAnonymous(true);
        return props;
    }
}
