/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.kongweiguang.ja.ai.model.ModelRouteSupport;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import java.time.Duration;

/**
 * Model route and optional request defaults extracted from {@link JaAgentProperties}.
 *
 * <p>Kept as a public base class extended by {@link JaAgentProperties.ModelProperties} so all
 * existing Solon binding paths, nested type names, and redacted {@code toString()} diagnostics stay
 * 100% compatible.
 *
 * @author kongweiguang
 */
public class JaModelProperties {
    private String provider;
    private String name;
    private String api = "openai-completions";
    private String baseUrl;
    private String credentialId;
    private boolean anonymous;
    private String apiKey;
    private ThinkingLevel thinkingLevel = ThinkingLevel.OFF;
    private Double temperature;
    private Integer maxTokens;
    private Duration ttftTimeout;

    /** Returns the provider identifier. */
    public String getProvider() {
        return provider;
    }

    /** Sets the provider identifier. */
    public void setProvider(String provider) {
        this.provider = provider;
    }

    /** Returns the upstream model name. */
    public String getName() {
        return name;
    }

    /** Sets the upstream model name. */
    public void setName(String name) {
        this.name = name;
    }

    /** Returns the open protocol identifier. */
    public String getApi() {
        return api;
    }

    /** Sets the open protocol identifier. */
    public void setApi(String api) {
        this.api = api;
    }

    /** Returns the optional provider base URL. */
    public String getBaseUrl() {
        return baseUrl;
    }

    /** Sets the optional provider base URL. */
    public void setBaseUrl(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    /** Returns the credential lookup id, never the credential itself. */
    public String getCredentialId() {
        return credentialId;
    }

    /** Sets the credential lookup id. */
    public void setCredentialId(String credentialId) {
        this.credentialId = credentialId;
    }

    /** Returns whether this route intentionally sends no credential. */
    public boolean isAnonymous() {
        return anonymous;
    }

    /** Sets whether this route intentionally sends no credential. */
    public void setAnonymous(boolean anonymous) {
        this.anonymous = anonymous;
    }

    /** Returns the optional local-development API key without exposing it to JSON serialization. */
    @JsonIgnore
    public String getApiKey() {
        return apiKey;
    }

    /** Sets the optional local-development API key. */
    public void setApiKey(String apiKey) {
        this.apiKey = apiKey;
    }

    /** Returns the requested reasoning level. */
    public ThinkingLevel getThinkingLevel() {
        return thinkingLevel;
    }

    /** Sets the requested reasoning level. */
    public void setThinkingLevel(ThinkingLevel thinkingLevel) {
        this.thinkingLevel = thinkingLevel;
    }

    /** Returns the optional sampling temperature. */
    public Double getTemperature() {
        return temperature;
    }

    /** Sets the optional sampling temperature. */
    public void setTemperature(Double temperature) {
        this.temperature = temperature;
    }

    /** Returns the optional output token bound. */
    public Integer getMaxTokens() {
        return maxTokens;
    }

    /** Sets the optional output token bound. */
    public void setMaxTokens(Integer maxTokens) {
        this.maxTokens = maxTokens;
    }

    /** Returns the optional time-to-first-effective-output timeout ({@code null} disables TTFT guard). */
    public Duration getTtftTimeout() {
        return ttftTimeout;
    }

    /** Sets the optional time-to-first-effective-output timeout. */
    public void setTtftTimeout(Duration ttftTimeout) {
        this.ttftTimeout = ttftTimeout;
    }

    /** Returns a diagnostic representation with the credential always redacted. */
    @Override
    public String toString() {
        return "ModelProperties(provider=" + provider
                + ", name=" + name
                + ", api=" + api
                + ", baseUrl=" + (baseUrl == null
                        ? null
                        : ModelRouteSupport.redactEndpoint(baseUrl))
                + ", credentialId=" + credentialId
                + ", anonymous=" + anonymous
                + ", apiKey=" + (apiKey == null || apiKey.isBlank() ? "<empty>" : "<redacted>")
                + ", thinkingLevel=" + thinkingLevel
                + ", temperature=" + temperature
                + ", maxTokens=" + maxTokens
                + ", ttftTimeout=" + ttftTimeout
                + ")";
    }
}
