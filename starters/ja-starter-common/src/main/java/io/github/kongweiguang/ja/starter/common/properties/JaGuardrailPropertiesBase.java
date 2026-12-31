/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.governance.guardrail.PromptInjectionGuardrail;

/**
 * Input and output content guardrail settings bound under {@code ja.agent.guardrail.*}.
 *
 * <p>Disabled by default so existing zero-configuration deployments incur no unexpected blocking or
 * text transformations until explicitly opted in.
 *
 * @author kongweiguang
 */
public class JaGuardrailPropertiesBase {
    private boolean enabled;
    private boolean promptInjectionEnabled = true;
    private PromptInjectionGuardrail.Mode promptInjectionMode = PromptInjectionGuardrail.Mode.BLOCK;
    private boolean piiRedactionEnabled = true;
    private Integer maxInputChars;
    private Integer maxOutputChars;
    private int maxOutputGuardRetries = 2;

    /** Returns whether built-in content guardrails are auto-registered. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether built-in content guardrails are auto-registered. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns whether {@link PromptInjectionGuardrail} is enabled when guardrails are active. */
    public boolean isPromptInjectionEnabled() {
        return promptInjectionEnabled;
    }

    /** Sets whether {@link PromptInjectionGuardrail} is enabled when guardrails are active. */
    public void setPromptInjectionEnabled(boolean promptInjectionEnabled) {
        this.promptInjectionEnabled = promptInjectionEnabled;
    }

    /** Returns the enforcement mode used by the built-in prompt-injection guardrail. */
    public PromptInjectionGuardrail.Mode getPromptInjectionMode() {
        return promptInjectionMode;
    }

    /** Sets the enforcement mode used by the built-in prompt-injection guardrail. */
    public void setPromptInjectionMode(PromptInjectionGuardrail.Mode promptInjectionMode) {
        this.promptInjectionMode = promptInjectionMode == null
                ? PromptInjectionGuardrail.Mode.BLOCK
                : promptInjectionMode;
    }

    /** Returns whether bidirectional PII/credential redaction is enabled when guardrails are active. */
    public boolean isPiiRedactionEnabled() {
        return piiRedactionEnabled;
    }

    /** Sets whether bidirectional PII/credential redaction is enabled when guardrails are active. */
    public void setPiiRedactionEnabled(boolean piiRedactionEnabled) {
        this.piiRedactionEnabled = piiRedactionEnabled;
    }

    /** Returns the optional maximum UTF-16 character length for user input, or {@code null} if uncapped. */
    public Integer getMaxInputChars() {
        return maxInputChars;
    }

    /** Sets the optional maximum UTF-16 character length for user input. */
    public void setMaxInputChars(Integer maxInputChars) {
        this.maxInputChars = maxInputChars;
    }

    /** Returns the optional maximum UTF-16 character length for assistant output, or {@code null} if uncapped. */
    public Integer getMaxOutputChars() {
        return maxOutputChars;
    }

    /** Sets the optional maximum UTF-16 character length for assistant output. */
    public void setMaxOutputChars(Integer maxOutputChars) {
        this.maxOutputChars = maxOutputChars;
    }

    /** Returns the bounded retry limit applied to {@code OutputGuardrail} retry decisions. */
    public int getMaxOutputGuardRetries() {
        return maxOutputGuardRetries;
    }

    /** Sets the bounded retry limit applied to {@code OutputGuardrail} retry decisions. */
    public void setMaxOutputGuardRetries(int maxOutputGuardRetries) {
        this.maxOutputGuardRetries = maxOutputGuardRetries;
    }
}
