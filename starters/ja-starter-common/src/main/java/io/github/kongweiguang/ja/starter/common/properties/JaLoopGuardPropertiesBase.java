/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import java.util.Set;

/**
 * Repeated-call and consecutive-failure loop guard settings.
 *
 * @author kongweiguang
 */
public class JaLoopGuardPropertiesBase {
    private boolean enabled = true;
    private int windowSize = 8;
    private int repeatThreshold = 3;
    private int consecutiveFailureThreshold = 3;
    private Set<String> exemptTools = Set.of("ask_user", "wait_subtasks");

    /** Builds an immutable {@link LoopGuardPolicy}, collapsing disabled configurations cleanly. */
    public LoopGuardPolicy toLoopGuardPolicy() {
        if (!enabled) {
            return LoopGuardPolicy.disabled();
        }
        return new LoopGuardPolicy(
                true, windowSize, repeatThreshold, consecutiveFailureThreshold, exemptTools);
    }

    /** Returns whether loop detection is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether loop detection is enabled. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns the sliding observation window size. */
    public int getWindowSize() {
        return windowSize;
    }

    /** Sets the sliding observation window size. */
    public void setWindowSize(int windowSize) {
        this.windowSize = windowSize;
    }

    /** Returns the repeated identical call threshold. */
    public int getRepeatThreshold() {
        return repeatThreshold;
    }

    /** Sets the repeated identical call threshold. */
    public void setRepeatThreshold(int repeatThreshold) {
        this.repeatThreshold = repeatThreshold;
    }

    /** Returns the consecutive tool failure threshold. */
    public int getConsecutiveFailureThreshold() {
        return consecutiveFailureThreshold;
    }

    /** Sets the consecutive tool failure threshold. */
    public void setConsecutiveFailureThreshold(int consecutiveFailureThreshold) {
        this.consecutiveFailureThreshold = consecutiveFailureThreshold;
    }

    /** Returns an immutable snapshot of tool names exempted from loop detection. */
    public Set<String> getExemptTools() {
        return Set.copyOf(exemptTools);
    }

    /** Sets tool names exempted from loop detection. */
    public void setExemptTools(Set<String> exemptTools) {
        this.exemptTools = exemptTools == null ? Set.of() : Set.copyOf(exemptTools);
    }
}
