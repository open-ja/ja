/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import java.util.Set;

/**
 * Sub-run depth, concurrency, attachment inheritance, and delegated tool settings.
 *
 * @author kongweiguang
 */
public class JaSubrunPropertiesBase {
    private int maxDepth = 2;
    private int maxConcurrentChildren = 4;
    private boolean inheritAttachments;
    private boolean enableSubtaskTool;
    private Set<String> allowedTools = Set.of();

    /** Returns the maximum child run depth. */
    public int getMaxDepth() {
        return maxDepth;
    }

    /** Sets the maximum child run depth. */
    public void setMaxDepth(int maxDepth) {
        this.maxDepth = maxDepth;
    }

    /** Returns the maximum concurrent child runs per parent run. */
    public int getMaxConcurrentChildren() {
        return maxConcurrentChildren;
    }

    /** Sets the maximum concurrent child runs per parent run. */
    public void setMaxConcurrentChildren(int maxConcurrentChildren) {
        this.maxConcurrentChildren = maxConcurrentChildren;
    }

    /** Returns whether children may inherit authorized parent attachments. */
    public boolean isInheritAttachments() {
        return inheritAttachments;
    }

    /** Sets whether children may inherit authorized parent attachments. */
    public void setInheritAttachments(boolean inheritAttachments) {
        this.inheritAttachments = inheritAttachments;
    }

    /** Returns whether the built-in subtask tools are registered. */
    public boolean isEnableSubtaskTool() {
        return enableSubtaskTool;
    }

    /** Sets whether the built-in subtask tools are registered. */
    public void setEnableSubtaskTool(boolean enableSubtaskTool) {
        this.enableSubtaskTool = enableSubtaskTool;
    }

    /** Returns an immutable snapshot of the delegated tool allowlist; empty inherits parent tools. */
    public Set<String> getAllowedTools() {
        return Set.copyOf(allowedTools);
    }

    /** Sets the delegated tool allowlist. */
    public void setAllowedTools(Set<String> allowedTools) {
        this.allowedTools = allowedTools == null ? Set.of() : Set.copyOf(allowedTools);
    }
}
