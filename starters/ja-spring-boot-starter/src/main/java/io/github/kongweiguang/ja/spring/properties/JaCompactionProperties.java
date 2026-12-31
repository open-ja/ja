/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * Context-window and automatic compaction policy.
 *
 * @author kongweiguang
 */
public class JaCompactionProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaCompactionPropertiesBase {
    /** Spring Boot default output token reserve preserving existing runtime behavior. */
    private static final int DEFAULT_OUTPUT_RESERVE_TOKENS = 8_192;

    @NestedConfigurationProperty
    private final PruningProperties pruning = new PruningProperties();
    @NestedConfigurationProperty
    private final SummaryProperties summary = new SummaryProperties();
    @NestedConfigurationProperty
    private final OverflowRecoveryProperties overflowRecovery = new OverflowRecoveryProperties();

    /** Creates compaction properties using the Spring Boot default output token reserve. */
    public JaCompactionProperties() {
        super(DEFAULT_OUTPUT_RESERVE_TOKENS);
    }

    /** Returns stale tool observation pruning settings. */
    @Override
    public PruningProperties getPruning() {
        return pruning;
    }

    /** Returns compaction summary generation settings. */
    @Override
    public SummaryProperties getSummary() {
        return summary;
    }

    /** Returns reactive provider overflow recovery settings. */
    @Override
    public OverflowRecoveryProperties getOverflowRecovery() {
        return overflowRecovery;
    }
}
