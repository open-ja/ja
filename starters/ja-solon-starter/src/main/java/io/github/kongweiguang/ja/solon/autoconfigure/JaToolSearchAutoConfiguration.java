/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.tool.search.Bm25ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchStrategy;
import io.github.kongweiguang.ja.solon.properties.JaPropertiesBinder;
import io.github.kongweiguang.ja.starter.common.properties.JaToolSearchProperties;
import org.noear.solon.core.AppContext;

/**
 * Solon auto-configuration binding {@code ja.agent.tool-search.*} into immutable
 * {@link ToolSearchOptions} and a default {@link ToolSearchStrategy} before {@code AgentRuntime}
 * assembly.
 *
 * <p>Deferred tool discovery remains disabled by default unless {@code ja.agent.tool-search.enabled}
 * is set to {@code true} or a host supplies its own {@link ToolSearchOptions} bean.
 *
 * @author kongweiguang
 */
public final class JaToolSearchAutoConfiguration {
    private JaToolSearchAutoConfiguration() {
    }

    /**
     * Registers {@link JaToolSearchProperties}, {@link ToolSearchStrategy}, and
     * {@link ToolSearchOptions} into {@code context} without overriding host-defined beans.
     *
     * @param context Solon application context
     */
    public static void registerIfApplicable(AppContext context) {
        JaToolSearchProperties properties = context.getBean(JaToolSearchProperties.class);
        if (properties == null) {
            properties = JaPropertiesBinder.bindToolSearch(context.cfg());
            context.wrapAndPut(JaToolSearchProperties.class, properties);
        }

        ToolSearchStrategy strategy = context.getBean(ToolSearchStrategy.class);
        if (strategy == null) {
            strategy = Bm25ToolSearchStrategy.defaults();
            context.wrapAndPut(ToolSearchStrategy.class, strategy);
        }

        if (!context.hasWrap(ToolSearchOptions.class)) {
            context.wrapAndPut(ToolSearchOptions.class, properties.toToolSearchOptions(strategy));
        }
    }
}
