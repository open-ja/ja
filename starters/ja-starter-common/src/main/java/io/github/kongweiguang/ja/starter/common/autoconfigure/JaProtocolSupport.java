/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaProtocolPropertiesBase;
import java.util.List;

/**
 * Shared factory helpers constructing {@code ja-protocol} policies, options, and registries.
 *
 * <p>Isolated so starters omitting optional {@code ja-protocol} never link against protocol types.
 *
 * @author kongweiguang
 */
public final class JaProtocolSupport {
    private JaProtocolSupport() {
    }

    /** Builds the fail-closed media URL and inline base64 policy from bound properties. */
    public static ProtocolMediaPolicy buildMediaPolicy(JaProtocolPropertiesBase properties) {
        return new ProtocolMediaPolicy(
                properties.isAllowRemoteMediaUrls(),
                properties.getMaxInlineBytes());
    }

    /** Builds default per-stream protocol rendering options from bound properties. */
    public static ProtocolStreamOptions buildStreamOptions(JaProtocolPropertiesBase properties) {
        return ProtocolStreamOptions.builder()
                .includeReasoning(properties.isIncludeReasoning())
                .includeUsage(properties.isIncludeUsage())
                .emitToolResultsAsText(properties.isEmitToolResultsAsText())
                .build();
    }

    /** Builds default non-streaming protocol response options from bound properties. */
    public static ProtocolResponseOptions buildResponseOptions(JaProtocolPropertiesBase properties) {
        return ProtocolResponseOptions.builder()
                .includeReasoning(properties.isIncludeReasoning())
                .includeUsage(properties.isIncludeUsage())
                .build();
    }

    /** Seeds the default protocol adapter registry and overlays custom adapters in order. */
    public static ProtocolAdapterRegistry buildAdapterRegistry(
            ProtocolMediaPolicy mediaPolicy,
            List<ProtocolAdapter> customAdapters) {
        ProtocolAdapterRegistry.Builder builder =
                ProtocolAdapters.defaults(JacksonJsonCodec.shared(), mediaPolicy).toBuilder();
        customAdapters.forEach(builder::register);
        return builder.build();
    }
}
