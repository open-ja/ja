/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.protocol.agui.AgUiProtocolAdapter;
import io.github.kongweiguang.ja.protocol.aisdk.AiSdkProtocolAdapter;
import io.github.kongweiguang.ja.protocol.anthropic.AnthropicMessagesProtocolAdapter;
import io.github.kongweiguang.ja.protocol.gemini.GeminiProtocolAdapter;
import io.github.kongweiguang.ja.protocol.openai.OpenAiChatProtocolAdapter;
import java.util.Objects;

/**
 * Factory creating pre-populated {@link ProtocolAdapterRegistry} instances for all built-in wire
 * protocols supported by {@code ja-protocol}.
 *
 * @author kongweiguang
 */
public final class ProtocolAdapters {
    private ProtocolAdapters() {
    }

    /**
     * Builds the default immutable registry using a standard {@link JacksonJsonCodec} and
     * fail-closed {@link ProtocolMediaPolicy#defaults()}.
     *
     * @return registry containing OpenAI Chat, Anthropic Messages, Google Gemini, AG-UI, and
     *     Vercel AI SDK adapters
     */
    public static ProtocolAdapterRegistry defaults() {
        return defaults(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /**
     * Builds the default immutable registry sharing {@code codec} and fail-closed
     * {@link ProtocolMediaPolicy#defaults()} across all five built-in protocol adapters.
     *
     * @param codec shared framework-neutral JSON codec
     * @return registry containing all built-in protocol adapters
     */
    public static ProtocolAdapterRegistry defaults(JsonCodec codec) {
        return defaults(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Builds the default immutable registry sharing {@code codec} and {@code mediaPolicy} across
     * all five built-in protocol adapters.
     *
     * @param codec shared framework-neutral JSON codec
     * @param mediaPolicy inbound media validation and SSRF policy applied to every adapter
     * @return registry containing all built-in protocol adapters
     */
    public static ProtocolAdapterRegistry defaults(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(mediaPolicy, "mediaPolicy");
        return ProtocolAdapterRegistry.builder()
                .register(new OpenAiChatProtocolAdapter(codec, mediaPolicy))
                .register(new AnthropicMessagesProtocolAdapter(codec, mediaPolicy))
                .register(new GeminiProtocolAdapter(codec, mediaPolicy))
                .register(new AgUiProtocolAdapter(codec, mediaPolicy))
                .register(new AiSdkProtocolAdapter(codec, mediaPolicy))
                .build();
    }
}
