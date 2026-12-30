/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.web;

import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.MAPPER;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.dataOf;
import static io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.hasEventName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.kongweiguang.ja.agent.delivery.DefaultWireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.RecordingEmitter;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.RecordingJournal;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.StubRun;
import io.github.kongweiguang.ja.spring.web.AgentSseTestSupport.TestSseBridge;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter.DataWithMediaType;

/**
 * Verifies {@link ProtocolSseBridge} protocol resolution, SSE wire framing across external
 * protocols, default stream-option fallback, and Spring {@link HttpHeaders} generation.
 *
 * @author kongweiguang
 */
class ProtocolSseBridgeTest {
    private static final RunKey RUN_KEY = RunKey.of(new SessionKey("t1", "u1", "s1"), "run-proto");
    private static final long STREAM_EPOCH = 77L;

    /** Streams OpenAI Chat chunks as unnamed JSON frames followed by an unquoted {@code [DONE]}. */
    @Test
    void bridgesOpenAiChatProtocolWithUnnamedJsonAndRawDoneSentinel() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();

        try (TestSseBridge sseBridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);
            RecordingEmitter emitter = sseBridge.emitter();

            protocolBridge.bridge(
                    RUN_KEY,
                    (String) null,
                    Duration.ofSeconds(5L),
                    "openai-chat",
                    ProtocolStreamOptions.builder().modelId("gpt-4o").build());

            AssistantMessage partial = emptyAssistant("gpt-4o");
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY,
                    STREAM_EPOCH,
                    1L,
                    null,
                    new AgentEvent.MessageDelta(
                            RUN_KEY,
                            "att-1",
                            new AssistantMessageEvent.TextDelta(0, "Hello", partial))));
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY,
                    STREAM_EPOCH,
                    2L,
                    null,
                    new AgentEvent.RunCompleted(RUN_KEY, completedResult("Hello", "gpt-4o"))));

            emitter.awaitCompletion();

            List<String> frames = emitter.frames();
            assertThat(frames).hasSizeGreaterThanOrEqualTo(3);
            assertThat(hasEventName(frames.get(0))).isFalse();
            String firstPayload = dataOf(frames.get(0));
            JsonNode firstChunk = MAPPER.readTree(firstPayload);
            assertThat(firstChunk.path("object").asText()).isEqualTo("chat.completion.chunk");
            assertThat(firstChunk.path("model").asText()).isEqualTo("gpt-4o");
            assertThat(firstChunk.path("choices").get(0).path("delta").path("content").asText())
                    .isEqualTo("Hello");
            assertThat(emitter.frameItems().get(0))
                    .anySatisfy(item -> {
                        assertThat(item.getData()).isEqualTo(firstPayload);
                        assertThat(item.getMediaType()).isEqualTo(MediaType.TEXT_PLAIN);
                    });

            String lastFrame = frames.get(frames.size() - 1);
            assertThat(hasEventName(lastFrame)).isFalse();
            assertThat(dataOf(lastFrame)).isEqualTo("[DONE]");
            List<DataWithMediaType> lastItems =
                    emitter.frameItems().get(emitter.frameItems().size() - 1);
            assertThat(lastItems)
                    .anySatisfy(item -> {
                        assertThat(item.getData()).isEqualTo("[DONE]");
                        assertThat(item.getMediaType()).isEqualTo(MediaType.TEXT_PLAIN);
                    });
        }
    }

    /** Streams Anthropic Messages events as named SSE frames with explicit {@code event:} headers. */
    @Test
    void bridgesAnthropicMessagesProtocolWithNamedEvents() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();
        ProtocolAdapter anthropic = registry.require("anthropic-messages");

        try (TestSseBridge sseBridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);
            RecordingEmitter emitter = sseBridge.emitter();

            protocolBridge.bridge(
                    RUN_KEY,
                    DeliveryCursor.START,
                    Duration.ofSeconds(5L),
                    anthropic,
                    ProtocolStreamOptions.builder().modelId("claude-sonnet-4").build());

            AssistantMessage partial = emptyAssistant("claude-sonnet-4");
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY,
                    STREAM_EPOCH,
                    1L,
                    null,
                    new AgentEvent.MessageDelta(
                            RUN_KEY,
                            "att-1",
                            new AssistantMessageEvent.TextDelta(0, "Bonjour", partial))));
            channel.publish(RUN_KEY, new LiveRunEvent(
                    RUN_KEY,
                    STREAM_EPOCH,
                    2L,
                    null,
                    new AgentEvent.RunCompleted(RUN_KEY, completedResult("Bonjour", "claude-sonnet-4"))));

            emitter.awaitCompletion();

            List<String> eventNames = emitter.frames().stream()
                    .map(AgentSseTestSupport::eventNameOf)
                    .toList();
            assertThat(eventNames)
                    .contains("message_start", "content_block_start", "content_block_delta", "message_stop");
            assertThat(emitter.frameItems())
                    .allSatisfy(items -> assertThat(items)
                            .filteredOn(item -> item.getMediaType() != null)
                            .allSatisfy(item -> assertThat(item.getMediaType()
                                    .isCompatibleWith(MediaType.TEXT_PLAIN)).isTrue()));
            assertThat(emitter.frames().get(emitter.frames().size() - 1))
                    .doesNotContain("[DONE]");
        }
    }

    /** Applies default stream options when callers pass {@code null} and supports AG-UI comment heartbeats. */
    @Test
    void fallsBackToDefaultStreamOptionsAndStreamsAgUiCommentHeartbeats() throws Exception {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();
        ProtocolStreamOptions defaults = ProtocolStreamOptions.builder()
                .includeReasoning(false)
                .includeUsage(false)
                .build();

        try (TestSseBridge sseBridge = new TestSseBridge(delivery, Duration.ofMillis(40L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry, defaults);
            assertThat(protocolBridge.registry()).isSameAs(registry);
            assertThat(protocolBridge.defaultStreamOptions()).isEqualTo(defaults);

            RecordingEmitter emitter = sseBridge.emitter();
            StubRun run = new StubRun(RUN_KEY);
            protocolBridge.bridge(run, null, Duration.ofSeconds(5L), "ag-ui", null);

            emitter.awaitFrames(2);
            assertThat(emitter.frames()).anySatisfy(frame -> assertThat(frame).contains(":keep-alive"));
            emitter.fireCompletion();
            assertThat(run.abortCalls()).isZero();
        }
    }

    /** Maps protocol {@code Content-Type} and extension headers into Spring {@link HttpHeaders}. */
    @Test
    void buildsSpringResponseHeadersAndRejectsUnknownProtocol() {
        RecordingJournal journal = new RecordingJournal();
        InMemoryLiveEventChannel channel = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(journal, channel);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();

        try (TestSseBridge sseBridge = new TestSseBridge(delivery, Duration.ofSeconds(15L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);

            HttpHeaders aiSdkHeaders = protocolBridge.responseHeaders("vercel-ai-sdk", true);
            assertThat(aiSdkHeaders.getFirst(HttpHeaders.CONTENT_TYPE))
                    .isEqualTo("text/event-stream; charset=utf-8");
            assertThat(aiSdkHeaders.getFirst("x-vercel-ai-ui-message-stream")).isEqualTo("v1");
            assertThat(aiSdkHeaders.getFirst(HttpHeaders.CACHE_CONTROL)).isEqualTo("no-cache");

            HttpHeaders openAiJsonHeaders = protocolBridge.responseHeaders(
                    registry.require("openai-chat"), false);
            assertThat(openAiJsonHeaders.getFirst(HttpHeaders.CONTENT_TYPE))
                    .isEqualTo("application/json");

            assertThatThrownBy(() -> protocolBridge.bridge(
                    RUN_KEY, (String) null, Duration.ofSeconds(5L), "unknown-protocol", null))
                    .isInstanceOf(JaException.class);
        }
    }

    private static EventDelivery delivery(
            RecordingJournal journal, InMemoryLiveEventChannel channel) {
        return new EventDelivery(
                journal,
                null,
                channel,
                new DefaultWireEventTranslator(new AgentEventWireCodec(new JacksonJsonCodec())),
                EventDeliveryOptions.defaults(),
                STREAM_EPOCH);
    }

    private static AssistantMessage emptyAssistant(String model) {
        return new AssistantMessage(
                List.of(),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                model,
                "resp-1",
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.EPOCH,
                Duration.ZERO);
    }

    private static AgentResult<String> completedResult(String text, String model) {
        AssistantMessage message = new AssistantMessage(
                List.of(TextContent.of(text)),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                model,
                "resp-1",
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.EPOCH,
                Duration.ofMillis(10L));
        return new AgentResult<>(
                RUN_KEY,
                RunState.COMPLETED,
                message,
                text,
                Usage.ZERO,
                RunAccounting.ZERO,
                1,
                Duration.ofMillis(10L),
                null,
                "completed");
    }
}
