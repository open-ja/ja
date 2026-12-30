/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.delivery.DefaultWireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.noear.solon.web.sse.SseEmitter;
import org.noear.solon.web.sse.SseEvent;

/**
 * Verifies {@link ProtocolSseBridge} delegates streaming translation and protocol response headers
 * cleanly across OpenAI, Anthropic, AG-UI, and Vercel AI SDK adapters over Solon {@link SseEmitter}.
 *
 * @author kongweiguang
 */
class ProtocolSseBridgeTest {
    private static final Instant NOW = Instant.parse("2026-06-01T08:00:00Z");
    private static final RunKey RUN_KEY = RunKey.of(SessionKey.of("s-proto"), "r-proto");
    private static final long EPOCH = 77L;

    /** Bridges OpenAI Chat Completions stream as unnamed DATA chunks terminated by raw [DONE]. */
    @Test
    void bridgesOpenAiChatProtocolStreamWithoutEventNames() throws Exception {
        InMemoryAgentStore store = new InMemoryAgentStore();
        InMemoryLiveEventChannel live = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(store, live);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();
        ProtocolStreamOptions defaults = ProtocolStreamOptions.builder()
                .modelId("gpt-test")
                .includeUsage(true)
                .build();

        try (RecordingBridge sseBridge = new RecordingBridge(delivery, Duration.ofSeconds(10L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry, defaults);
            RecordingEmitter emitter = (RecordingEmitter) protocolBridge.bridge(
                    RUN_KEY, (String) null, Duration.ofSeconds(5L), "openai-chat", null);

            publishSimpleTextRun(live);
            assertThat(emitter.awaitCompleted(5L)).isTrue();

            List<String> frames = emitter.events.stream().map(SseEvent::toString).toList();
            assertThat(frames).allSatisfy(frame -> assertThat(frame).doesNotContain("event:"));
            assertThat(frames).anyMatch(frame -> frame.contains("\"chat.completion.chunk\"")
                    && frame.contains("\"model\":\"gpt-test\"")
                    && frame.contains("Hello Solon"));
            assertThat(frames.getLast()).isEqualTo("data:[DONE]\n");
        }
    }

    /** Bridges Anthropic Messages stream with named SSE events and no [DONE] sentinel. */
    @Test
    void bridgesAnthropicProtocolStreamWithNamedEvents() throws Exception {
        InMemoryAgentStore store = new InMemoryAgentStore();
        InMemoryLiveEventChannel live = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(store, live);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();

        try (RecordingBridge sseBridge = new RecordingBridge(delivery, Duration.ofSeconds(10L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);
            ProtocolAdapter anthropic = registry.require("anthropic-messages");
            RecordingEmitter emitter = (RecordingEmitter) protocolBridge.bridge(
                    RUN_KEY,
                    DeliveryCursor.START,
                    Duration.ofSeconds(5L),
                    anthropic,
                    ProtocolStreamOptions.builder().modelId("claude-test").build());

            publishSimpleTextRun(live);
            assertThat(emitter.awaitCompleted(5L)).isTrue();

            List<String> frames = emitter.events.stream().map(SseEvent::toString).toList();
            assertThat(frames)
                    .anyMatch(frame -> frame.contains("event:message_start\n"))
                    .anyMatch(frame -> frame.contains("event:content_block_delta\n")
                            && frame.contains("Hello Solon"))
                    .anyMatch(frame -> frame.contains("event:message_stop\n"))
                    .noneMatch(frame -> frame.contains("[DONE]"));
        }
    }

    /** Builds protocol-required HTTP response headers including Vercel AI SDK stream header. */
    @Test
    void exposesImmutableProtocolResponseHeadersForStreamingAndNonStreaming() {
        InMemoryAgentStore store = new InMemoryAgentStore();
        InMemoryLiveEventChannel live = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(store, live);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();

        try (RecordingBridge sseBridge = new RecordingBridge(delivery, Duration.ofSeconds(10L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);

            Map<String, String> aiSdkStreaming =
                    protocolBridge.responseHeaders("vercel-ai-sdk", true);
            assertThat(aiSdkStreaming)
                    .containsEntry("Content-Type", "text/event-stream; charset=utf-8")
                    .containsEntry("x-vercel-ai-ui-message-stream", "v1");
            assertThatThrownBy(() -> aiSdkStreaming.put("X-Extra", "nope"))
                    .isInstanceOf(UnsupportedOperationException.class);

            Map<String, String> openAiJson =
                    protocolBridge.responseHeaders(registry.require("openai-chat"), false);
            assertThat(openAiJson).containsEntry("Content-Type", "application/json");
        }
    }

    /** Deduplicates protocol response headers case-insensitively while keeping canonical casing. */
    @Test
    void deduplicatesResponseHeadersCaseInsensitivelyPreservingCanonicalCasing() {
        InMemoryAgentStore store = new InMemoryAgentStore();
        InMemoryLiveEventChannel live = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(store, live);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();

        ProtocolAdapter customHeadersAdapter = new ProtocolAdapter() {
            @Override
            public String protocolId() {
                return "custom-headers";
            }

            @Override
            public String contentType(boolean streaming) {
                return "text/event-stream; charset=utf-8";
            }

            @Override
            public Map<String, String> responseHeaders(boolean streaming) {
                Map<String, String> headers = new LinkedHashMap<>();
                headers.put("content-type", "text/event-stream; charset=utf-8; version=2");
                headers.put("Cache-Control", "no-cache");
                headers.put("cache-control", "no-store");
                headers.put("X-Custom-Header", "first");
                headers.put("x-custom-header", "second");
                return headers;
            }

            @Override
            public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
                throw new UnsupportedOperationException("not used");
            }

            @Override
            public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
                return "{}";
            }

            @Override
            public String encodeError(Throwable error) {
                return "{\"error\":\"failed\"}";
            }
        };

        try (RecordingBridge sseBridge = new RecordingBridge(delivery, Duration.ofSeconds(10L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);
            Map<String, String> headers =
                    protocolBridge.responseHeaders(customHeadersAdapter, true);

            assertThat(headers)
                    .hasSize(3)
                    .containsExactly(
                            Map.entry("Content-Type", "text/event-stream; charset=utf-8; version=2"),
                            Map.entry("Cache-Control", "no-store"),
                            Map.entry("X-Custom-Header", "second"));
            assertThat(headers).doesNotContainKeys("content-type", "cache-control", "x-custom-header");
        }
    }

    /** Bridges AgentRun overload and rejects unknown protocol identifiers cleanly. */
    @Test
    void bridgesAgentRunAndRejectsUnknownProtocolId() throws Exception {
        InMemoryAgentStore store = new InMemoryAgentStore();
        InMemoryLiveEventChannel live = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(store, live);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();
        FakeRun run = new FakeRun(RUN_KEY);

        try (RecordingBridge sseBridge = new RecordingBridge(delivery, Duration.ofSeconds(10L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry);

            assertThatThrownBy(() -> protocolBridge.bridge(
                    RUN_KEY, (String) null, Duration.ofSeconds(5L), "unknown-proto", null))
                    .isInstanceOf(JaException.class)
                    .hasMessageContaining("unknown-proto");

            RecordingEmitter emitter = (RecordingEmitter) protocolBridge.bridge(
                    run, null, Duration.ofSeconds(5L), "ag-ui", null);
            publishSimpleTextRun(live);
            assertThat(emitter.awaitCompleted(5L)).isTrue();
            assertThat(emitter.events.stream().map(SseEvent::toString).toList())
                    .anyMatch(frame -> frame.contains("\"RUN_STARTED\""))
                    .anyMatch(frame -> frame.contains("\"RUN_FINISHED\""));
        }
    }

    /** Streams AG-UI comment heartbeats and verifies client disconnect never aborts the underlying run. */
    @Test
    void streamsAgUiCommentHeartbeatsAndDisconnectDoesNotAbortRun() throws Exception {
        InMemoryAgentStore store = new InMemoryAgentStore();
        InMemoryLiveEventChannel live = new InMemoryLiveEventChannel();
        EventDelivery delivery = delivery(store, live);
        ProtocolAdapterRegistry registry = ProtocolAdapters.defaults();
        ProtocolStreamOptions defaults = ProtocolStreamOptions.builder()
                .includeReasoning(false)
                .includeUsage(false)
                .build();

        try (RecordingBridge sseBridge = new RecordingBridge(delivery, Duration.ofMillis(40L))) {
            ProtocolSseBridge protocolBridge = new ProtocolSseBridge(sseBridge, registry, defaults);
            assertThat(protocolBridge.registry()).isSameAs(registry);
            assertThat(protocolBridge.defaultStreamOptions()).isEqualTo(defaults);

            FakeRun run = new FakeRun(RUN_KEY);
            RecordingEmitter emitter = (RecordingEmitter) protocolBridge.bridge(
                    run, null, Duration.ofSeconds(5L), "ag-ui", null);

            assertThat(emitter.awaitFrames(2, 5L)).isTrue();
            assertThat(emitter.events.stream().map(SseEvent::toString).toList())
                    .anySatisfy(frame -> assertThat(frame).contains(":keep-alive"));
            emitter.complete();
            assertThat(run.abortCalls()).isZero();
        }
    }

    private static void publishSimpleTextRun(InMemoryLiveEventChannel live) {
        AssistantMessage partial = new AssistantMessage(
                List.of(TextContent.of("Hello Solon")),
                ModelApi.OPENAI_COMPLETIONS,
                "openai",
                "gpt-test",
                "resp-1",
                new Usage(10L, 5L, 0L, 0L, 0L, 15L),
                StopReason.STOP,
                null,
                NOW,
                Duration.ofMillis(20L));
        live.publish(RUN_KEY, new LiveRunEvent(
                RUN_KEY, EPOCH, 1L, null, new AgentEvent.RunStarted(RUN_KEY, "default")));
        live.publish(RUN_KEY, new LiveRunEvent(
                RUN_KEY,
                EPOCH,
                2L,
                null,
                new AgentEvent.MessageDelta(
                        RUN_KEY, "a1", new AssistantMessageEvent.TextDelta(0, "Hello Solon", partial))));
        live.publish(RUN_KEY, new LiveRunEvent(
                RUN_KEY,
                EPOCH,
                3L,
                null,
                new AgentEvent.RunCompleted(
                        RUN_KEY,
                        new AgentResult<>(
                                RUN_KEY,
                                RunState.COMPLETED,
                                partial,
                                "Hello Solon",
                                partial.usage(),
                                RunAccounting.ZERO,
                                1,
                                Duration.ofMillis(20L),
                                null,
                                null))));
    }

    private static EventDelivery delivery(
            InMemoryAgentStore store, InMemoryLiveEventChannel live) {
        return new EventDelivery(
                store,
                store,
                live,
                new DefaultWireEventTranslator(new AgentEventWireCodec(new JacksonJsonCodec())),
                EventDeliveryOptions.defaults(),
                EPOCH);
    }

    private static final class RecordingBridge extends AgentSseBridge {
        RecordingBridge(EventDelivery delivery, Duration heartbeatInterval) {
            super(delivery, heartbeatInterval);
        }

        @Override
        protected SseEmitter createEmitter(Duration timeout) {
            return new RecordingEmitter(timeout.toMillis());
        }
    }

    private static final class RecordingEmitter extends SseEmitter {
        final List<SseEvent> events = new CopyOnWriteArrayList<>();
        private final CountDownLatch completedLatch = new CountDownLatch(1);

        RecordingEmitter(long timeout) {
            super(timeout);
        }

        @Override
        public void send(SseEvent event) {
            events.add(event);
        }

        @Override
        public void complete() {
            super.complete();
            if (onCompletion != null) {
                onCompletion.run();
            }
            completedLatch.countDown();
        }

        boolean awaitCompleted(long seconds) throws InterruptedException {
            return completedLatch.await(seconds, TimeUnit.SECONDS);
        }

        boolean awaitFrames(int minFrames, long seconds) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            while (events.size() < minFrames && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            return events.size() >= minFrames;
        }
    }

    private static final class FakeRun implements AgentRun<String> {
        private final RunKey runKey;
        private final AtomicInteger abortCalls = new AtomicInteger();

        FakeRun(RunKey runKey) {
            this.runKey = runKey;
        }

        @Override
        public RunKey runKey() {
            return runKey;
        }

        @Override
        public RunState state() {
            return RunState.RUNNING;
        }

        @Override
        public EventStream<AgentEvent, AgentResult<String>> events() {
            throw new UnsupportedOperationException("not used");
        }

        @Override
        public void abort(String reason) {
            abortCalls.incrementAndGet();
        }

        int abortCalls() {
            return abortCalls.get();
        }
    }
}
