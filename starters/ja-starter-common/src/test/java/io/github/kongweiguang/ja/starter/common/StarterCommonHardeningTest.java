/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.delivery.DeliveryCursor;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireTranslationSession;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunEventJournal;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaAdmissionPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaBudgetPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaCommonProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaCompactionPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaHttpPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaLoopGuardPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaModelPropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaPromptCachePropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaSsePropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaStoragePropertiesBase;
import io.github.kongweiguang.ja.starter.common.properties.JaToolExecutionPropertiesBase;
import io.github.kongweiguang.ja.starter.common.web.AgentSseBridgeSupport;
import io.github.kongweiguang.ja.starter.common.web.ProtocolSseBridgeSupport;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * Unit tests covering {@code ja-starter-common} SSE lifecycle races, header merging, local
 * durability configuration, and shared runtime settings conversion/redaction.
 *
 * @author kongweiguang
 */
class StarterCommonHardeningTest {
    private static final RunKey RUN_KEY = RunKey.of(SessionKey.of("session-1"), "run-1");

    @Test
    void closeFollowedByOnTimeoutNeverCompletesEmitter() {
        RecordingEmitterAdapter adapter = new RecordingEmitterAdapter();
        try (EventDelivery delivery = newDelivery(new QuietJournal());
                AgentSseBridgeSupport<Object> bridge = newBridge(delivery, adapter)) {
            bridge.openBridge(
                    RUN_KEY,
                    DeliveryCursor.START,
                    Duration.ofSeconds(30L),
                    null,
                    ignored -> new Object());
            bridge.close();

            assertEquals(0, bridge.activeConnectionCount());
            adapter.onTimeout.get().run();

            assertEquals(0, adapter.completeCount.get());
            assertEquals(0, adapter.failCount.get());
        }
    }

    @Test
    void failFollowedByOnTimeoutNeverCompletesEmitter() throws InterruptedException {
        RecordingEmitterAdapter adapter = new RecordingEmitterAdapter();
        RunEventJournal failingJournal = new RunEventJournal() {
            @Override
            public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
                throw new IllegalStateException("journal failure");
            }

            @Override
            public long highWatermark(RunKey runKey) {
                return 1L;
            }

            @Override
            public Optional<StoredRun> snapshot(RunKey runKey) {
                return Optional.empty();
            }
        };
        try (EventDelivery delivery = newDelivery(failingJournal);
                AgentSseBridgeSupport<Object> bridge = newBridge(delivery, adapter)) {
            bridge.openBridge(
                    RUN_KEY,
                    DeliveryCursor.START,
                    Duration.ofSeconds(30L),
                    null,
                    ignored -> new Object());

            assertTrue(adapter.failedLatch.await(5L, TimeUnit.SECONDS));
            adapter.onTimeout.get().run();

            assertEquals(0, adapter.completeCount.get());
            assertEquals(1, adapter.failCount.get());
            assertEquals(0, bridge.activeConnectionCount());
        }
    }

    @Test
    void normalOnTimeoutCompletesEmitterExactlyOnce() {
        RecordingEmitterAdapter adapter = new RecordingEmitterAdapter();
        try (EventDelivery delivery = newDelivery(new QuietJournal());
                AgentSseBridgeSupport<Object> bridge = newBridge(delivery, adapter)) {
            bridge.openBridge(
                    RUN_KEY,
                    DeliveryCursor.START,
                    Duration.ofSeconds(30L),
                    null,
                    ignored -> new Object());

            adapter.onTimeout.get().run();
            adapter.onTimeout.get().run();

            assertEquals(1, adapter.completeCount.get());
            assertEquals(0, adapter.failCount.get());
            assertEquals(0, bridge.activeConnectionCount());
        }
    }

    @Test
    void responseHeadersMergesCaseInsensitivelyAndPreservesXAccelBuffering() {
        Map<String, String> protocolHeaders = new LinkedHashMap<>();
        protocolHeaders.put("content-type", "text/event-stream");
        protocolHeaders.put("X-Accel-Buffering", "no");
        protocolHeaders.put("Cache-Control", "no-cache");
        protocolHeaders.put("x-accel-buffering", "no");

        ProtocolAdapter adapter = new ProtocolAdapter() {
            @Override
            public String protocolId() {
                return "test-protocol";
            }

            @Override
            public String contentType(boolean streaming) {
                return "text/event-stream;charset=UTF-8";
            }

            @Override
            public Map<String, String> responseHeaders(boolean streaming) {
                return protocolHeaders;
            }

            @Override
            public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
                return noopTranslator();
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

        Map<String, String> merged = ProtocolSseBridgeSupport.responseHeaders(adapter, true);

        assertEquals(3, merged.size());
        assertEquals("text/event-stream", merged.get("Content-Type"));
        assertFalse(merged.containsKey("content-type"));
        assertEquals("no", merged.get("X-Accel-Buffering"));
        assertFalse(merged.containsKey("x-accel-buffering"));
        assertEquals("no-cache", merged.get("Cache-Control"));
    }

    @Test
    void localStoragePropertiesDefaultsAndNormalizesDurabilityMode() {
        JaStoragePropertiesBase.Local local = new JaStoragePropertiesBase.Local();
        assertEquals("STRICT_FSYNC", local.getDurabilityMode());

        local.setDurabilityMode("BUFFERED_FLUSH");
        assertEquals("BUFFERED_FLUSH", local.getDurabilityMode());

        local.setDurabilityMode("  buffered_flush  ");
        assertEquals("BUFFERED_FLUSH", local.getDurabilityMode());

        local.setDurabilityMode("   ");
        assertEquals("STRICT_FSYNC", local.getDurabilityMode());

        local.setDurabilityMode(null);
        assertEquals("STRICT_FSYNC", local.getDurabilityMode());
    }

    @Test
    void commonPropertiesToRuntimeSettingsAppliesDefaultsAndRedactsSecrets() {
        MinimalCommonProperties properties = new MinimalCommonProperties();
        RuntimeSettings defaults = properties.toRuntimeSettings();

        assertEquals(JaCommonProperties.DEFAULT_MAX_TOKENS, defaults.maxTokens());
        assertEquals(16, defaults.maxTurns());
        assertEquals("openai-completions", defaults.apiProtocol());
        assertEquals(ThinkingLevel.OFF, defaults.thinkingLevel());
        assertNull(defaults.apiKey());
        assertEquals(256, defaults.sseBufferSize());
        assertEquals(Duration.ofSeconds(15L), defaults.sseHeartbeatInterval());
        assertEquals(Duration.ofMinutes(10L), defaults.sseMaxTimeout());

        properties.getModel().setApiKey("sk-super-secret-value");
        properties.getModel().setBaseUrl("https://user:pass@example.com/v1?api_key=query-secret");
        RuntimeSettings configured = properties.toRuntimeSettings();

        assertEquals("sk-super-secret-value", configured.apiKey());
        String diagnostic = configured.toString();
        assertFalse(diagnostic.contains("sk-super-secret-value"));
        assertTrue(diagnostic.contains("apiKey=***"));
        assertFalse(diagnostic.contains("pass"));
        assertFalse(diagnostic.contains("query-secret"));
    }

    private static EventDelivery newDelivery(RunEventJournal journal) {
        return new EventDelivery(journal, new NoopLiveEventChannel(), noopTranslator());
    }

    private static AgentSseBridgeSupport<Object> newBridge(
            EventDelivery delivery, RecordingEmitterAdapter adapter) {
        return new AgentSseBridgeSupport<>(
                delivery,
                "eventDelivery",
                Duration.ofSeconds(15L),
                Duration.ofMinutes(10L),
                adapter);
    }

    private static WireEventTranslator noopTranslator() {
        return context -> new WireTranslationSession() {
            @Override
            public List<WireFrame> onLiveEvent(
                    LiveRunEvent liveEvent, long effectiveJournalCursor) {
                return List.of();
            }

            @Override
            public List<WireFrame> onReplayedJournal(
                    JournalEvent journalEvent, long streamEpoch) {
                return List.of();
            }

            @Override
            public List<WireFrame> onGap(
                    RunKey runKey, long expectedCursor, long highWatermark, String reason) {
                return List.of();
            }

            @Override
            public List<WireFrame> onHeartbeat() {
                return List.of();
            }
        };
    }

    private static final class QuietJournal implements RunEventJournal {
        @Override
        public List<JournalEvent> readAfter(RunKey runKey, long afterCursor, int limit) {
            return List.of();
        }

        @Override
        public long highWatermark(RunKey runKey) {
            return 0L;
        }

        @Override
        public Optional<StoredRun> snapshot(RunKey runKey) {
            return Optional.empty();
        }
    }

    private static final class NoopLiveEventChannel implements LiveEventChannel {
        @Override
        public void publish(RunKey runKey, LiveRunEvent event) {
            // No-op test stub.
        }

        @Override
        public AutoCloseable subscribe(RunKey runKey, EventSubscriber<LiveRunEvent> subscriber) {
            return () -> {
                // No-op unsubscribe.
            };
        }
    }

    private static final class RecordingEmitterAdapter
            implements AgentSseBridgeSupport.EmitterAdapter<Object> {
        private final AtomicReference<Runnable> onTimeout = new AtomicReference<>();
        private final AtomicInteger completeCount = new AtomicInteger();
        private final AtomicInteger failCount = new AtomicInteger();
        private final CountDownLatch failedLatch = new CountDownLatch(1);

        @Override
        public void registerCallbacks(
                Object emitter,
                Runnable onCompletion,
                Runnable onTimeout,
                Consumer<Throwable> onError) {
            this.onTimeout.set(onTimeout);
        }

        @Override
        public void send(Object emitter, WireFrame frame) {
            // No-op send.
        }

        @Override
        public void complete(Object emitter) {
            completeCount.incrementAndGet();
        }

        @Override
        public void fail(Object emitter, Throwable error) {
            failCount.incrementAndGet();
            failedLatch.countDown();
        }
    }

    private static final class MinimalCommonProperties extends JaCommonProperties {
        private final JaModelPropertiesBase model = new JaModelPropertiesBase();
        private final JaCompactionPropertiesBase compaction = new MinimalCompactionProperties();
        private final JaBudgetPropertiesBase budget = new JaBudgetPropertiesBase();
        private final JaToolExecutionPropertiesBase toolExecution =
                new JaToolExecutionPropertiesBase();
        private final JaLoopGuardPropertiesBase loopGuard = new JaLoopGuardPropertiesBase();
        private final JaPromptCachePropertiesBase promptCache = new JaPromptCachePropertiesBase();
        private final JaAdmissionPropertiesBase admission = new JaAdmissionPropertiesBase();
        private final JaHttpPropertiesBase http = new JaHttpPropertiesBase();
        private final JaSsePropertiesBase sse = new JaSsePropertiesBase();

        @Override
        public JaModelPropertiesBase getModel() {
            return model;
        }

        @Override
        public JaCompactionPropertiesBase getCompaction() {
            return compaction;
        }

        @Override
        public JaBudgetPropertiesBase getBudget() {
            return budget;
        }

        @Override
        public JaToolExecutionPropertiesBase getToolExecution() {
            return toolExecution;
        }

        @Override
        public JaLoopGuardPropertiesBase getLoopGuard() {
            return loopGuard;
        }

        @Override
        public JaPromptCachePropertiesBase getPromptCache() {
            return promptCache;
        }

        @Override
        public JaAdmissionPropertiesBase getAdmission() {
            return admission;
        }

        @Override
        public JaHttpPropertiesBase getHttp() {
            return http;
        }

        @Override
        public JaSsePropertiesBase getSse() {
            return sse;
        }
    }

    private static final class MinimalCompactionProperties extends JaCompactionPropertiesBase {
        private final PruningProperties pruning = new PruningProperties();
        private final SummaryProperties summary = new SummaryProperties();
        private final OverflowRecoveryProperties overflowRecovery =
                new OverflowRecoveryProperties();

        private MinimalCompactionProperties() {
            super(8_192);
        }

        @Override
        public PruningProperties getPruning() {
            return pruning;
        }

        @Override
        public SummaryProperties getSummary() {
            return summary;
        }

        @Override
        public OverflowRecoveryProperties getOverflowRecovery() {
            return overflowRecovery;
        }
    }
}
