/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import io.github.kongweiguang.ja.redis.internal.RedisKeyLayout;
import io.github.kongweiguang.ja.redis.internal.RedisPubSubBridge;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * Offline unit tests for {@link RedisLiveEventChannel} using a deterministic in-memory bridge.
 *
 * @author kongweiguang
 */
class RedisLiveEventChannelTest {

    @Test
    void hashesFullRunKeyTupleWithLengthPrefixingAndNoRawLeakage() {
        RunKey alpha = RunKey.of(new SessionKey("tenant:alpha", "user:1", "sess:1"), "run-secret-1");
        RunKey beta = RunKey.of(new SessionKey("tenant:beta", "user:1", "sess:1"), "run-secret-1");
        String alphaChannel = RedisKeyLayout.liveChannel("ja", alpha);
        String betaChannel = RedisKeyLayout.liveChannel("ja", beta);

        assertTrue(alphaChannel.startsWith("ja:live:"));
        assertEquals("ja:live:".length() + 64, alphaChannel.length());
        assertFalse(alphaChannel.contains("tenant:alpha"));
        assertFalse(alphaChannel.contains("user:1"));
        assertFalse(alphaChannel.contains("sess:1"));
        assertFalse(alphaChannel.contains("run-secret-1"));
        assertNotEquals(alphaChannel, betaChannel);

        // Length-prefixed framing must prevent delimiter collisions across tuple boundaries.
        RunKey framedA = RunKey.of(new SessionKey("a|b", "c", "s"), "r");
        RunKey framedB = RunKey.of(new SessionKey("a", "b|c", "s"), "r");
        assertNotEquals(
                RedisKeyLayout.liveChannel("ja", framedA),
                RedisKeyLayout.liveChannel("ja", framedB));
        assertNotEquals(
                RedisKeyLayout.runToolsKey("ja", framedA),
                RedisKeyLayout.runToolsKey("ja", framedB));
        assertFalse(RedisKeyLayout.runToolsKey("ja", alpha).contains("run-secret-1"));
    }

    @Test
    void roundTripsEventsFansOutAndUnsubscribesOnLastDetach() throws Exception {
        FakePubSubBridge bridge = new FakePubSubBridge();
        RedisOptions options = RedisOptions.builder().keyPrefix("app").build();
        RunKey runKey = RunKey.of(new SessionKey("t1", "u1", "s1"), "r1");
        List<SequencedEvent<LiveRunEvent>> receivedA = new ArrayList<>();
        List<SequencedEvent<LiveRunEvent>> receivedB = new ArrayList<>();

        try (RedisLiveEventChannel channel = new RedisLiveEventChannel(bridge, options)) {
            AutoCloseable subA = channel.subscribe(runKey, receivedA::add);
            AutoCloseable subB = channel.subscribe(runKey, receivedB::add);
            assertEquals(1, bridge.subscribeCalls.get());

            LiveRunEvent event = new LiveRunEvent(
                    runKey,
                    2L,
                    7L,
                    11L,
                    new AgentEvent.RunPaused(runKey, "ops", "maintenance", Instant.parse("2026-12-29T10:00:00Z")));
            channel.publish(runKey, event);

            assertEquals(1, receivedA.size());
            assertEquals(1, receivedB.size());
            assertEquals(1L, receivedA.get(0).sequence());
            assertEquals(event, receivedA.get(0).event());
            assertEquals(event, receivedB.get(0).event());

            subA.close();
            subA.close();
            assertEquals(0, bridge.unsubscribeCalls.get());

            subB.close();
            assertEquals(1, bridge.unsubscribeCalls.get());
        }
        assertEquals(1, bridge.closeCalls.get());
    }

    @Test
    void rollsBackSubscriberAndBucketWhenBridgeSubscribeThrows() throws Exception {
        FakePubSubBridge bridge = new FakePubSubBridge();
        bridge.failSubscribe = true;
        RedisOptions options = RedisOptions.defaults();
        RunKey runKey = RunKey.of(new SessionKey("t1", "u1", "s1"), "r-rollback");
        List<LiveRunEvent> received = new ArrayList<>();

        try (RedisLiveEventChannel channel = new RedisLiveEventChannel(bridge, options)) {
            assertThrows(IllegalStateException.class, () -> channel.subscribe(runKey, envelope -> received.add(envelope.event())));
            assertTrue(bridge.handlers.isEmpty());

            // Subsequent retry must see an empty bucket and invoke bridge.subscribe again.
            bridge.failSubscribe = false;
            AutoCloseable handle = channel.subscribe(runKey, envelope -> received.add(envelope.event()));
            assertEquals(2, bridge.subscribeCalls.get());

            LiveRunEvent event = new LiveRunEvent(
                    runKey, 1L, 1L, null, new AgentEvent.RunStarted(runKey, "default"));
            channel.publish(runKey, event);
            assertEquals(List.of(event), received);

            handle.close();
            assertEquals(1, bridge.unsubscribeCalls.get());
        }
    }

    @Test
    void isolatesFaultySubscriberAndMalformedPayloads() throws Exception {
        FakePubSubBridge bridge = new FakePubSubBridge();
        RedisOptions options = RedisOptions.defaults();
        RunKey runKey = RunKey.of(new SessionKey("t1", "u1", "s1"), "r2");
        List<LiveRunEvent> healthy = new ArrayList<>();
        AtomicReference<Throwable> evictedError = new AtomicReference<>();

        try (RedisLiveEventChannel channel = new RedisLiveEventChannel(bridge, options)) {
            channel.subscribe(runKey, new EventSubscriber<>() {
                @Override
                public void onEvent(SequencedEvent<LiveRunEvent> event) {
                    throw new IllegalStateException("boom");
                }

                @Override
                public void onError(Throwable error) {
                    evictedError.set(error);
                }
            });
            channel.subscribe(runKey, envelope -> healthy.add(envelope.event()));

            String redisChannel = RedisKeyLayout.liveChannel("ja", runKey);
            bridge.deliverRaw(redisChannel, "{not-valid-json");
            assertTrue(healthy.isEmpty());

            LiveRunEvent first = new LiveRunEvent(
                    runKey, 1L, 1L, null, new AgentEvent.RunStarted(runKey, "default"));
            LiveRunEvent second = new LiveRunEvent(
                    runKey, 1L, 2L, 5L, new AgentEvent.RunResumed(runKey, "ok", 1));
            channel.publish(runKey, first);
            channel.publish(runKey, second);

            assertEquals(List.of(first, second), healthy);
            assertTrue(evictedError.get() instanceof IllegalStateException);
            assertEquals("boom", evictedError.get().getMessage());
        }
    }

    @Test
    void isolatesPublishFailuresAndHandlesIdempotentClose() {
        FakePubSubBridge bridge = new FakePubSubBridge();
        bridge.failPublish = true;
        RedisLiveEventChannel channel = new RedisLiveEventChannel(bridge, RedisOptions.defaults());
        RunKey runKey = RunKey.of(SessionKey.of("s1"), "r3");
        LiveRunEvent event = new LiveRunEvent(
                runKey, 0L, 0L, null, new AgentEvent.RunStarted(runKey, null));

        assertDoesNotThrow(() -> channel.publish(runKey, event));
        channel.close();
        channel.close();
        assertEquals(1, bridge.closeCalls.get());
    }

    private static final class FakePubSubBridge implements RedisPubSubBridge {
        private final ConcurrentHashMap<String, Consumer<String>> handlers = new ConcurrentHashMap<>();
        private final AtomicInteger subscribeCalls = new AtomicInteger();
        private final AtomicInteger unsubscribeCalls = new AtomicInteger();
        private final AtomicInteger closeCalls = new AtomicInteger();
        private volatile boolean failPublish;
        private volatile boolean failSubscribe;

        @Override
        public void publish(String channel, String payload) {
            if (failPublish) {
                throw new RuntimeException("redis unavailable");
            }
            deliverRaw(channel, payload);
        }

        private void deliverRaw(String channel, String payload) {
            Consumer<String> handler = handlers.get(channel);
            if (handler != null) {
                handler.accept(payload);
            }
        }

        @Override
        public void subscribe(String channel, Consumer<String> messageHandler) {
            subscribeCalls.incrementAndGet();
            if (failSubscribe) {
                throw new IllegalStateException("subscribe failed");
            }
            handlers.put(channel, messageHandler);
        }

        @Override
        public void unsubscribe(String channel) {
            unsubscribeCalls.incrementAndGet();
            handlers.remove(channel);
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
            handlers.clear();
        }
    }
}
