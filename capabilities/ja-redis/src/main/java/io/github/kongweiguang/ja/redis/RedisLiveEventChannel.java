/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEventCodec;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import io.github.kongweiguang.ja.redis.internal.JedisPubSubBridge;
import io.github.kongweiguang.ja.redis.internal.RedisKeyLayout;
import io.github.kongweiguang.ja.redis.internal.RedisPubSubBridge;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.JedisPool;

/**
 * Redis Pub/Sub backed {@link LiveEventChannel} enabling cross-node streaming fan-out.
 *
 * <p>All active runs share one lazily started listener socket managed by {@link JedisPubSubBridge},
 * while local subscribers are stored in per-channel {@link CopyOnWriteArrayList} buckets so
 * dispatch stays lock-free and isolated per subscriber. Publish errors are logged and swallowed
 * because live events are transient and durable journals remain the source of truth.
 *
 * @author kongweiguang
 */
public final class RedisLiveEventChannel implements LiveEventChannel {
    private static final Logger LOGGER = LoggerFactory.getLogger(RedisLiveEventChannel.class);
    private static final String THREAD_NAME_PREFIX = "ja-redis-live-sub";

    private final RedisPubSubBridge bridge;
    private final RedisOptions options;
    private final LiveRunEventCodec codec = new LiveRunEventCodec();
    private final ConcurrentHashMap<String, ChannelBucket> buckets = new ConcurrentHashMap<>();
    private final java.util.concurrent.locks.ReentrantLock channelLock =
            new java.util.concurrent.locks.ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Creates a live event channel owning its internally constructed {@link JedisPool}.
     *
     * @param options validated Redis connection and namespace settings
     */
    public RedisLiveEventChannel(RedisOptions options) {
        this(
                new JedisPubSubBridge(
                        Objects.requireNonNull(options, "options").createPool(),
                        true,
                        THREAD_NAME_PREFIX),
                options);
    }

    /**
     * Creates a live event channel sharing a caller-owned {@link JedisPool}.
     *
     * <p>The supplied pool is never closed by {@link #close()}.
     *
     * @param jedisPool caller-managed Jedis connection pool
     * @param options validated Redis namespace and timeout settings
     */
    public RedisLiveEventChannel(JedisPool jedisPool, RedisOptions options) {
        this(
                new JedisPubSubBridge(
                        Objects.requireNonNull(jedisPool, "jedisPool"),
                        false,
                        THREAD_NAME_PREFIX),
                Objects.requireNonNull(options, "options"));
    }

    /** Package-private constructor accepting a fake transport bridge for offline unit testing. */
    RedisLiveEventChannel(RedisPubSubBridge bridge, RedisOptions options) {
        this.bridge = Objects.requireNonNull(bridge, "bridge");
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Encodes and publishes one {@link LiveRunEvent} to its hashed per-run Redis channel.
     *
     * <p>Transient broker or codec failures are isolated so streaming outages never abort a run.
     */
    @Override
    public void publish(RunKey runKey, LiveRunEvent event) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(event, "event");
        if (closed.get()) {
            return;
        }
        String channel = RedisKeyLayout.liveChannel(options.keyPrefix(), runKey);
        try {
            String payload = codec.encode(event);
            bridge.publish(channel, payload);
        } catch (RuntimeException failure) {
            LOGGER.warn(
                    "Failed publishing live event for run {} ({})",
                    runKey.runId(),
                    safeReason(failure));
        }
    }

    /**
     * Registers a subscriber for {@code runKey} and lazily subscribes to the Redis channel.
     *
     * @return idempotent closeable handle detaching only this subscriber and unsubscribing from
     *     Redis once the last local subscriber for the run detaches
     */
    @Override
    public AutoCloseable subscribe(RunKey runKey, EventSubscriber<LiveRunEvent> subscriber) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(subscriber, "subscriber");
        String channel = RedisKeyLayout.liveChannel(options.keyPrefix(), runKey);
        SubscriberEntry entry = new SubscriberEntry(subscriber);
        channelLock.lock();
        try {
            if (closed.get()) {
                return () -> {
                    // Registration on a closed channel is intentionally a no-op.
                };
            }
            ChannelBucket bucket = buckets.computeIfAbsent(channel, ignored -> new ChannelBucket());
            boolean first = bucket.subscribers.isEmpty();
            bucket.subscribers.add(entry);
            if (first) {
                try {
                    bridge.subscribe(channel, payload -> dispatch(channel, payload));
                } catch (RuntimeException failure) {
                    // Roll back the local registration and empty bucket so failed subscribes never leak.
                    bucket.subscribers.remove(entry);
                    if (bucket.subscribers.isEmpty()) {
                        buckets.remove(channel, bucket);
                    }
                    throw failure;
                }
            }
        } finally {
            channelLock.unlock();
        }
        return () -> removeEntry(channel, entry);
    }

    /** Idempotently clears local subscribers, stops the listener thread, and closes owned pools. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        channelLock.lock();
        try {
            buckets.clear();
        } finally {
            channelLock.unlock();
        }
        bridge.close();
    }

    /** Decodes one inbound Redis payload and fans it out without blocking sibling subscribers. */
    private void dispatch(String channel, String rawPayload) {
        ChannelBucket bucket = buckets.get(channel);
        if (bucket == null || bucket.subscribers.isEmpty()) {
            return;
        }
        LiveRunEvent decoded;
        try {
            decoded = codec.decode(rawPayload);
        } catch (RuntimeException failure) {
            LOGGER.debug("Ignoring malformed live event payload ({})", safeReason(failure));
            return;
        }
        SequencedEvent<LiveRunEvent> envelope =
                new SequencedEvent<>(bucket.nextEnvelopeSequence(), Instant.now(), decoded);
        for (SubscriberEntry entry : bucket.subscribers) {
            if (!entry.isActive()) {
                continue;
            }
            try {
                entry.subscriber().onEvent(envelope);
            } catch (RuntimeException failure) {
                if (removeEntry(channel, entry)) {
                    notifyErrorSafely(entry.subscriber(), failure);
                }
            }
        }
    }

    /** Detaches one entry idempotently and unsubscribes from Redis when its bucket empties. */
    private boolean removeEntry(String channel, SubscriberEntry entry) {
        if (!entry.deactivate()) {
            return false;
        }
        channelLock.lock();
        try {
            ChannelBucket bucket = buckets.get(channel);
            if (bucket == null) {
                return true;
            }
            bucket.subscribers.remove(entry);
            if (bucket.subscribers.isEmpty()) {
                buckets.remove(channel);
                bridge.unsubscribe(channel);
            }
        } finally {
            channelLock.unlock();
        }
        return true;
    }

    private static void notifyErrorSafely(
            EventSubscriber<LiveRunEvent> subscriber, RuntimeException failure) {
        try {
            subscriber.onError(failure);
        } catch (RuntimeException ignored) {
            // Faulty error callbacks must not disrupt sibling subscribers or the listener thread.
        }
    }

    private static String safeReason(Throwable failure) {
        String message = failure.getMessage();
        return message == null || message.isBlank()
                ? failure.getClass().getSimpleName()
                : failure.getClass().getSimpleName() + ": " + message;
    }

    /** Per-channel subscriber list paired with a strictly positive monotonic envelope sequence. */
    private static final class ChannelBucket {
        private final CopyOnWriteArrayList<SubscriberEntry> subscribers = new CopyOnWriteArrayList<>();
        private final AtomicLong envelopeSequence = new AtomicLong();

        private long nextEnvelopeSequence() {
            return envelopeSequence.incrementAndGet();
        }
    }

    /** Tracks one subscriber together with its one-shot active flag for idempotent removal. */
    private static final class SubscriberEntry {
        private final EventSubscriber<LiveRunEvent> subscriber;
        private final AtomicBoolean active = new AtomicBoolean(true);

        private SubscriberEntry(EventSubscriber<LiveRunEvent> subscriber) {
            this.subscriber = subscriber;
        }

        private EventSubscriber<LiveRunEvent> subscriber() {
            return subscriber;
        }

        private boolean isActive() {
            return active.get();
        }

        private boolean deactivate() {
            return active.compareAndSet(true, false);
        }
    }
}
