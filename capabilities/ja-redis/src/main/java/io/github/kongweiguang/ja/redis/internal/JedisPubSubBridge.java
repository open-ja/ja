/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis.internal;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPubSub;

/**
 * Single-listener {@link RedisPubSubBridge} backed by a {@link JedisPool}.
 *
 * <p>Uses one lazily started daemon platform thread with dynamic {@code SUBSCRIBE}/{@code
 * UNSUBSCRIBE} so dozens of concurrent runs share a single blocking socket instead of spawning one
 * thread and connection per run. Outbound commands on the active {@link JedisPubSub} are serialized
 * under {@code commandLock} because Jedis's reader/writer connection state is not thread-safe for
 * concurrent subscribe calls.
 *
 * <p>A lightweight per-connection {@code PING} watchdog detects half-open TCP drops and disconnects
 * the underlying socket so the listener loop marks the pooled connection broken and reconnects.
 *
 * @author kongweiguang
 */
public final class JedisPubSubBridge implements RedisPubSubBridge {
    private static final Logger LOGGER = LoggerFactory.getLogger(JedisPubSubBridge.class);
    private static final long INITIAL_BACKOFF_MS = 100L;
    private static final long MAX_BACKOFF_MS = 5_000L;
    private static final long CLOSE_JOIN_TIMEOUT_MS = 2_000L;
    private static final long DEFAULT_PING_INTERVAL_MS = 15_000L;
    private static final long DEFAULT_PONG_TIMEOUT_MS = 5_000L;

    private final JedisPool jedisPool;
    private final boolean ownsPool;
    private final String threadNamePrefix;
    private final long pingIntervalMs;
    private final long pongTimeoutMs;

    private final ConcurrentHashMap<String, Consumer<String>> handlers = new ConcurrentHashMap<>();
    private final java.util.concurrent.locks.ReentrantLock lifecycleLock =
            new java.util.concurrent.locks.ReentrantLock();
    private final java.util.concurrent.locks.Condition lifecycleChanged =
            lifecycleLock.newCondition();
    private final java.util.concurrent.locks.ReentrantLock commandLock =
            new java.util.concurrent.locks.ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong lastPongNanos = new AtomicLong();
    private final AtomicBoolean awaitingPong = new AtomicBoolean(false);

    // Guarded by lifecycleLock.
    private boolean listenerRunning;
    private Thread listenerThread;

    // Guarded by commandLock; activeJedis is volatile so close() can break a stalled socket first.
    private JedisPubSub activePubSub;
    private volatile Jedis activeJedis;
    private final Set<String> subscribedChannels = new HashSet<>();
    private final Set<String> pendingInitial = new HashSet<>();
    private volatile ScheduledExecutorService activeWatchdog;
    private volatile long currentBackoffMs = INITIAL_BACKOFF_MS;

    /** Creates a bridge over a {@link JedisPool} with explicit ownership semantics. */
    public JedisPubSubBridge(JedisPool jedisPool, boolean ownsPool, String threadNamePrefix) {
        this(
                jedisPool,
                ownsPool,
                threadNamePrefix,
                DEFAULT_PING_INTERVAL_MS,
                DEFAULT_PONG_TIMEOUT_MS);
    }

    /** Package-private constructor permitting short watchdog intervals in tests. */
    JedisPubSubBridge(
            JedisPool jedisPool,
            boolean ownsPool,
            String threadNamePrefix,
            long pingIntervalMs,
            long pongTimeoutMs) {
        this.jedisPool = Objects.requireNonNull(jedisPool, "jedisPool");
        this.ownsPool = ownsPool;
        this.threadNamePrefix = Objects.requireNonNull(threadNamePrefix, "threadNamePrefix");
        if (pingIntervalMs <= 0L || pongTimeoutMs <= 0L) {
            throw new IllegalArgumentException("pingIntervalMs and pongTimeoutMs must be positive");
        }
        this.pingIntervalMs = pingIntervalMs;
        this.pongTimeoutMs = pongTimeoutMs;
    }

    @Override
    public void publish(String channel, String payload) {
        Objects.requireNonNull(channel, "channel");
        Objects.requireNonNull(payload, "payload");
        if (closed.get()) {
            return;
        }
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.publish(channel, payload);
        }
    }

    @Override
    public void subscribe(String channel, Consumer<String> messageHandler) {
        Objects.requireNonNull(channel, "channel");
        Objects.requireNonNull(messageHandler, "messageHandler");
        boolean startedNow = false;
        lifecycleLock.lock();
        try {
            if (closed.get()) {
                return;
            }
            handlers.put(channel, messageHandler);
            if (!listenerRunning) {
                listenerRunning = true;
                listenerThread = Thread.ofPlatform()
                        .daemon(true)
                        .name(threadNamePrefix + "-" + Integer.toHexString(System.identityHashCode(this)))
                        .start(this::runListenerLoop);
                startedNow = true;
            }
        } finally {
            lifecycleLock.unlock();
        }
        if (startedNow) {
            return;
        }
        commandLock.lock();
        try {
            if (activePubSub != null && activePubSub.isSubscribed() && subscribedChannels.add(channel)) {
                try {
                    activePubSub.subscribe(channel);
                } catch (RuntimeException failure) {
                    subscribedChannels.remove(channel);
                    LOGGER.debug(
                            "Dynamic Redis SUBSCRIBE failed for channel: {}",
                            safeReason(failure));
                }
            }
        } finally {
            commandLock.unlock();
        }
    }

    @Override
    public void unsubscribe(String channel) {
        Objects.requireNonNull(channel, "channel");
        handlers.remove(channel);
        commandLock.lock();
        try {
            if (activePubSub != null && activePubSub.isSubscribed() && subscribedChannels.contains(channel)) {
                try {
                    activePubSub.unsubscribe(channel);
                } catch (RuntimeException failure) {
                    LOGGER.debug(
                            "Dynamic Redis UNSUBSCRIBE failed for channel: {}",
                            safeReason(failure));
                }
            }
        } finally {
            commandLock.unlock();
        }
    }

    /**
     * Stops the listener loop idempotently.
     *
     * <p>Disconnects (never closes) the active pooled {@link Jedis} outside {@code commandLock} so
     * the underlying socket is marked broken and returned as broken by the owning listener thread's
     * try-with-resources block rather than leaking an actively subscribed socket back into the pool.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        handlers.clear();
        stopActiveWatchdog();
        Thread toJoin;
        lifecycleLock.lock();
        try {
            lifecycleChanged.signalAll();
            toJoin = listenerThread;
        } finally {
            lifecycleLock.unlock();
        }
        // Disconnect any stalled socket before taking commandLock so close() cannot deadlock
        // behind a half-open PING or SUBSCRIBE/UNSUBSCRIBE write holding commandLock.
        Jedis jedisToClose = activeJedis;
        if (jedisToClose != null) {
            disconnectQuietly(jedisToClose);
        }
        commandLock.lock();
        try {
            clearActiveStateLocked();
        } finally {
            commandLock.unlock();
        }
        if (toJoin != null && toJoin != Thread.currentThread()) {
            toJoin.interrupt();
            try {
                toJoin.join(CLOSE_JOIN_TIMEOUT_MS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        if (ownsPool) {
            try {
                jedisPool.close();
            } catch (RuntimeException failure) {
                LOGGER.warn("Failed closing owned JedisPool: {}", safeReason(failure));
            }
        }
    }

    /** Reconnects with bounded exponential backoff while at least one local channel remains. */
    private void runListenerLoop() {
        while (!closed.get()) {
            List<String> initial = new ArrayList<>(handlers.keySet());
            if (initial.isEmpty()) {
                lifecycleLock.lock();
                try {
                    if (closed.get() || handlers.isEmpty()) {
                        currentBackoffMs = INITIAL_BACKOFF_MS;
                        listenerRunning = false;
                        listenerThread = null;
                        return;
                    }
                } finally {
                    lifecycleLock.unlock();
                }
                continue;
            }
            boolean connected = false;
            try (Jedis jedis = jedisPool.getResource()) {
                try {
                    if (closed.get()) {
                        break;
                    }
                    JedisPubSub pubSub = newListenerPubSub();
                    commandLock.lock();
                    try {
                        if (closed.get()) {
                            break;
                        }
                        pendingInitial.clear();
                        pendingInitial.addAll(initial);
                        subscribedChannels.clear();
                        activePubSub = pubSub;
                        activeJedis = jedis;
                    } finally {
                        commandLock.unlock();
                    }
                    lastPongNanos.set(System.nanoTime());
                    awaitingPong.set(false);
                    startWatchdog(pubSub, jedis);
                    connected = true;
                    jedis.subscribe(pubSub, initial.toArray(String[]::new));
                } finally {
                    stopActiveWatchdog();
                    commandLock.lock();
                    try {
                        clearActiveStateLocked();
                    } finally {
                        commandLock.unlock();
                    }
                }
            } catch (RuntimeException failure) {
                if (!closed.get()) {
                    LOGGER.warn(
                            "Redis Pub/Sub listener error ({}); reconnecting in {}ms",
                            safeReason(failure),
                            currentBackoffMs);
                }
            }
            if (closed.get()) {
                break;
            }
            if (!connected || !handlers.isEmpty()) {
                long delay = currentBackoffMs;
                waitBackoff(delay);
                currentBackoffMs = Math.min(MAX_BACKOFF_MS, delay * 2L);
            }
        }
        lifecycleLock.lock();
        try {
            currentBackoffMs = INITIAL_BACKOFF_MS;
            listenerRunning = false;
            listenerThread = null;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Starts a daemon watchdog tied to one active Pub/Sub socket to detect half-open drops. */
    private void startWatchdog(JedisPubSub pubSub, Jedis jedis) {
        if (closed.get()) {
            return;
        }
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            thread.setName(
                    threadNamePrefix
                            + "-ping-"
                            + Integer.toHexString(System.identityHashCode(this)));
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        activeWatchdog = scheduler;
        if (closed.get()) {
            stopActiveWatchdog();
            return;
        }
        scheduler.scheduleWithFixedDelay(
                () -> sendPing(scheduler, pubSub, jedis),
                pingIntervalMs,
                pingIntervalMs,
                TimeUnit.MILLISECONDS);
    }

    private void sendPing(ScheduledExecutorService scheduler, JedisPubSub pubSub, Jedis jedis) {
        long sentAt = System.nanoTime();
        boolean shouldDisconnect = false;
        commandLock.lock();
        try {
            if (closed.get() || activePubSub != pubSub || !pubSub.isSubscribed()) {
                return;
            }
            awaitingPong.set(true);
            try {
                pubSub.ping();
            } catch (RuntimeException failure) {
                LOGGER.debug("Redis Pub/Sub PING failed: {}", safeReason(failure));
                shouldDisconnect = true;
            }
        } finally {
            commandLock.unlock();
        }
        if (shouldDisconnect) {
            disconnectQuietly(jedis);
            return;
        }
        try {
            scheduler.schedule(
                    () -> verifyPong(pubSub, jedis, sentAt),
                    pongTimeoutMs,
                    TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // Watchdog was stopped concurrently during unsubscribe or close.
        }
    }

    private void verifyPong(JedisPubSub pubSub, Jedis jedis, long sentAtNanos) {
        commandLock.lock();
        try {
            if (closed.get() || activePubSub != pubSub) {
                return;
            }
        } finally {
            commandLock.unlock();
        }
        if (awaitingPong.get() && (lastPongNanos.get() - sentAtNanos) < 0L) {
            LOGGER.warn(
                    "Redis Pub/Sub PONG timeout after {}ms; disconnecting to trigger reconnect",
                    pongTimeoutMs);
            disconnectQuietly(jedis);
        }
    }

    private void clearActiveStateLocked() {
        activeJedis = null;
        activePubSub = null;
        subscribedChannels.clear();
        pendingInitial.clear();
    }

    private void stopActiveWatchdog() {
        ScheduledExecutorService scheduler = activeWatchdog;
        activeWatchdog = null;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    /** Creates a {@link JedisPubSub} callback reconciling channels added or removed mid-connect. */
    private JedisPubSub newListenerPubSub() {
        return new JedisPubSub() {
            @Override
            public void onSubscribe(String channel, int subscribedCount) {
                commandLock.lock();
                try {
                    currentBackoffMs = INITIAL_BACKOFF_MS;
                    pendingInitial.remove(channel);
                    subscribedChannels.add(channel);
                    if (closed.get()) {
                        unsubscribe();
                        return;
                    }
                    if (!handlers.containsKey(channel)) {
                        unsubscribe(channel);
                    }
                    // Always reconcile additions queued mid-connect once initial acks finish,
                    // even if one of the initial channels was detached while connecting.
                    if (pendingInitial.isEmpty()) {
                        List<String> additions = new ArrayList<>();
                        for (String desired : handlers.keySet()) {
                            if (subscribedChannels.add(desired)) {
                                additions.add(desired);
                            }
                        }
                        if (!additions.isEmpty()) {
                            subscribe(additions.toArray(String[]::new));
                        }
                    }
                } finally {
                    commandLock.unlock();
                }
            }

            @Override
            public void onUnsubscribe(String channel, int subscribedCount) {
                commandLock.lock();
                try {
                    subscribedChannels.remove(channel);
                    // Never issue SUBSCRIBE from onUnsubscribe when subscribedCount == 0: Jedis
                    // exits jedis.subscribe(...) right after this callback returns, which would
                    // return a Pub/Sub-mode socket with an unread reply back to the pool. The
                    // outer reconnect loop re-subscribes cleanly on a fresh pooled connection.
                    if (subscribedCount > 0
                            && !closed.get()
                            && handlers.containsKey(channel)
                            && subscribedChannels.add(channel)) {
                        try {
                            subscribe(channel);
                        } catch (RuntimeException failure) {
                            subscribedChannels.remove(channel);
                            LOGGER.debug(
                                    "Redis re-SUBSCRIBE after UNSUBSCRIBE failed for channel: {}",
                                    safeReason(failure));
                        }
                    }
                } finally {
                    commandLock.unlock();
                }
            }

            @Override
            public void onPong(String pattern) {
                lastPongNanos.set(System.nanoTime());
                awaitingPong.set(false);
            }

            @Override
            public void onMessage(String channel, String message) {
                Consumer<String> handler = handlers.get(channel);
                if (handler == null) {
                    return;
                }
                try {
                    handler.accept(message);
                } catch (RuntimeException failure) {
                    LOGGER.warn("Redis Pub/Sub handler failed: {}", safeReason(failure));
                }
            }
        };
    }

    private void waitBackoff(long delayMs) {
        lifecycleLock.lock();
        try {
            if (closed.get() || handlers.isEmpty()) {
                return;
            }
            try {
                lifecycleChanged.await(delayMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                // Re-checked via closed flag on next loop iteration.
                Thread.currentThread().interrupt();
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    private static void disconnectQuietly(Jedis jedis) {
        try {
            jedis.disconnect();
        } catch (RuntimeException failure) {
            LOGGER.debug(
                    "Disconnecting active Redis Pub/Sub socket failed: {}",
                    safeReason(failure));
        }
    }

    private static String safeReason(Throwable failure) {
        String message = failure.getMessage();
        return message == null || message.isBlank()
                ? failure.getClass().getSimpleName()
                : failure.getClass().getSimpleName() + ": " + message;
    }
}
