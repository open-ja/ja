/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis.internal;

import java.util.function.Consumer;

/**
 * Minimal Pub/Sub transport abstraction enabling deterministic offline testing of Redis channels.
 *
 * @author kongweiguang
 */
public interface RedisPubSubBridge extends AutoCloseable {
    /** Publishes one UTF-8 payload string to {@code channel}. */
    void publish(String channel, String payload);

    /** Registers a message callback for {@code channel} on the shared listener connection. */
    void subscribe(String channel, Consumer<String> messageHandler);

    /** Removes the local callback for {@code channel} and unsubscribes from Redis. */
    void unsubscribe(String channel);

    /** Stops the listener loop and closes any owned pool resources idempotently. */
    @Override
    void close();
}
