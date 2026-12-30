/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery;

/**
 * Per-connection factory creating an isolated {@link WireTranslationSession} for each subscription.
 *
 * <p>Decouples {@link EventDelivery}'s subscribe-before-replay, catch-up, backpressure, and gap
 * detection engine from any specific wire format so native Ja SSE and external protocol adapters
 * (OpenAI, Anthropic, Gemini, AG-UI, Vercel AI SDK) plug in through one uniform SPI.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface WireEventTranslator {
    /**
     * Opens one isolated, stateful translation session bound to a single delivery subscription.
     *
     * @param context immutable stream identity, epoch, initial cursor, and attributes
     * @return non-null translation session owned exclusively by the subscription
     */
    WireTranslationSession open(WireSessionContext context);
}
