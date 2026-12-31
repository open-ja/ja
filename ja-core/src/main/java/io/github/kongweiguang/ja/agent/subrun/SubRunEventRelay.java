/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.subrun;

import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.EventSubscriber;
import io.github.kongweiguang.ja.ai.stream.SequencedEvent;
import java.time.Clock;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lightweight live-channel relay forwarding selected child run events to a parent run's live
 * channel wrapped in {@link AgentEvent.SubRunEventForwarded}.
 *
 * <p>Forwarded events declare {@link AgentEvent#isMilestone()} as {@code false} so parent durable
 * journals never bloat with child streaming chatter. Every callback and publish operation is
 * strictly fault-isolated so relay errors never disrupt child or parent execution.
 *
 * @author kongweiguang
 */
public final class SubRunEventRelay implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SubRunEventRelay.class);
    private static final int MAX_DELTA_CHARS = 512;
    private static final int MAX_DIAGNOSTIC_CHARS = 256;

    private final RunKey parentRunKey;
    private final RunKey childRunKey;
    private final Clock clock;
    private final BiConsumer<RunKey, AgentEvent> parentLiveSink;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<AutoCloseable> subscription = new AtomicReference<>();

    /** Creates an unattached relay instance; callers attach via {@link #attach}. */
    private SubRunEventRelay(
            RunKey parentRunKey,
            RunKey childRunKey,
            Clock clock,
            BiConsumer<RunKey, AgentEvent> parentLiveSink) {
        this.parentRunKey = Objects.requireNonNull(parentRunKey, "parentRunKey");
        this.childRunKey = Objects.requireNonNull(childRunKey, "childRunKey");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.parentLiveSink = Objects.requireNonNull(parentLiveSink, "parentLiveSink");
    }

    /**
     * Subscribes to {@code childRunKey} on {@code liveEventChannel} and forwards summarized live
     * progress events to {@code parentLiveSink} under {@code parentRunKey}.
     *
     * @param liveEventChannel shared live event broadcast channel
     * @param parentRunKey parent run receiving wrapped progress envelopes
     * @param childRunKey child run whose live events are observed
     * @param clock authoritative clock timestamping forwarded envelopes
     * @param parentLiveSink transient live-channel publisher for the parent run
     * @return idempotent relay handle that unsubscribes on {@link #close()}
     */
    public static SubRunEventRelay attach(
            LiveEventChannel liveEventChannel,
            RunKey parentRunKey,
            RunKey childRunKey,
            Clock clock,
            BiConsumer<RunKey, AgentEvent> parentLiveSink) {
        Objects.requireNonNull(liveEventChannel, "liveEventChannel");
        SubRunEventRelay relay = new SubRunEventRelay(
                parentRunKey, childRunKey, clock, parentLiveSink);
        try {
            AutoCloseable handle = liveEventChannel.subscribe(childRunKey, relay.new ChildSubscriber());
            relay.subscription.set(handle);
            if (relay.closed.get()) {
                relay.closeSubscription();
            }
        } catch (Throwable error) {
            LOGGER.debug(
                    "Failed to attach SubRunEventRelay from child {} to parent {}: {}",
                    childRunKey.runId(),
                    parentRunKey.runId(),
                    safeMessage(error));
        }
        return relay;
    }

    /** Detaches the child subscription idempotently without throwing. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            closeSubscription();
        }
    }

    /** Closes and clears the underlying live-channel subscription handle once. */
    private void closeSubscription() {
        AutoCloseable handle = subscription.getAndSet(null);
        if (handle == null) {
            return;
        }
        try {
            handle.close();
        } catch (Throwable error) {
            LOGGER.debug(
                    "Failed to close SubRunEventRelay for child {}: {}",
                    childRunKey.runId(),
                    safeMessage(error));
        }
    }

    /** Summarizes and forwards one child event when it belongs to the relayed subset. */
    private void forwardIfEligible(AgentEvent event) {
        if (closed.get() || event == null) {
            return;
        }
        Map<String, Object> summary = summarize(event);
        if (summary == null) {
            return;
        }
        try {
            AgentEvent.SubRunEventForwarded envelope = new AgentEvent.SubRunEventForwarded(
                    parentRunKey,
                    childRunKey,
                    AgentEvent.eventType(event),
                    summary,
                    clock.instant());
            parentLiveSink.accept(parentRunKey, envelope);
        } catch (Throwable error) {
            LOGGER.debug(
                    "Failed forwarding child event {} from {} to {}: {}",
                    AgentEvent.eventType(event),
                    childRunKey.runId(),
                    parentRunKey.runId(),
                    safeMessage(error));
        }
    }

    /**
     * Builds a bounded, sanitized summary payload for forwarded child event types, or returns
     * {@code null} when the event is intentionally excluded from parent forwarding.
     */
    private static Map<String, Object> summarize(AgentEvent event) {
        return switch (event) {
            case AgentEvent.MessageDelta delta -> summarizeDelta(delta);
            case AgentEvent.ToolExecutionStart start -> JsonMaps.builder()
                    .put("toolCallId", start.toolCallId())
                    .put("toolName", start.toolName())
                    .put("attempt", start.attempt())
                    .build();
            case AgentEvent.ToolExecutionEnd end -> JsonMaps.builder()
                    .put("toolCallId", end.toolCallId())
                    .put("toolName", end.toolName())
                    .put("isError", end.result().isError())
                    .build();
            case AgentEvent.SuspensionOpened opened -> JsonMaps.builder()
                    .put("batchId", opened.batch().batchId())
                    .put("itemCount", opened.batch().items().size())
                    .build();
            case AgentEvent.SuspensionItemResolved resolved -> JsonMaps.builder()
                    .put("batchId", resolved.batchId())
                    .put("itemId", resolved.item().itemId())
                    .put("state", resolved.item().state().name())
                    .build();
            case AgentEvent.RunPaused paused -> JsonMaps.builder()
                    .put("actor", paused.actor())
                    .put("reason", SensitiveDataSanitizer.sanitizeDiagnostic(
                            paused.reason(), MAX_DIAGNOSTIC_CHARS))
                    .build();
            case AgentEvent.RunCompleted completed -> JsonMaps.builder()
                    .put("terminalState", completed.result().state().name())
                    .build();
            case AgentEvent.RunFailed failed -> {
                JsonMaps.Builder builder = JsonMaps.builder()
                        .put("terminalState", failed.terminalState().name());
                if (failed.error() != null && failed.error().code() != null) {
                    builder.put("errorCode", failed.error().code());
                }
                yield builder.build();
            }
            default -> null;
        };
    }

    /** Extracts a compact text summary from assistant streaming deltas without large partials. */
    private static Map<String, Object> summarizeDelta(AgentEvent.MessageDelta deltaEvent) {
        AssistantMessageEvent delta = deltaEvent.delta();
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("attemptId", deltaEvent.attemptId());
        if (delta instanceof AssistantMessageEvent.TextDelta textDelta) {
            builder.put("deltaType", "text");
            builder.put("text", SensitiveDataSanitizer.sanitizeDiagnostic(
                    textDelta.delta(), MAX_DELTA_CHARS));
            return builder.build();
        }
        if (delta instanceof AssistantMessageEvent.ThinkingDelta thinkingDelta) {
            builder.put("deltaType", "thinking");
            builder.put("text", SensitiveDataSanitizer.sanitizeDiagnostic(
                    thinkingDelta.delta(), MAX_DELTA_CHARS));
            return builder.build();
        }
        if (delta instanceof AssistantMessageEvent.ToolCallStart toolCallStart) {
            builder.put("deltaType", "tool_call_start");
            builder.put("toolName", toolCallStart.toolName());
            return builder.build();
        }
        return null;
    }

    /** Returns a redacted, bounded diagnostic string for relay failure logging. */
    private static String safeMessage(Throwable error) {
        String raw = error.getMessage() == null || error.getMessage().isBlank()
                ? error.getClass().getSimpleName()
                : error.getMessage();
        return SensitiveDataSanitizer.sanitizeDiagnostic(raw, MAX_DIAGNOSTIC_CHARS);
    }

    /** Fault-isolated subscriber forwarding child live envelopes to the parent sink. */
    private final class ChildSubscriber implements EventSubscriber<LiveRunEvent> {
        @Override
        public void onEvent(SequencedEvent<LiveRunEvent> sequenced) {
            try {
                if (sequenced == null || sequenced.event() == null) {
                    return;
                }
                forwardIfEligible(sequenced.event().event());
            } catch (Throwable error) {
                LOGGER.debug(
                        "Failed handling child live event for {}: {}",
                        childRunKey.runId(),
                        safeMessage(error));
            }
        }

        @Override
        public void onError(Throwable error) {
            LOGGER.debug(
                    "SubRunEventRelay observed error on child {}: {}",
                    childRunKey.runId(),
                    error == null ? "unknown" : safeMessage(error));
        }

        @Override
        public void onComplete() {
            close();
        }
    }
}
