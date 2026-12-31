/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.observability.micrometer;

import io.github.kongweiguang.ja.agent.context.CompactionStatus;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Micrometer Observation tracing facade for agent runs, turns, model calls, tools, suspensions,
 * and compactions with OpenTelemetry {@code gen_ai.*} semantic convention key-values.
 *
 * <p>Parent-child links are always set explicitly on each {@link Observation.Context}; this module
 * never opens scopes or relies on {@code ThreadLocal} propagation, keeping observations accurate
 * across virtual threads and async stages. Unbounded attributes (token counts, tool call IDs) are
 * recorded solely as high-cardinality key-values. Contains zero OpenTelemetry API imports.
 *
 * @author kongweiguang
 */
public final class MicrometerAgentObservation {
    private static final Logger LOGGER = LoggerFactory.getLogger(MicrometerAgentObservation.class);

    public static final String RUN = "ja.agent.run";
    public static final String TURN = "ja.agent.turn";
    public static final String MODEL = "ja.agent.model";
    public static final String TOOL = "ja.agent.tool";
    public static final String APPROVAL = "ja.agent.approval";
    public static final String SUSPENSION = "ja.agent.suspension";
    public static final String COMPACTION = "ja.agent.compaction";

    private final ObservationRegistry registry;
    private final LowCardinalityTags tags;
    private final boolean tracingEnabled;

    /** Creates an observation facade using the secure default options. */
    public MicrometerAgentObservation(ObservationRegistry registry) {
        this(registry, JaObservabilityOptions.defaults());
    }

    /**
     * Creates an observation facade. Registry usability is re-checked lazily because Micrometer
     * reports itself as no-op until at least one handler is registered.
     */
    public MicrometerAgentObservation(ObservationRegistry registry, JaObservabilityOptions options) {
        JaObservabilityOptions effective =
                options == null ? JaObservabilityOptions.defaults() : options;
        this.tags = new LowCardinalityTags(effective);
        this.registry = registry;
        this.tracingEnabled =
                effective.tracingEnabled() && registry != null && registry != ObservationRegistry.NOOP;
    }

    /** Safely determines whether the registry is currently usable without propagating failures. */
    private boolean isActive() {
        if (!tracingEnabled || registry == null || registry == ObservationRegistry.NOOP) {
            return false;
        }
        try {
            return !registry.isNoop();
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to inspect Ja observation registry", failure);
            return false;
        }
    }

    /** Returns whether tracing observations are currently enabled and backed by handlers. */
    public boolean enabled() {
        return isActive();
    }

    /** Opens a per-run observation session with no global registry calls until the run starts. */
    public RunObservation newRunObservation() {
        return new RunObservation();
    }

    /**
     * Creates and explicitly links an observation. Passing {@code null} as parent explicitly clears
     * any thread-local parent so root segments never inherit unrelated caller context.
     */
    private Observation startObservation(
            String name,
            Observation parent,
            Map<String, String> lowCardinalityKeyValues,
            Map<String, String> highCardinalityKeyValues) {
        try {
            if (!isActive()) {
                return null;
            }
            Observation observation = Observation.createNotStarted(name, registry);
            if (observation == null || observation == Observation.NOOP || observation.isNoop()) {
                return null;
            }
            observation.parentObservation(parent);
            if (lowCardinalityKeyValues != null) {
                lowCardinalityKeyValues.forEach(observation::lowCardinalityKeyValue);
            }
            if (highCardinalityKeyValues != null) {
                highCardinalityKeyValues.forEach(observation::highCardinalityKeyValue);
            }
            observation.start();
            return observation;
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to start Ja observation {}", name, failure);
            return null;
        }
    }

    private void stopObservation(Observation observation, String outcome) {
        try {
            if (observation == null || observation == Observation.NOOP) {
                return;
            }
            if (outcome != null) {
                observation.lowCardinalityKeyValue("outcome", tags.outcome(outcome));
            }
            observation.stop();
        } catch (RuntimeException failure) {
            LOGGER.debug("Failed to stop Ja observation", failure);
        }
    }

    private Map<String, String> modelKeyValues(String provider, String api, String model) {
        String p = tags.provider(provider);
        String a = tags.api(api);
        String m = tags.model(model);
        return Map.of(
                "provider", p,
                "api", a,
                "model", m,
                LowCardinalityTags.GEN_AI_SYSTEM, p,
                LowCardinalityTags.GEN_AI_REQUEST_MODEL, m,
                LowCardinalityTags.GEN_AI_OPERATION_NAME, tags.operationName("chat"));
    }

    private Map<String, String> toolKeyValues(String toolName) {
        String t = tags.tool(toolName);
        return Map.of(
                "tool", t,
                LowCardinalityTags.GEN_AI_TOOL_NAME, t,
                LowCardinalityTags.GEN_AI_OPERATION_NAME, tags.operationName("execute_tool"));
    }

    private Map<String, String> runKeyValues() {
        return Map.of(LowCardinalityTags.GEN_AI_OPERATION_NAME, tags.operationName("invoke_agent"));
    }

    /**
     * Per-run observation state machine. One instance belongs to one logical run while events may
     * arrive on different virtual threads.
     *
     * @author kongweiguang
     */
    public final class RunObservation {
        private final Object lock = new Object();
        private Observation runObservation;
        private Observation previousSegment;
        private Observation turnObservation;
        private Integer activeTurnIndex;
        private Observation suspensionObservation;
        private Observation compactionObservation;
        private final Map<String, Observation> modelObservations = new HashMap<>();
        private final Map<String, Observation> toolObservations = new HashMap<>();
        private volatile boolean hasOpenObservation;

        private RunObservation() {
        }

        private Observation currentParentLocked() {
            return turnObservation != null ? turnObservation : runObservation;
        }

        private void guarded(String action, Runnable task) {
            try {
                synchronized (lock) {
                    task.run();
                }
            } catch (RuntimeException failure) {
                LOGGER.debug("Failed to {} Ja observation", action, failure);
            }
        }

        /** Starts the explicit root run segment with no implicit thread-local parent. */
        public void onRunStarted() {
            if (!isActive()) {
                return;
            }
            guarded("start run", () -> {
                if (runObservation != null) {
                    return;
                }
                previousSegment = null;
                runObservation = startObservation(RUN, null, runKeyValues(), null);
                if (runObservation != null) {
                    hasOpenObservation = true;
                }
            });
        }

        /** Starts one child turn observation under the current run segment. */
        public void onTurnStarted(int turnIndex) {
            if (!isActive()) {
                return;
            }
            guarded("start turn", () -> {
                if (activeTurnIndex != null && activeTurnIndex == turnIndex) {
                    return;
                }
                if (turnObservation != null) {
                    stopObservation(turnObservation, null);
                }
                activeTurnIndex = turnIndex;
                turnObservation = startObservation(TURN, runObservation, null, null);
                hasOpenObservation = true;
            });
        }

        /** Finishes the active turn observation with a low-cardinality outcome. */
        public void onTurnEnded(int turnIndex, String outcome) {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            guarded("finish turn", () -> {
                if (activeTurnIndex == null || activeTurnIndex != turnIndex) {
                    return;
                }
                stopObservation(turnObservation, outcome);
                turnObservation = null;
                activeTurnIndex = null;
            });
        }

        /** Starts one model observation as a child of the active turn (or run fallback). */
        public void onModelStarted(String key, String provider, String api, String model) {
            if (!isActive()) {
                return;
            }
            guarded("start model", () -> {
                if (key == null) {
                    return;
                }
                Observation previous = modelObservations.remove(key);
                if (previous != null) {
                    stopObservation(previous, null);
                }
                Observation observation = startObservation(
                        MODEL, currentParentLocked(), modelKeyValues(provider, api, model), null);
                if (observation != null) {
                    modelObservations.put(key, observation);
                    hasOpenObservation = true;
                }
            });
        }

        public void onModelEnded(String key, String outcome) {
            onModelEnded(key, outcome, null, null);
        }

        /**
         * Stops a model observation attaching normalized finish reason as low-cardinality and token
         * usage strictly as high-cardinality (span-only) key-values.
         */
        public void onModelEnded(String key, String outcome, String stopReason, Usage usage) {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            guarded("finish model", () -> {
                if (key == null) {
                    return;
                }
                Observation observation = modelObservations.remove(key);
                if (observation == null || observation == Observation.NOOP) {
                    return;
                }
                if (stopReason != null && !stopReason.isBlank()) {
                    observation.lowCardinalityKeyValue(
                            LowCardinalityTags.GEN_AI_RESPONSE_FINISH_REASONS,
                            tags.finishReason(stopReason));
                }
                if (usage != null) {
                    if (usage.inputTokens() > 0L) {
                        observation.highCardinalityKeyValue(
                                LowCardinalityTags.GEN_AI_USAGE_INPUT_TOKENS,
                                Long.toString(usage.inputTokens()));
                    }
                    if (usage.outputTokens() > 0L) {
                        observation.highCardinalityKeyValue(
                                LowCardinalityTags.GEN_AI_USAGE_OUTPUT_TOKENS,
                                Long.toString(usage.outputTokens()));
                    }
                }
                stopObservation(observation, outcome);
            });
        }

        /** Starts one tool observation as a child of the active turn (or run fallback). */
        public void onToolStarted(String toolCallId, String toolName) {
            if (!isActive()) {
                return;
            }
            guarded("start tool", () -> {
                if (toolCallId == null || toolObservations.containsKey(toolCallId)) {
                    return;
                }
                Map<String, String> high = toolCallId.isBlank()
                        ? Map.of()
                        : Map.of(LowCardinalityTags.GEN_AI_TOOL_CALL_ID, toolCallId);
                Observation observation = startObservation(TOOL, currentParentLocked(), toolKeyValues(toolName), high);
                if (observation != null) {
                    toolObservations.put(toolCallId, observation);
                    hasOpenObservation = true;
                }
            });
        }

        /** Stops a tool observation with its low-cardinality outcome. */
        public void onToolEnded(String toolCallId, String outcome) {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            guarded("finish tool", () -> {
                if (toolCallId != null) {
                    stopObservation(toolObservations.remove(toolCallId), outcome);
                }
            });
        }

        /** Starts a suspension observation using the approval observation name for legacy callers. */
        public void onApprovalRequested() {
            onSuspensionOpened(APPROVAL, "approval");
        }

        /** Starts a unified suspension observation replacing any prior open suspension span. */
        public void onSuspensionOpened(String kind) {
            onSuspensionOpened(SUSPENSION, kind);
        }

        private void onSuspensionOpened(String observationName, String kind) {
            if (!isActive()) {
                return;
            }
            guarded("start suspension", () -> {
                if (suspensionObservation != null) {
                    stopObservation(suspensionObservation, null);
                }
                suspensionObservation = startObservation(
                        observationName, currentParentLocked(), Map.of("kind", normalizeSuspensionKind(kind)), null);
                if (suspensionObservation != null) {
                    hasOpenObservation = true;
                }
            });
        }

        private static String normalizeSuspensionKind(String kind) {
            if (kind == null || kind.isBlank()) {
                return LowCardinalityTags.OTHER;
            }
            return switch (kind.strip().toLowerCase(Locale.ROOT)) {
                case "approval" -> "approval";
                case "input" -> "input";
                case "external_call", "external-call" -> "external_call";
                case "child_wait", "child-wait" -> "child_wait";
                case "paused", "pause" -> "paused";
                default -> LowCardinalityTags.OTHER;
            };
        }

        /** Starts a compaction observation under the active turn (or run fallback). */
        public void onCompactionStarted(String trigger) {
            if (!isActive()) {
                return;
            }
            guarded("start compaction", () -> {
                if (compactionObservation != null) {
                    stopObservation(compactionObservation, null);
                }
                Map<String, String> values = Map.of(
                        "trigger", tags.compactionTrigger(trigger),
                        LowCardinalityTags.GEN_AI_OPERATION_NAME, tags.operationName("compaction"));
                compactionObservation = startObservation(COMPACTION, currentParentLocked(), values, null);
                if (compactionObservation != null) {
                    hasOpenObservation = true;
                }
            });
        }

        /** Closes the active compaction observation across all four {@link CompactionStatus} values. */
        public void onCompactionEnded(String trigger, String strategy, CompactionStatus status, String reason) {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            String skipReason = status == CompactionStatus.SKIPPED && reason != null && !reason.isBlank()
                    ? tags.compactionSkipReason(reason)
                    : null;
            finishCompaction(trigger, strategy, tags.compactionStatus(status), "reason", skipReason);
        }

        /** Closes the active compaction observation with a string outcome and optional recoverability flag. */
        public void onCompactionEnded(String trigger, String strategy, String outcome, Boolean recoverable) {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            String normalizedOutcome = switch (outcome == null ? "" : outcome.toLowerCase(Locale.ROOT)) {
                case "applied" -> "applied";
                case "skipped" -> "skipped";
                case "failed" -> "failed";
                case "cancelled", "canceled" -> "cancelled";
                default -> LowCardinalityTags.OTHER;
            };
            String recoverableValue = recoverable == null ? null : Boolean.toString(recoverable);
            finishCompaction(trigger, strategy, normalizedOutcome, "recoverable", recoverableValue);
        }

        private void finishCompaction(
                String trigger, String strategy, String normalizedOutcome, String extraKey, String extraValue) {
            guarded("finish compaction", () -> {
                Observation observation = compactionObservation;
                compactionObservation = null;
                if (observation == null || observation == Observation.NOOP) {
                    return;
                }
                observation.lowCardinalityKeyValue("trigger", tags.compactionTrigger(trigger));
                observation.lowCardinalityKeyValue("strategy", tags.compactionStrategy(strategy));
                observation.lowCardinalityKeyValue("outcome", normalizedOutcome);
                if (extraValue != null) {
                    observation.lowCardinalityKeyValue(extraKey, extraValue);
                }
                observation.stop();
            });
        }

        /** Stops active spans on suspension and remembers the run segment as parent for resume. */
        public void onSuspended() {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            guarded("suspend", () -> {
                stopOpenChildren(null);
                if (runObservation != null) {
                    stopObservation(runObservation, null);
                    previousSegment = runObservation;
                    runObservation = null;
                }
            });
        }

        /** Opens a fresh run segment linked to the pre-suspension segment and reopens an active turn. */
        public void onResumed() {
            if (!isActive()) {
                return;
            }
            guarded("resume", () -> {
                if (runObservation != null) {
                    return;
                }
                Observation parent = previousSegment;
                previousSegment = null;
                runObservation = startObservation(RUN, parent, runKeyValues(), null);
                if (activeTurnIndex != null) {
                    turnObservation = startObservation(TURN, runObservation, null, null);
                }
                if (runObservation != null || turnObservation != null) {
                    hasOpenObservation = true;
                }
            });
        }

        /** Stops all remaining observations and attaches the terminal outcome to open spans. */
        public void onTerminal(String outcome) {
            if (!isActive() && !hasOpenObservation) {
                return;
            }
            guarded("finish run", () -> {
                stopOpenChildren(outcome);
                activeTurnIndex = null;
                stopObservation(runObservation, outcome);
                runObservation = null;
                previousSegment = null;
                hasOpenObservation = false;
            });
        }

        private void stopOpenChildren(String outcome) {
            if (compactionObservation != null) {
                stopObservation(compactionObservation, outcome);
                compactionObservation = null;
            }
            if (suspensionObservation != null) {
                stopObservation(suspensionObservation, outcome);
                suspensionObservation = null;
            }
            stopAll(modelObservations, outcome);
            stopAll(toolObservations, outcome);
            if (turnObservation != null) {
                stopObservation(turnObservation, outcome);
                turnObservation = null;
            }
        }

        private void stopAll(Map<String, Observation> observations, String outcome) {
            if (!observations.isEmpty()) {
                for (Observation observation : new ArrayList<>(observations.values())) {
                    stopObservation(observation, outcome);
                }
                observations.clear();
            }
        }
    }
}
