/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.governance;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Sliding-window loop detector flagging repeated identical tool calls and consecutive failures.
 *
 * <p>Exempt tools (for example interactive waits such as {@code ask_user} and {@code
 * wait_subtasks}) are bypassed completely so they neither trigger escalation nor disturb the
 * failure streak of real tool work. Arguments are hashed over canonical JSON with sorted object
 * keys and scale-normalized numbers so key reordering or trailing decimal zeros cannot evade loop
 * detection.
 *
 * @author kongweiguang
 */
public final class LoopGuardEngine {
    private static final LoopGuardDecision CONTINUE = new LoopGuardDecision.Continue();

    private final Object lock = new Object();
    private final LoopGuardPolicy policy;
    private final Deque<CallRecord> window = new ArrayDeque<>();
    private final Set<CallSignature> warnedSignatures = new HashSet<>();
    private int consecutiveFailures;
    private boolean failureWarned;

    /**
     * Creates an engine governed by the supplied immutable policy.
     *
     * @param policy loop-detection thresholds and exempted tool names
     */
    public LoopGuardEngine(LoopGuardPolicy policy) {
        this.policy = Objects.requireNonNull(policy, "policy");
    }

    /** Returns the policy enforced by this engine. */
    public LoopGuardPolicy policy() {
        return policy;
    }

    /**
     * Records a non-exempt tool invocation and returns whether to continue, warn once for
     * self-correction, or terminate the run.
     *
     * <p>The first hit at {@code repeatThreshold} or {@code consecutiveFailureThreshold} emits
     * {@link LoopGuardDecision.WarnAndSelfCorrect}; a subsequent hit after warning (or strictly
     * above the threshold) emits {@link LoopGuardDecision.Terminate}. Warned signatures persist
     * until {@link #reset()} so oscillating out of the window cannot grant unlimited warnings.
     *
     * @param toolName invoked tool name
     * @param arguments tool call arguments, or {@code null} treated as an empty object
     * @param isError whether the invocation failed
     * @return loop escalation decision
     */
    public LoopGuardDecision recordCall(String toolName, Map<String, Object> arguments, boolean isError) {
        Objects.requireNonNull(toolName, "toolName");
        if (!policy.enabled() || policy.isExempt(toolName)) {
            return CONTINUE;
        }

        String argsHash = canonicalArgsSha256(arguments == null ? Map.of() : arguments);
        CallSignature signature = new CallSignature(toolName, argsHash);

        synchronized (lock) {
            window.addLast(new CallRecord(signature, isError));
            while (window.size() > policy.windowSize()) {
                window.removeFirst();
            }

            if (isError) {
                consecutiveFailures++;
            } else {
                consecutiveFailures = 0;
                failureWarned = false;
            }

            int repeatCount = countOccurrences(signature);
            boolean repeatExceeded = repeatCount > policy.repeatThreshold();
            boolean repeatHit = repeatCount >= policy.repeatThreshold();
            boolean failureExceeded = consecutiveFailures > policy.consecutiveFailureThreshold();
            boolean failureHit = consecutiveFailures >= policy.consecutiveFailureThreshold();

            if (repeatExceeded || (repeatHit && warnedSignatures.contains(signature))) {
                return new LoopGuardDecision.Terminate(repeatReason(toolName, repeatCount));
            }
            if (failureExceeded || (failureHit && failureWarned)) {
                return new LoopGuardDecision.Terminate(failureReason(consecutiveFailures));
            }
            if (repeatHit) {
                warnedSignatures.add(signature);
                return new LoopGuardDecision.WarnAndSelfCorrect(
                        repeatReason(toolName, repeatCount),
                        "Tool '"
                                + toolName
                                + "' was called repeatedly with identical arguments. "
                                + "Change strategy, adjust arguments, or summarize the blocker.");
            }
            if (failureHit) {
                failureWarned = true;
                return new LoopGuardDecision.WarnAndSelfCorrect(
                        failureReason(consecutiveFailures),
                        "Recent tool calls failed consecutively. Inspect the error details, "
                                + "try a different approach, or stop and explain the failure.");
            }
            return CONTINUE;
        }
    }

    /** Clears all recorded call history, failure streaks, and warning flags. */
    public void reset() {
        synchronized (lock) {
            window.clear();
            warnedSignatures.clear();
            consecutiveFailures = 0;
            failureWarned = false;
        }
    }

    private int countOccurrences(CallSignature signature) {
        int count = 0;
        for (CallRecord record : window) {
            if (record.signature().equals(signature)) {
                count++;
            }
        }
        return count;
    }

    private static String repeatReason(String toolName, int count) {
        return "Repeated identical tool call '" + toolName + "' observed " + count + " times";
    }

    private static String failureReason(int count) {
        return "Consecutive tool failures reached " + count;
    }

    private static String canonicalArgsSha256(Map<String, Object> arguments) {
        String canonical = JsonMaps.canonical(arguments);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException error) {
            throw JaException.internalError("SHA-256 is unavailable", error);
        }
    }

    private record CallSignature(String toolName, String argsHash) {
    }

    private record CallRecord(CallSignature signature, boolean isError) {
    }
}
