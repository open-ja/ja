/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.RecoveryCursor;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.tool.internal.NetworkntJsonSchemaValidator;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link RunRecoveryScanner#scanOnce()} computes its keyset {@link RecoveryCursor}
 * before shuffling each page so multi-page sweeps visit every recoverable run exactly once.
 *
 * @author kongweiguang
 */
class RunRecoveryScannerShuffleTest {
    private static final Instant BASE_TIME = Instant.parse("2026-12-29T00:00:00Z");

    @Test
    void multiPageScanVisitsEveryRecoverableRunOnceDespiteShuffling() {
        Clock clock = Clock.fixed(BASE_TIME, ZoneOffset.UTC);
        InMemoryAgentStore backing = new InMemoryAgentStore(clock);
        ModelRef model = ModelRef.mock("m");
        RunProfile profile = RunProfile.defaults("p", model);

        Set<RunKey> expected = new HashSet<>();
        for (int i = 1; i <= 7; i++) {
            String suffix = String.format("%02d", i);
            RunKey key = startExpiredRun(
                    backing, profile, "s-shuffle-" + suffix, "r-shuffle-" + suffix);
            expected.add(key);
        }

        List<RecoveryCursor> requestedCursors = new ArrayList<>();
        List<RecoveryCursor> unshuffledPageLastCursors = new ArrayList<>();
        List<RunKey> claimed = new ArrayList<>();
        List<RunKey> attemptedClaims = new ArrayList<>();

        // Proxy simulates a read-only sweep where rows stay eligible across pages so every page
        // hits full pageSize and proves the cursor always matches the unshuffled page tail.
        RunExecutionStore observingStore = (RunExecutionStore) Proxy.newProxyInstance(
                RunExecutionStore.class.getClassLoader(),
                new Class<?>[] {RunExecutionStore.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("toString".equals(name) && (args == null || args.length == 0)) {
                        return "ObservingRunExecutionStore";
                    }
                    if ("hashCode".equals(name) && (args == null || args.length == 0)) {
                        return System.identityHashCode(proxy);
                    }
                    if ("equals".equals(name) && args != null && args.length == 1) {
                        return proxy == args[0];
                    }
                    if ("claim".equals(name) && args != null && args.length >= 1) {
                        attemptedClaims.add((RunKey) args[0]);
                        return Optional.empty();
                    }
                    try {
                        Object result = method.invoke(backing, args);
                        if ("findRecoverable".equals(name) && args != null && args.length == 3) {
                            requestedCursors.add((RecoveryCursor) args[2]);
                            @SuppressWarnings("unchecked")
                            List<StoredRun> page = (List<StoredRun>) result;
                            if (!page.isEmpty()) {
                                unshuffledPageLastCursors.add(RecoveryCursor.of(page.getLast()));
                            }
                        }
                        return result;
                    } catch (InvocationTargetException wrapped) {
                        throw wrapped.getCause();
                    }
                });

        RecoveryValidator validator = new RecoveryValidator(
                id -> Optional.of(profile), RunFingerprints::profile, id -> Optional.empty(), m -> true, null);
        SuspensionService suspensionService = new SuspensionService(
                backing, new NetworkntJsonSchemaValidator(), clock, rk -> {
                    // No-op wakeup hook for unit test.
                });

        try (RunRecoveryScanner scanner = new RunRecoveryScanner(
                observingStore,
                backing,
                backing,
                suspensionService,
                validator,
                "node-a",
                Duration.ofSeconds(60L),
                Duration.ofSeconds(30L),
                Duration.ofSeconds(2L),
                3,
                clock,
                null,
                (rk, fence, permit) -> claimed.add(rk),
                null,
                null,
                null,
                null,
                null)) {
            RunRecoveryScanner.ScanResult pass = scanner.scanOnce();
            assertEquals(0, pass.claimedRuns());
            assertEquals(0, pass.rejectedRuns());
        }

        assertEquals(3, requestedCursors.size());
        assertNull(requestedCursors.get(0));
        assertEquals(unshuffledPageLastCursors.get(0), requestedCursors.get(1));
        assertEquals(unshuffledPageLastCursors.get(1), requestedCursors.get(2));
        assertEquals(7, attemptedClaims.size());
        assertEquals(expected, new HashSet<>(attemptedClaims));

        try (RunRecoveryScanner claimingScanner = new RunRecoveryScanner(
                backing,
                backing,
                backing,
                suspensionService,
                validator,
                "node-b",
                Duration.ofSeconds(60L),
                Duration.ofSeconds(30L),
                Duration.ofSeconds(2L),
                3,
                clock,
                null,
                (rk, fence, permit) -> claimed.add(rk),
                null,
                null,
                null,
                null,
                null)) {
            RunRecoveryScanner.ScanResult pass = claimingScanner.scanOnce();
            assertEquals(7, pass.claimedRuns());
            assertEquals(0, pass.rejectedRuns());
        }

        assertEquals(7, claimed.size());
        assertEquals(expected, new HashSet<>(claimed));
    }

    /** Starts a run whose initial lease is already expired at {@link #BASE_TIME}. */
    private static RunKey startExpiredRun(
            InMemoryAgentStore store, RunProfile profile, String sessionId, String runId) {
        SessionKey sessionKey = new SessionKey("t-shuffle", "u-shuffle", sessionId);
        store.create(sessionKey, "shuffle test", Map.of());
        RunKey runKey = RunKey.of(sessionKey, runId);
        RunProfileSnapshot snapshot = RunProfileSnapshot.fromProfile(
                profile, "1.0", RunFingerprints.profile(profile), sessionKey);
        ExecutionFence expiredFence = new ExecutionFence(
                "dead-node", 0L, BASE_TIME.minusSeconds(120L));
        StoredRun run = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.PREPARE_TURN, 0L, expiredFence,
                null, null, snapshot, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, BASE_TIME.minusSeconds(180L), BASE_TIME.minusSeconds(180L), null);
        RunCheckpoint checkpoint = new RunCheckpoint(
                runKey, 0L, ExecutionPhase.PREPARE_TURN, 0, null, null, null, snapshot,
                TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
        store.start(new StartRunCommand(
                sessionKey, 0L, null, EntryBatch.of(List.of()), run, checkpoint,
                "op-" + runId, "fp-" + runId, expiredFence, List.of()));
        return runKey;
    }
}
