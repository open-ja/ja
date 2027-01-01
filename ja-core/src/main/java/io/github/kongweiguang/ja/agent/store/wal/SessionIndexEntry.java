/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.wal;

import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.memory.SessionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Compact immutable index projection enabling cross-session queries, direct header reads, and
 * summaries without replaying every session's WAL.
 *
 * <p>Run counts and {@code estimatedCostByCurrency} track {@link StoredRun#effectiveState()} so
 * aggregating index entries matches {@link io.github.kongweiguang.ja.agent.store.AgentStore#summarizeRunStates()}.
 * Embedding {@link SessionSnapshot} lets stores answer {@code find()} and {@code listSessions()}
 * directly from the index with zero WAL replay.
 *
 * @author kongweiguang
 * @param snapshot full immutable session header snapshot
 * @param activeRuns count of runs whose effective state is non-terminal, non-blocked
 *     ({@code ACCEPTED}, {@code RUNNING}, {@code CANCEL_REQUESTED})
 * @param waitingRuns count of runs whose effective state is {@code SUSPENDED} or {@code PAUSED}
 * @param unknownOutcomeRuns count of runs whose effective state is {@code OUTCOME_UNKNOWN}
 * @param hasPendingWork {@code true} when any run may be claimable for execution recovery
 * @param hasOpenSuspension {@code true} when any suspension batch is currently {@code OPEN}
 * @param parentSessionIds distinct non-null {@code parentSessionId} values referenced by runs in
 *     this session, enabling child lookup and retention purge pre-filtering
 * @param estimatedCostByCurrency immutable sorted map of uppercase currency code to summed cost
 */
public record SessionIndexEntry(
        SessionSnapshot snapshot,
        int activeRuns,
        int waitingRuns,
        int unknownOutcomeRuns,
        boolean hasPendingWork,
        boolean hasOpenSuspension,
        Set<String> parentSessionIds,
        Map<String, BigDecimal> estimatedCostByCurrency) {
    /** Validates non-null snapshot/counters and freezes collection fields defensively. */
    public SessionIndexEntry {
        snapshot = Objects.requireNonNull(snapshot, "snapshot");
        if (activeRuns < 0) {
            throw new IllegalArgumentException("activeRuns cannot be negative");
        }
        if (waitingRuns < 0) {
            throw new IllegalArgumentException("waitingRuns cannot be negative");
        }
        if (unknownOutcomeRuns < 0) {
            throw new IllegalArgumentException("unknownOutcomeRuns cannot be negative");
        }
        if (parentSessionIds == null || parentSessionIds.isEmpty()) {
            parentSessionIds = Set.of();
        } else {
            TreeSet<String> copied = new TreeSet<>();
            for (String parentId : parentSessionIds) {
                if (parentId != null && !parentId.isBlank()) {
                    copied.add(parentId);
                }
            }
            parentSessionIds = copied.isEmpty() ? Set.of() : Collections.unmodifiableSet(copied);
        }
        if (estimatedCostByCurrency == null || estimatedCostByCurrency.isEmpty()) {
            estimatedCostByCurrency = Map.of();
        } else {
            TreeMap<String, BigDecimal> normalized = new TreeMap<>();
            for (Map.Entry<String, BigDecimal> entry : estimatedCostByCurrency.entrySet()) {
                String rawCurrency = entry.getKey();
                if (rawCurrency == null || rawCurrency.isBlank()) {
                    throw new IllegalArgumentException("currency key cannot be null or blank");
                }
                BigDecimal amount = entry.getValue();
                if (amount == null) {
                    throw new IllegalArgumentException(
                            "estimated cost amount cannot be null for currency " + rawCurrency);
                }
                String currency = rawCurrency.strip().toUpperCase(Locale.ROOT);
                normalized.merge(currency, amount, BigDecimal::add);
            }
            estimatedCostByCurrency = Collections.unmodifiableMap(normalized);
        }
    }

    /** Returns the full tenant-scoped session identity from {@link #snapshot()}. */
    public SessionKey key() {
        return snapshot.key();
    }

    /** Returns the session creation timestamp from {@link #snapshot()}. */
    public Instant createdAt() {
        return snapshot.createdAt();
    }

    /** Returns the last session mutation timestamp from {@link #snapshot()}. */
    public Instant updatedAt() {
        return snapshot.updatedAt();
    }

    /** Returns the archival timestamp from {@link #snapshot()}, or {@code null} while active. */
    public Instant archivedAt() {
        return snapshot.archivedAt();
    }

    /** Returns an immutable sorted copy of distinct parent session IDs referenced by this session. */
    @Override
    public Set<String> parentSessionIds() {
        return parentSessionIds.isEmpty()
                ? Set.of()
                : Collections.unmodifiableSet(new TreeSet<>(parentSessionIds));
    }

    /** Returns an immutable sorted copy of estimated spend partitioned by uppercase currency code. */
    @Override
    public Map<String, BigDecimal> estimatedCostByCurrency() {
        return estimatedCostByCurrency.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new TreeMap<>(estimatedCostByCurrency));
    }

    /** Returns {@code true} when at least one run in this session is non-terminal. */
    public boolean hasNonTerminalRun() {
        return activeRuns > 0 || waitingRuns > 0 || unknownOutcomeRuns > 0;
    }

    /**
     * Derives a compact {@link SessionIndexEntry} from a live {@link SessionState}.
     *
     * <p>Uses only public aggregate accessors so backends can refresh index rows atomically right
     * after any WAL mutation without duplicating run-state classification rules.
     *
     * @param state live session aggregate
     * @return immutable index projection matching {@code state}
     */
    public static SessionIndexEntry fromState(SessionState state) {
        Objects.requireNonNull(state, "state");
        SessionSnapshot snapshot = state.snapshot();
        int active = 0;
        int waiting = 0;
        int unknown = 0;
        boolean hasPendingWork = false;
        boolean hasOpenSuspension = false;
        TreeSet<String> parents = null;
        TreeMap<String, BigDecimal> costs = null;

        for (StoredRun run : state.runs()) {
            RunState effective = run.effectiveState();
            if (effective == RunState.SUSPENDED || effective == RunState.PAUSED) {
                waiting++;
            } else if (effective == RunState.OUTCOME_UNKNOWN) {
                unknown++;
            } else if (!effective.isTerminal()) {
                active++;
            }

            if (run.parentSessionId() != null && !run.parentSessionId().isBlank()) {
                if (parents == null) {
                    parents = new TreeSet<>();
                }
                parents.add(run.parentSessionId());
            }

            MoneyAmount estimated = run.accounting().estimatedCost();
            if (estimated != null && estimated.amount() != null) {
                if (costs == null) {
                    costs = new TreeMap<>();
                }
                costs.merge(normalizeCurrency(estimated), estimated.amount(), BigDecimal::add);
            }

            if (!hasPendingWork || !hasOpenSuspension) {
                RunState raw = run.state();
                if (!raw.isTerminal() && raw != RunState.OUTCOME_UNKNOWN) {
                    if (raw == RunState.SUSPENDED) {
                        Optional<SuspensionBatch> open = state.findOpenSuspension(run.runId());
                        if (open.isPresent() && open.get().state() == SuspensionState.OPEN) {
                            hasOpenSuspension = true;
                        } else {
                            // READY or missing open batch (e.g. historical CANCELLED batch) may wake the run.
                            hasPendingWork = true;
                        }
                    } else if (raw == RunState.PAUSED) {
                        if (!hasPendingWork
                                && !state.pollPendingCommands(run.key(), RunCommandKind.RESUME, 1).isEmpty()) {
                            hasPendingWork = true;
                        }
                    } else {
                        hasPendingWork = true;
                    }
                }
            }
        }

        return new SessionIndexEntry(
                snapshot,
                active,
                waiting,
                unknown,
                hasPendingWork,
                hasOpenSuspension,
                parents == null ? Set.of() : parents,
                costs == null ? Map.of() : costs);
    }

    private static String normalizeCurrency(MoneyAmount estimated) {
        String raw = estimated.currency();
        return raw == null || raw.isBlank() ? "USD" : raw.strip().toUpperCase(Locale.ROOT);
    }
}
