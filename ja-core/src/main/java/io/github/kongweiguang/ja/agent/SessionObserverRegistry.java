/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds the single session {@code stateLock}, bounded terminal LRU cache, live/suspended/reconcilable run maps, observer convergence registry, and live event publication helpers.
 *
 * @author kongweiguang
 */
final class SessionObserverRegistry {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionObserverRegistry.class);
    private final AgentSession session;

    /** Creates the shared observer registry and lock owner for {@code session}. */
    SessionObserverRegistry(AgentSession session) {
        this.session = session;
    }

    final Object stateLock = new Object();

    /** Access-ordered LRU cache holding only terminal run handles. */
    final LinkedHashMap<String, DefaultAgentRun<?>> terminalCache =
            new LinkedHashMap<>(AgentSession.MAX_CACHED_TERMINAL_RUNS + 1, 0.75f, true);

    /** Live handles for runs waiting on a durable suspension batch, pinned outside terminal LRU. */
    final Map<String, DefaultAgentRun<?>> suspendedRunsById = new LinkedHashMap<>();

    /** Non-terminal handles retained for reconciliation (e.g. ambiguous start/dispatch, replay). */
    final Map<String, DefaultAgentRun<?>> reconcilableRunsById = new LinkedHashMap<>();

    /** All non-terminal observer handles per runId so every caller converges on one terminal result. */
    final Map<String, List<DefaultAgentRun<?>>> observersByRunId = new LinkedHashMap<>();

    /** Deferred wakeup/cancel markers recorded while an exiting segment still holds the session permit. */
    final Map<String, EnumSet<PendingSignal>> pendingSignals = new LinkedHashMap<>();

    final Map<String, String> pendingAbortReasons = new LinkedHashMap<>();

    final Map<String, Integer> initFailureRetryCounts = new LinkedHashMap<>();

    final Map<String, RunAccounting> carriedCompactionAccounting = new LinkedHashMap<>();

    final Map<String, ExecutionSegment> latestPublishedSegmentByRunId = new LinkedHashMap<>();

    DefaultAgentRun<?> activeRun;

    SessionLifecycle.SessionPermit activePermit;

    ExecutionSegment activeSegment;

    String commandQueuesFinishedRunId;

    String commandQueuesOwnerRunId;

    final List<AtomicBoolean> activeCompactShutdowns = new ArrayList<>();

    /** Set under {@link SessionObserverRegistry#stateLock} once shutdown starts so late registrations settle immediately. */
    boolean closingOrClosed;

    /** Guards admitted-child facade handoffs from eviction before permit acquisition completes. */
    int evictionPins;

    /** Deferred per-run signals replayed once the active segment releases its local permit. */
    enum PendingSignal {
        RESUME_READY,
        CHECK_CHILD_WAIT,
        ABORT_AFTER_PARK
    }

    /**
     * Finds a live, suspended, LRU-cached terminal, or durable run handle by run identifier without
     * retaining auxiliary contract maps.
     */
    public Optional<AgentRun<?>> findRun(String runId) {
        Objects.requireNonNull(runId, "runId");
        synchronized (stateLock) {
            DefaultAgentRun<?> live = liveOrSuspendedLocked(runId);
            if (live != null) {
                return Optional.of(live);
            }
            DefaultAgentRun<?> cached = terminalCache.get(runId);
            if (cached != null) {
                return Optional.of(cached);
            }
        }
        Optional<StoredRun> storedOpt = session.deps.runStore().findRun(RunKey.of(session.key, runId));
        if (storedOpt.isEmpty()) {
            return Optional.empty();
        }
        StoredRun stored = storedOpt.get();
        OutputContract<?> contract = session.profileSupport.resolveRegisteredContract(stored);
        if (stored.state().isTerminal()) {
            return Optional.of(restoredTerminalRun(stored, contract));
        }
        return Optional.of(resolveOrRegisterNonTerminal(stored, contract, true));
    }

    /**
     * Returns an existing live/suspended/reconcilable handle (or cached terminal handle when
     * requested), otherwise registers a store-restored snapshot for reconciliation and settles it
     * immediately with {@code C0409} if shutdown has already begun.
     */
    @SuppressWarnings("unchecked")
    <T> DefaultAgentRun<T> resolveOrRegisterNonTerminal(
            StoredRun stored, OutputContract<T> contract, boolean checkTerminalCache) {
        DefaultAgentRun<T> snapshot;
        boolean settleForShutdown = false;
        synchronized (stateLock) {
            DefaultAgentRun<?> existing = liveOrSuspendedLocked(stored.runId());
            if (existing != null) {
                return (DefaultAgentRun<T>) existing;
            }
            if (checkTerminalCache) {
                DefaultAgentRun<?> cached = terminalCache.get(stored.runId());
                if (cached != null) {
                    return (DefaultAgentRun<T>) cached;
                }
            }
            snapshot = wireRestoredSnapshot(stored, contract);
            if (closingOrClosed || session.lifecycle.isClosed()) {
                settleForShutdown = true;
            } else {
                reconcilableRunsById.put(stored.runId(), snapshot);
                registerObserverLocked(snapshot);
            }
        }
        if (settleForShutdown) {
            snapshot.failObservation(SessionLifecycleCoordinator.shutdownObservationError());
        }
        return snapshot;
    }

    /** Creates a non-terminal restored snapshot wired to this session's command handler and live sequence. */
    <T> DefaultAgentRun<T> wireRestoredSnapshot(StoredRun stored, OutputContract<T> contract) {
        DefaultAgentRun<T> snapshot = DefaultAgentRun.restoredSnapshot(
                stored,
                contract,
                session.deps.liveEventChannel(),
                session.deps.streamEpoch(),
                session.deps.clock(),
                session.abortCoordinator::abortHandle);
        snapshot.commandHandler(session.commandHandler);
        wireLiveSequence(snapshot);
        return snapshot;
    }

    /** Reconstructs a terminal run handle with restored {@code finalMessage} and decoded DTO. */
    <T> DefaultAgentRun<T> restoredTerminalRun(StoredRun stored, OutputContract<T> contract) {
        AgentResult<T> resolved = session.deps.resultResolver().resolve(stored, contract);
        DefaultAgentRun<T> restored = DefaultAgentRun.restoredTerminal(
                stored, contract, resolved, session.deps.liveEventChannel(), session.deps.streamEpoch(), session.deps.clock());
        restored.commandHandler(session.commandHandler);
        return restored;
    }

    /** Lists durable runs belonging to this session in deterministic creation order. */
    public List<StoredRun> listRuns() {
        return session.deps.runStore().listRuns(session.key);
    }

    /**
     * Publishes a newly created run segment only if shutdown has not already started, preventing
     * late admission from binding a run handle to an already-cancelled lifecycle token.
     */
    boolean tryPublishRunSegmentLocked(
            DefaultAgentRun<?> run,
            ExecutionSegment segment,
            SessionLifecycle.SessionPermit permit,
            boolean registerObserver) {
        if (SessionCoordinationSupport.isClosingOrClosedLocked(session, this)) {
            return false;
        }
        activeRun = run;
        session.commandCoordinator.activateCommandQueuesLocked(run.runId());
        activePermit = permit;
        activeSegment = segment;
        latestPublishedSegmentByRunId.put(run.runId(), segment);
        RunAccounting carried = carriedCompactionAccounting.get(run.runId());
        if (carried != null) {
            segment.seedInitialAccounting(carried);
        }
        if (registerObserver) {
            registerObserverLocked(run);
        }
        return true;
    }

    /** Returns {@code true} when runtime or session shutdown requested detachment of {@code runId}. */
    boolean isShutdownRequested(String runId) {
        if (session.lifecycle.isClosing() || session.lifecycle.isClosed()) {
            return true;
        }
        synchronized (stateLock) {
            DefaultAgentRun<?> live = liveOrSuspendedLocked(runId);
            return live != null && live.isShutdownRequested();
        }
    }

    /**
     * Marks shutdown intent on all local handles for {@code runId} before cancelling their
     * cooperative token so rolling shutdown never masquerades as durable user cancellation.
     */
    void interruptLocalForShutdown(String runId, String reason) {
        Objects.requireNonNull(runId, "runId");
        String safeReason = SessionAbortCoordinator.normalizeAbortReason(reason);
        List<DefaultAgentRun<?>> targets;
        synchronized (stateLock) {
            targets = collectHandlesForRunLocked(runId, null);
        }
        for (DefaultAgentRun<?> target : targets) {
            target.markShutdownRequested();
            if (!target.state().isTerminal()) {
                target.cancellationSource().cancel(safeReason);
            }
        }
    }

    /** Returns the next strictly monotonic live sequence for {@code runKey} in this runtime epoch. */
    long nextLiveSequence(RunKey runKey) {
        return session.deps.liveSequenceAllocator().applyAsLong(runKey);
    }

    /** Attaches the runtime-epoch live sequence supplier and durable-terminal releaser to {@code handle}. */
    void wireLiveSequence(DefaultAgentRun<?> handle) {
        RunKey runKey = handle.runKey();
        handle.liveSequenceHooks(
                () -> nextLiveSequence(runKey),
                () -> session.deps.liveSequenceReleaser().accept(runKey),
                session.deps.liveEnvelopePublisher());
    }

    /** Returns whether any active, suspended, reconcilable, or observer handle tracks {@code runId}. */
    boolean hasTrackedHandleLocked(String runId) {
        return findHandleMatchingLocked(runId, ignored -> true) != null;
    }

    /** Returns the first tracked handle for {@code runId} satisfying {@code predicate}, or {@code null}. */
    DefaultAgentRun<?> findHandleMatchingLocked(
            String runId, Predicate<DefaultAgentRun<?>> predicate) {
        if (activeRun != null && activeRun.runId().equals(runId) && predicate.test(activeRun)) {
            return activeRun;
        }
        DefaultAgentRun<?> suspended = suspendedRunsById.get(runId);
        if (suspended != null && predicate.test(suspended)) {
            return suspended;
        }
        DefaultAgentRun<?> reconcilable = reconcilableRunsById.get(runId);
        if (reconcilable != null && predicate.test(reconcilable)) {
            return reconcilable;
        }
        List<DefaultAgentRun<?>> registered = observersByRunId.get(runId);
        if (registered != null) {
            for (DefaultAgentRun<?> observer : registered) {
                if (predicate.test(observer)) {
                    return observer;
                }
            }
        }
        return null;
    }

    /** Collects identity-deduplicated handles tracked for {@code runId} (optionally filtered by {@code filterKey}). */
    List<DefaultAgentRun<?>> collectHandlesForRunLocked(String runId, RunKey filterKey) {
        List<DefaultAgentRun<?>> collected = new ArrayList<>(2);
        addIfMatching(collected, activeRun, runId, filterKey);
        addIfMatching(collected, suspendedRunsById.get(runId), runId, filterKey);
        addIfMatching(collected, reconcilableRunsById.get(runId), runId, filterKey);
        List<DefaultAgentRun<?>> observers = observersByRunId.get(runId);
        if (observers != null) {
            for (DefaultAgentRun<?> observer : observers) {
                addIfMatching(collected, observer, runId, filterKey);
            }
        }
        return collected;
    }

    /** Adds {@code candidate} to {@code target} when non-null, matching filters, and not yet present by identity. */
    static void addUniqueIdentity(List<DefaultAgentRun<?>> target, DefaultAgentRun<?> candidate) {
        if (candidate != null && !containsIdentity(target, candidate)) {
            target.add(candidate);
        }
    }

    private static void addIfMatching(
            List<DefaultAgentRun<?>> target,
            DefaultAgentRun<?> candidate,
            String runId,
            RunKey filterKey) {
        if (candidate != null
                && candidate.runId().equals(runId)
                && (filterKey == null || candidate.runKey().equals(filterKey))) {
            addUniqueIdentity(target, candidate);
        }
    }

    /** Removes a single handle identity from suspended, reconcilable, and observer maps. */
    void removeRunHandleLocked(DefaultAgentRun<?> run) {
        String runId = run.runId();
        if (suspendedRunsById.get(runId) == run) {
            suspendedRunsById.remove(runId);
        }
        if (reconcilableRunsById.get(runId) == run) {
            reconcilableRunsById.remove(runId);
        }
        List<DefaultAgentRun<?>> registered = observersByRunId.get(runId);
        if (registered != null) {
            registered.removeIf(observer -> observer == run);
            if (registered.isEmpty()) {
                observersByRunId.remove(runId);
            }
        }
    }

    /** Clears auxiliary per-run coordination maps once no active owner remains. */
    void clearRunTrackingMapsLocked(String runId) {
        pendingSignals.remove(runId);
        pendingAbortReasons.remove(runId);
        initFailureRetryCounts.remove(runId);
        carriedCompactionAccounting.remove(runId);
        latestPublishedSegmentByRunId.remove(runId);
    }

    /** Creates a live typed run handle wired to session queues, tool catalog, prompt framing, and callbacks. */
    <T> DefaultAgentRun<T> createLiveRun(
            RunKey runKey,
            RunState initialState,
            CancellationToken cancellation,
            OutputContract<T> outputContract,
            RunProfile profile,
            Integer maxTokens,
            Double temperature) {
        CancellationTokenSource cancellationSource =
                cancellation instanceof CancellationTokenSource source
                        ? source
                        : new CancellationTokenSource();
        String effectiveSystemPrompt = session.profileSupport.effectiveSystemPrompt(profile);
        Supplier<List<PromptSection>> promptSectionsSupplier = () -> session.profileSupport.resolvePromptSections(profile);
        DefaultAgentRun<T> created = new DefaultAgentRun<>(
                runKey,
                initialState,
                session.deps.liveEventChannel(),
                session.deps.streamEpoch(),
                session.deps.clock(),
                cancellationSource,
                outputContract,
                session.deps.toolCatalogSupplier(),
                effectiveSystemPrompt,
                promptSectionsSupplier,
                () -> session.deps.turnCatalogSnapshotSupplier().apply(profile),
                session.contextManager,
                maxTokens,
                temperature,
                session.steeringQueue::drain,
                session.followUpQueue::drain,
                session.abortCoordinator::abortHandle,
                session.segmentCoordinator::onRunParked,
                session.segmentCoordinator::onRunTerminal,
                session.deps.middlewares());
        created.commandHandler(session.commandHandler);
        wireLiveSequence(created);
        return created;
    }

    /**
     * Reuses a pinned live suspended run handle so callers awaiting the original
     * {@code AgentRun.result()} and live event stream continue receiving resumed updates seamlessly.
     *
     * <p>When a fresh execution handle must be created (for example, local recovery while a replay
     * handle exists, or finalizing an already-cancelled {@code OUTCOME_UNKNOWN} handle), existing
     * handles stay registered in {@link #observersByRunId} so every caller completes with the exact
     * same durable terminal {@link AgentResult}.
     */
    DefaultAgentRun<?> reuseOrCreateLiveRun(
            StoredRun stored, CancellationToken permitCancellation) {
        ResolvedRunProfile resolvedProfile = session.profileSupport.resolvedProfileFor(stored.profile());
        DefaultAgentRun<?> existing;
        synchronized (stateLock) {
            existing = suspendedRunsById.remove(stored.runId());
            if (existing == null) {
                DefaultAgentRun<?> candidate = reconcilableRunsById.get(stored.runId());
                if (candidate != null && !candidate.isRestoredSnapshot()) {
                    existing = reconcilableRunsById.remove(stored.runId());
                }
            }
            if (existing != null && !existing.state().isTerminal()) {
                registerObserverLocked(existing);
            }
        }
        if (existing != null
                && !existing.state().isTerminal()
                && !existing.cancellation().isCancelled()) {
            DefaultAgentRun<?> reused = existing;
            reused.resolvedProfile(resolvedProfile);
            permitCancellation.onCancel(
                    () -> reused.cancellationSource().cancel(permitCancellation.reason()));
            return reused;
        }
        OutputContract<?> contract = session.profileSupport.resolveEffectiveContract(stored);
        RunProfile profile = resolvedProfile.definition();
        Integer effectiveMaxTokens = stored.profile().maxTokens() != null
                ? stored.profile().maxTokens()
                : session.deps.maxTokens();
        Double effectiveTemperature = stored.profile().temperature() != null
                ? stored.profile().temperature()
                : session.deps.temperature();
        DefaultAgentRun<?> fresh = createWildcardRun(
                stored.key(),
                RunState.RUNNING,
                permitCancellation,
                contract,
                profile,
                effectiveMaxTokens,
                effectiveTemperature);
        fresh.resolvedProfile(resolvedProfile);
        synchronized (stateLock) {
            registerObserverLocked(fresh);
        }
        return fresh;
    }

    /** Bridges wildcard output contract capture cleanly into {@link #createLiveRun}. */
    DefaultAgentRun<?> createWildcardRun(
            RunKey runKey,
            RunState initialState,
            CancellationToken cancellation,
            OutputContract<?> contract,
            RunProfile profile,
            Integer maxTokens,
            Double temperature) {
        return createLiveRun(runKey, initialState, cancellation, contract, profile, maxTokens, temperature);
    }

    /** Records one deferred signal under {@code stateLock} for replay after permit release. */
    void markPendingSignalLocked(String runId, PendingSignal signal) {
        pendingSignals.computeIfAbsent(runId, ignored -> EnumSet.noneOf(PendingSignal.class))
                .add(signal);
    }

    /** Returns whether no active, suspended, or reconcilable run remains tracked under {@link SessionObserverRegistry#stateLock}. */
    boolean noTrackedLiveRunsLocked() {
        return activeRun == null && suspendedRunsById.isEmpty() && reconcilableRunsById.isEmpty();
    }

    /** Clears {@code activeRun} and returns its permit for idempotent release outside the monitor. */
    SessionLifecycle.SessionPermit detachActivePermitLocked(DefaultAgentRun<?> run) {
        if (activeRun != run) {
            return null;
        }
        activeRun = null;
        activeSegment = null;
        SessionLifecycle.SessionPermit permit = activePermit;
        activePermit = null;
        return permit;
    }

    /** Inserts one terminal handle and evicts the least-recently-used entries past the cap. */
    void cacheTerminalLocked(DefaultAgentRun<?> run) {
        terminalCache.put(run.runId(), run);
        Iterator<Map.Entry<String, DefaultAgentRun<?>>> iterator =
                terminalCache.entrySet().iterator();
        while (terminalCache.size() > AgentSession.MAX_CACHED_TERMINAL_RUNS && iterator.hasNext()) {
            iterator.next();
            iterator.remove();
        }
    }

    /** Registers a non-terminal handle under {@code stateLock}, deduplicated by object identity. */
    void registerObserverLocked(DefaultAgentRun<?> run) {
        if (run == null || run.state().isTerminal() || closingOrClosed || session.lifecycle.isClosed()) {
            return;
        }
        List<DefaultAgentRun<?>> observers =
                observersByRunId.computeIfAbsent(run.runId(), ignored -> new ArrayList<>(2));
        addUniqueIdentity(observers, run);
    }

    /**
     * Drains all tracked handles for {@code runId} under {@code stateLock}, discarding that run's
     * command queues before removal whenever this session owned them.
     */
    List<DefaultAgentRun<?>> drainObserversLocked(
            String runId, DefaultAgentRun<?> primary, boolean cacheTerminal) {
        boolean ownsCommandQueues = session.commandCoordinator.ownsCommandQueuesLocked(runId);
        if (ownsCommandQueues) {
            session.commandCoordinator.finishRunCommandQueuesLocked(runId);
        }
        List<DefaultAgentRun<?>> drained = new ArrayList<>(2);
        DefaultAgentRun<?> suspended = suspendedRunsById.remove(runId);
        DefaultAgentRun<?> reconcilable = reconcilableRunsById.remove(runId);
        if (!ownsCommandQueues && noTrackedLiveRunsLocked()) {
            session.commandCoordinator.transferDeferredCommandsLocked();
        }
        List<DefaultAgentRun<?>> registered = observersByRunId.remove(runId);
        pendingSignals.remove(runId);
        pendingAbortReasons.remove(runId);
        if (activeRun == null || !activeRun.runId().equals(runId)) {
            initFailureRetryCounts.remove(runId);
            carriedCompactionAccounting.remove(runId);
            latestPublishedSegmentByRunId.remove(runId);
        }
        addUniqueIdentity(drained, primary);
        if (activeRun != null && activeRun.runId().equals(runId)) {
            addUniqueIdentity(drained, activeRun);
        }
        addUniqueIdentity(drained, suspended);
        addUniqueIdentity(drained, reconcilable);
        if (registered != null) {
            for (DefaultAgentRun<?> observer : registered) {
                addUniqueIdentity(drained, observer);
            }
        }
        if (cacheTerminal && !drained.isEmpty()) {
            cacheTerminalLocked(drained.getFirst());
        }
        return drained;
    }

    /**
     * Defers local completion until its active segment releases permits and detaches the run.
     *
     * <p>Marked handles retain terminal publication ownership while reconciliation can otherwise
     * observe the committed terminal row before its cursor-bearing owner callback executes.
     */
    boolean deferUntilSegmentExit(RunKey runKey, Runnable completion) {
        ExecutionSegment segment;
        List<DefaultAgentRun<?>> pendingHandles = List.of();
        synchronized (stateLock) {
            segment = activeRun != null
                            && activeRun.runKey().equals(runKey)
                            && activeSegment != null
                    ? activeSegment
                    : null;
            if (segment != null) {
                pendingHandles = collectHandlesForRunLocked(runKey.runId(), runKey);
                pendingHandles.forEach(DefaultAgentRun::markTerminalPublicationPending);
            }
        }
        if (segment == null) {
            return false;
        }
        List<DefaultAgentRun<?>> handlesToClear = pendingHandles;
        segment.afterExit(() -> {
            try {
                completion.run();
            } finally {
                handlesToClear.forEach(DefaultAgentRun::clearTerminalPublicationPending);
            }
        });
        return true;
    }

    /** Completes all local observers for {@code runKey} with the exact same durable terminal result outside locks. */
    void completeAllObservers(
            RunKey runKey, AgentResult<?> terminalResult, DefaultAgentRun<?> primary) {
        completeAllObservers(runKey, terminalResult, primary, List.of());
    }

    /** Completes all local observers after optionally recording committed terminal journal cursors. */
    void completeAllObservers(
            RunKey runKey,
            AgentResult<?> terminalResult,
            DefaultAgentRun<?> primary,
            List<JournalEvent> appendedEvents) {
        if (deferUntilSegmentExit(
                runKey, () -> completeAllObservers(runKey, terminalResult, primary, appendedEvents))) {
            return;
        }
        List<DefaultAgentRun<?>> observers;
        synchronized (stateLock) {
            observers = drainObserversLocked(runKey.runId(), primary, true);
        }
        boolean publishedLive = false;
        for (DefaultAgentRun<?> observer : observers) {
            if (!publishedLive) {
                if (appendedEvents != null && !appendedEvents.isEmpty()) {
                    observer.onCommittedEvents(appendedEvents);
                }
                if (observer.completeInternal(terminalResult, true)) {
                    publishedLive = true;
                }
            } else {
                observer.completeSilently(terminalResult);
            }
        }
        session.deps.executionAdmission().releaseRun(runKey);
        session.deps.liveSequenceReleaser().accept(runKey);
    }

    /**
     * Resolves a terminal {@link AgentResult} for one specific observer handle so callers holding
     * an explicit unregistered {@link OutputContract} recover their typed DTO while corrupt or
     * mismatched structured payloads fail observation instead of returning {@code null}.
     */
    AgentResult<?> resolveTerminalResultForObserver(
            StoredRun stored, AgentResult<?> fallbackResult, DefaultAgentRun<?> observer) {
        if (stored.state() == RunState.COMPLETED && observer.outputContract() != null) {
            return session.deps.resultResolver().resolveStrict(stored, observer.outputContract());
        }
        if (stored.state() == RunState.COMPLETED && stored.outputContractId() != null) {
            if (fallbackResult != null && fallbackResult.value() != null) {
                return fallbackResult;
            }
        }
        return fallbackResult;
    }

    /**
     * Completes all local observers from a durable {@code COMPLETED} snapshot, decoding per
     * observer contract so explicit unregistered contracts are honored without failing sibling
     * observers or leaking a {@code COMPLETED} result with a {@code null} structured value.
     */
    void completeAllObserversFromStored(
            StoredRun stored, AgentResult<?> fallbackResult, DefaultAgentRun<?> primary) {
        completeAllObserversFromStoredInternal(stored.key(), stored, fallbackResult, primary, true);
    }

    /**
     * Completes all local observers for {@code runKey} without publishing to the live channel
     * because a peer runtime already committed and published the authoritative terminal event.
     */
    void completeAllObserversSilently(
            RunKey runKey, StoredRun stored, AgentResult<?> fallbackResult) {
        completeAllObserversFromStoredInternal(runKey, stored, fallbackResult, null, false);
    }

    /** Shared per-observer terminal decoding and cache settlement for stored terminal completions. */
    private void completeAllObserversFromStoredInternal(
            RunKey runKey,
            StoredRun stored,
            AgentResult<?> fallbackResult,
            DefaultAgentRun<?> primary,
            boolean publishLive) {
        if (deferUntilSegmentExit(
                runKey,
                () -> completeAllObserversFromStoredInternal(
                        runKey, stored, fallbackResult, primary, publishLive))) {
            return;
        }
        List<DefaultAgentRun<?>> observers;
        synchronized (stateLock) {
            observers = drainObserversLocked(runKey.runId(), primary, false);
        }
        boolean publishedLive = !publishLive;
        DefaultAgentRun<?> cachedTerminal = null;
        for (DefaultAgentRun<?> observer : observers) {
            try {
                AgentResult<?> resolved =
                        resolveTerminalResultForObserver(stored, fallbackResult, observer);
                if (!publishedLive) {
                    if (observer.completeInternal(resolved, true)) {
                        publishedLive = true;
                    }
                } else {
                    observer.completeSilently(resolved);
                }
                if (cachedTerminal == null && observer.terminalResult() != null) {
                    cachedTerminal = observer;
                }
            } catch (RuntimeException decodeError) {
                observer.failObservation(decodeError);
            }
        }
        if (cachedTerminal != null) {
            synchronized (stateLock) {
                cacheTerminalLocked(cachedTerminal);
            }
        }
        session.deps.executionAdmission().releaseRun(runKey);
        session.deps.liveSequenceReleaser().accept(runKey);
    }

    /** Ends local observation exceptionally on all registered handles without fabricating terminal state. */
    void completeExceptionallyAllObservers(
            RunKey runKey, Throwable error, DefaultAgentRun<?> primary) {
        if (deferUntilSegmentExit(
                runKey, () -> completeExceptionallyAllObservers(runKey, error, primary))) {
            return;
        }
        List<DefaultAgentRun<?>> observers;
        synchronized (stateLock) {
            observers = drainObserversLocked(runKey.runId(), primary, false);
        }
        for (DefaultAgentRun<?> observer : observers) {
            observer.failObservation(error);
        }
        session.deps.executionAdmission().releaseRun(runKey);
    }

    /** Checks reference identity equality so distinct observer handles for one runId stay tracked. */
    static boolean containsIdentity(List<DefaultAgentRun<?>> list, DefaultAgentRun<?> candidate) {
        for (DefaultAgentRun<?> item : list) {
            if (item == candidate) {
                return true;
            }
        }
        return false;
    }

    /** Returns a live active, suspended, or reconcilable run handle without inspecting terminal LRU. */
    DefaultAgentRun<?> liveOrSuspendedLocked(String runId) {
        if (activeRun != null && activeRun.runId().equals(runId)) {
            return activeRun;
        }
        DefaultAgentRun<?> suspended = suspendedRunsById.get(runId);
        if (suspended != null) {
            return suspended;
        }
        return reconcilableRunsById.get(runId);
    }

    /**
     * Publishes a runtime-generated lifecycle event through the live or suspended run handle so
     * both middleware observers ({@code observeRun}) and {@link LiveEventChannel} receive it,
     * falling back directly to the live channel when no handle is resident in memory.
     */
    void publishRunEvent(RunKey runKey, AgentEvent event) {
        publishRunEvent(runKey, event, null);
    }

    /**
     * Publishes a runtime-generated lifecycle event with an optional committed
     * {@code journalCursor} so live listeners can deduplicate against journal replay in O(1).
     */
    void publishRunEvent(RunKey runKey, AgentEvent event, Long journalCursor) {
        Objects.requireNonNull(runKey, "runKey");
        Objects.requireNonNull(event, "event");
        DefaultAgentRun<?> target;
        synchronized (stateLock) {
            target = liveOrSuspendedLocked(runKey.runId());
        }
        if (target != null) {
            target.emitWithJournalCursor(event, journalCursor);
            return;
        }
        if (session.deps.liveEnvelopePublisher() == null && session.deps.liveEventChannel() == null) {
            return;
        }
        try {
            if (session.deps.liveEnvelopePublisher() != null) {
                session.deps.liveEnvelopePublisher().publish(runKey, journalCursor, event);
            } else {
                LiveRunEvent envelope = new LiveRunEvent(
                        runKey, session.deps.streamEpoch(), nextLiveSequence(runKey), journalCursor, event);
                session.deps.liveEventChannel().publish(runKey, envelope);
            }
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Failed fallback live event publish for run {}: {}",
                    runKey.runId(),
                    SessionCoordinationSupport.safeError(error));
        } finally {
            if (event instanceof AgentEvent.RunCompleted
                    || event instanceof AgentEvent.RunFailed
                    || (event instanceof AgentEvent.SubRunEnded
                            && isRunTerminalForSequenceCleanup(runKey))) {
                session.deps.liveSequenceReleaser().accept(runKey);
            }
        }
    }

    /** Returns whether {@code runKey} is already terminal or absent for fallback sequence cleanup. */
    boolean isRunTerminalForSequenceCleanup(RunKey runKey) {
        synchronized (stateLock) {
            if (terminalCache.containsKey(runKey.runId())) {
                return true;
            }
        }
        try {
            return session.deps.runStore().findRun(runKey)
                    .map(run -> run.state().isTerminal())
                    .orElse(true);
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    /** Returns the cooperative cancellation token of a live parent run, or {@link CancellationToken#none()}. */
    CancellationToken liveCancellation(String runId) {
        synchronized (stateLock) {
            DefaultAgentRun<?> live = liveOrSuspendedLocked(runId);
            return live == null ? CancellationToken.none() : live.cancellation();
        }
    }
}
