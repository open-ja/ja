/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.execution.RecoveryValidationResult;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.internal.RunReconciler;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.RunStatus;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves active/pinned profiles and output contracts, validates recovery compatibility, and reconciles locally pinned non-terminal handles against durable store state.
 *
 * @author kongweiguang
 */
final class SessionProfileSupport {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionProfileSupport.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionProfileSupport(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /**
     * Resolves recovery contracts from the runtime registry first, then from this run's pinned observer.
     *
     * <p>The fallback is scoped by full run key and contract id, so an unregistered contract can only
     * resume the exact in-process observation that originally supplied it.
     */
    RecoveryValidationResult validateRecovery(
            StoredRun stored,
            RunCheckpoint checkpoint,
            SessionSnapshot header,
            SuspensionBatch openSuspension,
            RunKey runKey) {
        return validateRecovery(stored, checkpoint, header, openSuspension, runKey, false);
    }

    /**
     * Validates recovery while optionally allowing a {@code PAUSED} run when authorized by an
     * unconsumed durable {@code RESUME} command.
     */
    RecoveryValidationResult validateRecovery(
            StoredRun stored,
            RunCheckpoint checkpoint,
            SessionSnapshot header,
            SuspensionBatch openSuspension,
            RunKey runKey,
            boolean hasPendingResume) {
        String expectedFingerprint = checkpoint != null
                && checkpoint.output().contractFingerprint() != null
                ? checkpoint.output().contractFingerprint()
                : stored.outputContractFingerprint();
        return session.deps.recoveryValidator().validate(
                stored,
                checkpoint,
                header,
                stored.revision(),
                openSuspension,
                contractId -> resolveContractForRecovery(runKey, contractId, expectedFingerprint),
                hasPendingResume);
    }

    /** Resolves a registered contract matching the expected fingerprint before falling back to pinned handles. */
    Optional<OutputContract<?>> resolveContractForRecovery(
            RunKey runKey, String contractId, String expectedFingerprint) {
        Optional<OutputContract<?>> registered = session.deps.contractResolver().apply(contractId);
        if (registered.isPresent()
                && expectedFingerprint != null
                && expectedFingerprint.equals(registered.get().fingerprint())) {
            return registered;
        }
        Optional<OutputContract<?>> pinned =
                findPinnedOutputContract(runKey, contractId, expectedFingerprint);
        return pinned.isPresent() ? pinned : registered;
    }

    /** Resolves only a contract pinned to a live handle for the exact local run identity. */
    Optional<OutputContract<?>> findPinnedOutputContract(RunKey runKey, String contractId) {
        return findPinnedOutputContract(runKey, contractId, null);
    }

    /** Resolves a pinned contract matching {@code runKey}, {@code contractId}, and optional fingerprint. */
    Optional<OutputContract<?>> findPinnedOutputContract(
            RunKey runKey, String contractId, String expectedFingerprint) {
        if (runKey == null || contractId == null || !session.key.equals(runKey.sessionKey())) {
            return Optional.empty();
        }
        synchronized (state.stateLock) {
            if (matchesPinnedContract(state.activeRun, runKey, contractId, expectedFingerprint)) {
                return Optional.of(state.activeRun.outputContract());
            }
            DefaultAgentRun<?> suspended = state.suspendedRunsById.get(runKey.runId());
            if (matchesPinnedContract(suspended, runKey, contractId, expectedFingerprint)) {
                return Optional.of(suspended.outputContract());
            }
            DefaultAgentRun<?> reconcilable = state.reconcilableRunsById.get(runKey.runId());
            if (matchesPinnedContract(reconcilable, runKey, contractId, expectedFingerprint)) {
                return Optional.of(reconcilable.outputContract());
            }
            for (DefaultAgentRun<?> observer : state.observersByRunId.getOrDefault(runKey.runId(), List.of())) {
                if (matchesPinnedContract(observer, runKey, contractId, expectedFingerprint)) {
                    return Optional.of(observer.outputContract());
                }
            }
        }
        return Optional.empty();
    }

    /** Matches a pinned contract with optional fingerprint enforcement. */
    static boolean matchesPinnedContract(
            DefaultAgentRun<?> observer,
            RunKey runKey,
            String contractId,
            String expectedFingerprint) {
        return expectedFingerprint == null
                ? matchesPinnedContract(observer, runKey, contractId)
                : matchesPinnedContractWithFingerprint(observer, runKey, contractId, expectedFingerprint);
    }

    /** Matches a pinned contract by full run identity and stable contract id. */
    static boolean matchesPinnedContract(
            DefaultAgentRun<?> observer, RunKey runKey, String contractId) {
        OutputContract<?> pinned = observer == null || !observer.runKey().equals(runKey)
                ? null
                : observer.outputContract();
        return pinned != null && pinned.id().equals(contractId);
    }

    /** Reports terminal recovery rejection and fails only observers owned by this runtime. */
    void reportRecoveryRejection(
            RunKey runKey,
            StoredRun validatedRun,
            RecoveryValidationResult.Rejected rejected,
            String action) {
        String reason = SensitiveDataSanitizer.sanitizeDiagnostic(rejected.reason(), AgentSession.MAX_DIAGNOSTIC_CHARS);
        if (!rejected.terminal()) {
            LOGGER.debug("Skipping {} for {}: code={}, reason={}", action, runKey, rejected.code(), reason);
            return;
        }
        if (isRecoveryRejectionSuperseded(runKey, validatedRun)) {
            LOGGER.debug(
                    "Skipping stale terminal recovery rejection for {} during {}: code={}",
                    runKey,
                    action,
                    rejected.code());
            return;
        }
        String registrationHint = isOutputContractRejection(rejected)
                ? "; recoverable structured runs require a matching contract registered with AgentRuntime.Builder.outputContract(...)"
                : "";
        LOGGER.warn(
                "Unable to {} for {}: code={}, reason={}{}",
                action,
                runKey,
                rejected.code(),
                reason,
                registrationHint);
        failLiveObserversForRecoveryRejection(runKey, rejected);
    }

    /** Returns whether durable state has moved past {@code validatedRun} so terminal rejection is stale. */
    boolean isRecoveryRejectionSuperseded(RunKey runKey, StoredRun validatedRun) {
        try {
            Optional<StoredRun> freshOpt = session.deps.runStore().findRun(runKey);
            if (freshOpt.isEmpty()) {
                return true;
            }
            StoredRun fresh = freshOpt.get();
            if (fresh.state().isTerminal()) {
                return true;
            }
            if (validatedRun != null
                    && (fresh.revision() != validatedRun.revision()
                            || fresh.state() != validatedRun.state())) {
                return true;
            }
            return fresh.fence() != null && !fresh.fence().isExpiredAt(session.deps.clock().instant());
        } catch (RuntimeException readError) {
            LOGGER.debug(
                    "Deferring terminal recovery rejection for {} because supersession check failed: {}",
                    runKey,
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(readError), AgentSession.MAX_DIAGNOSTIC_CHARS));
            if (session.deps.acceptsNewWork().getAsBoolean()) {
                session.deps.pendingResumeScheduler().scheduleRetry(runKey, AgentSession.INIT_FAILURE_RETRY_BASE_MILLIS);
            }
            return true;
        }
    }

    /** Fails matching local observers without changing the shared durable run row. */
    void failLiveObserversForRecoveryRejection(
            RunKey runKey, RecoveryValidationResult.Rejected rejected) {
        if (!rejected.terminal()) {
            return;
        }
        if (isRecoveryRejectionSuperseded(runKey, null)) {
            return;
        }
        StoredRun freshRun = null;
        if (isOutputContractRejection(rejected)) {
            try {
                freshRun = session.deps.runStore().findRun(runKey).orElse(null);
            } catch (RuntimeException readError) {
                LOGGER.debug(
                        "Deferring output-contract recovery rejection for {} because run lookup failed: {}",
                        runKey,
                        SensitiveDataSanitizer.sanitizeDiagnostic(
                                SessionLifecycleCoordinator.extractMessage(readError), AgentSession.MAX_DIAGNOSTIC_CHARS));
                if (session.deps.acceptsNewWork().getAsBoolean()) {
                    session.deps.pendingResumeScheduler().scheduleRetry(runKey, AgentSession.INIT_FAILURE_RETRY_BASE_MILLIS);
                }
                return;
            }
        }
        JaException failure = recoveryRejectionException(runKey, rejected);
        List<DefaultAgentRun<?>> observers = new ArrayList<>();
        boolean releaseAdmissionRun;
        synchronized (state.stateLock) {
            if (state.activeRun != null && state.activeRun.runId().equals(runKey.runId())) {
                return;
            }
            if (isOutputContractRejection(rejected)
                    && freshRun != null
                    && freshRun.outputContractId() != null
                    && hasMatchingContractLocked(
                            runKey,
                            freshRun.outputContractId(),
                            freshRun.outputContractFingerprint())) {
                return;
            }
            List<DefaultAgentRun<?>> registered = state.observersByRunId.get(runKey.runId());
            if (registered != null) {
                for (DefaultAgentRun<?> observer : registered) {
                    if (observer.runKey().equals(runKey) && !SessionObserverRegistry.containsIdentity(observers, observer)) {
                        observers.add(observer);
                    }
                }
                registered.removeIf(observer -> observer.runKey().equals(runKey));
                if (registered.isEmpty()) {
                    state.observersByRunId.remove(runKey.runId());
                }
            }
            DefaultAgentRun<?> reconcilable = state.reconcilableRunsById.get(runKey.runId());
            if (reconcilable != null && reconcilable.runKey().equals(runKey)) {
                state.reconcilableRunsById.remove(runKey.runId());
                if (!SessionObserverRegistry.containsIdentity(observers, reconcilable)) {
                    observers.add(reconcilable);
                }
            }
            DefaultAgentRun<?> suspended = state.suspendedRunsById.get(runKey.runId());
            if (suspended != null && suspended.runKey().equals(runKey)) {
                state.suspendedRunsById.remove(runKey.runId());
                if (!SessionObserverRegistry.containsIdentity(observers, suspended)) {
                    observers.add(suspended);
                }
            }
            releaseAdmissionRun = !state.hasTrackedHandleLocked(runKey.runId());
            if (releaseAdmissionRun) {
                state.carriedCompactionAccounting.remove(runKey.runId());
                state.initFailureRetryCounts.remove(runKey.runId());
                state.latestPublishedSegmentByRunId.remove(runKey.runId());
            }
        }
        for (DefaultAgentRun<?> observer : observers) {
            observer.failObservationDetached(failure);
        }
        if (releaseAdmissionRun) {
            session.deps.executionAdmission().releaseRun(runKey);
        }
    }

    /** Checks under {@code stateLock} whether a registered or pinned observer now supplies the contract. */
    boolean hasMatchingContractLocked(
            RunKey runKey, String contractId, String expectedFingerprint) {
        Optional<OutputContract<?>> registered = session.deps.contractResolver().apply(contractId);
        if (registered.isPresent()
                && Objects.equals(registered.get().fingerprint(), expectedFingerprint)) {
            return true;
        }
        DefaultAgentRun<?> reconcilable = state.reconcilableRunsById.get(runKey.runId());
        if (matchesPinnedContractWithFingerprint(reconcilable, runKey, contractId, expectedFingerprint)) {
            return true;
        }
        DefaultAgentRun<?> suspended = state.suspendedRunsById.get(runKey.runId());
        if (matchesPinnedContractWithFingerprint(suspended, runKey, contractId, expectedFingerprint)) {
            return true;
        }
        for (DefaultAgentRun<?> observer : state.observersByRunId.getOrDefault(runKey.runId(), List.of())) {
            if (matchesPinnedContractWithFingerprint(observer, runKey, contractId, expectedFingerprint)) {
                return true;
            }
        }
        return false;
    }

    /** Matches a pinned observer contract by run key, contract id, and fingerprint. */
    static boolean matchesPinnedContractWithFingerprint(
            DefaultAgentRun<?> observer,
            RunKey runKey,
            String contractId,
            String expectedFingerprint) {
        return matchesPinnedContract(observer, runKey, contractId)
                && Objects.equals(observer.outputContract().fingerprint(), expectedFingerprint);
    }

    /** Keeps the stable rejection code visible to callers without inventing a new public error enum. */
    static JaException recoveryRejectionException(
            RunKey runKey, RecoveryValidationResult.Rejected rejected) {
        return JaException.suspensionConflict(
                "Recovery rejected for run '" + runKey.runId() + "' [" + rejected.code() + "]: "
                        + rejected.reason());
    }

    /** Identifies rejections whose recovery depends on a registered structured-output contract. */
    static boolean isOutputContractRejection(RecoveryValidationResult.Rejected rejected) {
        return "OUTPUT_CONTRACT_MISSING".equals(rejected.code())
                || "OUTPUT_CONTRACT_MISMATCH".equals(rejected.code());
    }

    /**
     * Reconciles locally pinned non-terminal handles against authoritative store state using
     * batched {@code findRunStatuses}; performs zero store IO when no handle is pinned locally.
     *
     * @return number of handles reconciled to a terminal state
     */
    int reconcileLocalHandles() {
        List<RunKey> pinnedKeys;
        synchronized (state.stateLock) {
            if (state.suspendedRunsById.isEmpty()
                    && state.reconcilableRunsById.isEmpty()
                    && state.observersByRunId.isEmpty()
                    && state.activeRun == null) {
                return 0;
            }
            Map<String, RunKey> uniqueKeys = new LinkedHashMap<>();
            for (DefaultAgentRun<?> run : state.suspendedRunsById.values()) {
                uniqueKeys.putIfAbsent(run.runId(), run.runKey());
            }
            for (DefaultAgentRun<?> run : state.reconcilableRunsById.values()) {
                uniqueKeys.putIfAbsent(run.runId(), run.runKey());
            }
            for (List<DefaultAgentRun<?>> list : state.observersByRunId.values()) {
                for (DefaultAgentRun<?> run : list) {
                    uniqueKeys.putIfAbsent(run.runId(), run.runKey());
                }
            }
            if (state.activeRun != null) {
                uniqueKeys.putIfAbsent(state.activeRun.runId(), state.activeRun.runKey());
            }
            pinnedKeys = new ArrayList<>(uniqueKeys.values());
        }
        AtomicInteger completedCount = new AtomicInteger();
        session.deps.runReconciler().reconcile(
                pinnedKeys,
                terminal -> {
                    if (applyReconciledTerminal(terminal)) {
                        completedCount.incrementAndGet();
                    }
                },
                this::applyReconciledCancel,
                this::applyReconciledSuspended,
                this::applyReconciledMissing);
        return completedCount.get();
    }

    /** Settles and removes locally tracked handles once authoritative store lookup confirms absence. */
    void applyReconciledMissing(RunKey runKey) {
        JaException missing = JaException.runAdmissionOutcomeUnknown(
                "Durable run record is no longer available", null);
        state.completeExceptionallyAllObservers(runKey, missing, null);
    }

    /** Checks whether a pinned {@code SUSPENDED} run has a {@code READY} batch waiting for capacity. */
    void applyReconciledSuspended(RunKey runKey) {
        if (!session.deps.acceptsNewWork().getAsBoolean()) {
            return;
        }
        Optional<SuspensionBatch> openOpt = session.deps.suspensionStore().findOpen(runKey);
        if (openOpt.isPresent() && openOpt.get().state() == SuspensionState.READY) {
            session.resumeCoordinator.resumeReadyRun(runKey);
        }
    }

    /**
     * Completes and evicts local observers silently once peer durable termination is confirmed.
     *
     * @return {@code false} when a local segment or deferred owner callback still owns terminal publication
     */
    boolean applyReconciledTerminal(RunReconciler.ReconciledTerminal terminal) {
        String runId = terminal.storedRun().runId();
        synchronized (state.stateLock) {
            if ((state.activeRun != null && state.activeSegment != null && state.activeRun.runId().equals(runId))
                    || hasPendingTerminalPublicationLocked(runId)) {
                // The owning local segment retains sole ownership of its cursor-bearing terminal event.
                return false;
            }
        }
        state.completeAllObserversSilently(
                terminal.storedRun().key(), terminal.storedRun(), terminal.result());
        return true;
    }

    /** Checks local handles for an owner callback already queued to publish this run's terminal event. */
    boolean hasPendingTerminalPublicationLocked(String runId) {
        if (state.activeRun != null
                && state.activeRun.runId().equals(runId)
                && state.activeRun.isTerminalPublicationPending()) {
            return true;
        }
        DefaultAgentRun<?> suspended = state.suspendedRunsById.get(runId);
        if (suspended != null && suspended.isTerminalPublicationPending()) {
            return true;
        }
        DefaultAgentRun<?> reconcilable = state.reconcilableRunsById.get(runId);
        if (reconcilable != null && reconcilable.isTerminalPublicationPending()) {
            return true;
        }
        for (DefaultAgentRun<?> observer : state.observersByRunId.getOrDefault(runId, List.of())) {
            if (observer.isTerminalPublicationPending()) {
                return true;
            }
        }
        return false;
    }

    /** Propagates an externally persisted {@code CancellationIntent} to a locally held handle. */
    void applyReconciledCancel(RunStatus status) {
        DefaultAgentRun<?> handle;
        synchronized (state.stateLock) {
            handle = state.liveOrSuspendedLocked(status.runKey().runId());
        }
        if (handle != null && !handle.state().isTerminal()) {
            String reason = status.cancellation() != null
                    ? status.cancellation().reason()
                    : "Cancel requested";
            handle.cancellationSource().cancel(SessionAbortCoordinator.normalizeAbortReason(reason));
        }
    }

    /** Returns the current durable session header or throws {@link SessionNotFoundException}. */
    SessionSnapshot snapshot() {
        return session.deps.sessionStore().find(session.key)
                .orElseThrow(() -> new SessionNotFoundException(session.sessionId()));
    }

    /** Builds an attachment resolver materializing durable references scoped to this session. */
    AttachmentResolver attachmentResolver() {
        return reference -> {
            StoredAttachment stored = session.deps.sessionStore().findAttachment(session.key, reference.attachmentId())
                    .orElseThrow(() -> JaException.protocolError(
                            "Stored attachment is missing: " + reference.attachmentId()));
            if (!stored.reference().equals(reference)) {
                throw JaException.protocolError(
                        "Stored attachment metadata mismatch: " + reference.attachmentId());
            }
            String base64 = Base64.getEncoder().encodeToString(stored.content());
            return switch (reference.modality()) {
                case IMAGE -> new ImageContent(base64, reference.mimeType());
                case PDF, TEXT_DOCUMENT ->
                        new DocumentContent(base64, reference.mimeType(), reference.fileName());
                case TEXT -> throw JaException.protocolError(
                        "Unsupported persisted attachment modality: " + reference.modality());
                default -> throw JaException.protocolError(
                        "Unsupported persisted attachment modality: " + reference.modality());
            };
        };
    }

    /** Resolves the registered contract first, then an exact runtime-local contract pinned to a handle. */
    OutputContract<?> resolveEffectiveContract(StoredRun stored) {
        OutputContract<?> registered = resolveRegisteredContract(stored);
        if (registered != null || stored.outputContractId() == null) {
            return registered;
        }
        return findPinnedOutputContract(stored.key(), stored.outputContractId())
                .filter(contract -> Objects.equals(
                        contract.fingerprint(), stored.outputContractFingerprint()))
                .orElse(null);
    }

    /** Selects the profile's system prompt when non-blank, otherwise inheriting the runtime default. */
    String effectiveSystemPrompt(RunProfile profile) {
        if (profile != null && !profile.systemPrompt().isBlank()) {
            return profile.systemPrompt();
        }
        return session.deps.systemPrompt();
    }

    /**
     * Merges runtime base and profile prompt sections keyed by name before overlaying the latest
     * atomic extension snapshot so auto-synthesized default profiles never trigger duplicate errors.
     */
    List<PromptSection> resolvePromptSections(RunProfile profile) {
        Map<String, PromptSection> merged = new LinkedHashMap<>();
        for (PromptSection section : session.deps.basePromptSections()) {
            merged.put(section.name(), section);
        }
        if (profile != null) {
            for (PromptSection section : profile.promptSections()) {
                merged.put(section.name(), section);
            }
        }
        return session.deps.promptSectionsResolver().apply(List.copyOf(merged.values()));
    }

    /** Resolves the requested profile in this session scope, using only the configured default id. */
    RunProfile resolveProfile(String profileId) {
        String effectiveId = profileId == null || profileId.isBlank()
                ? session.deps.defaultProfileId()
                : profileId;
        return session.deps.profileResolver().resolve(session.key, effectiveId)
                .orElseThrow(() -> JaException.invalidArgument(
                        "Unknown run profile: " + effectiveId));
    }

    /** Resolves the exact pinned definition and verifies its declared fingerprint version. */
    RunProfile resolvePinnedProfile(RunProfileSnapshot snapshot) {
        RunProfile pinned = session.deps.profileResolver().resolveForRecovery(
                        session.key,
                        snapshot.profileId(),
                        snapshot.version(),
                        snapshot.fingerprint())
                .orElseThrow(() -> JaException.executionRejected(
                        "Pinned run profile '" + snapshot.profileId() + "' version '"
                                + snapshot.version() + "' is missing or revoked"));
        if (!RunFingerprints.matches(pinned, snapshot)) {
            throw JaException.executionRejected(
                    "Pinned run profile '" + snapshot.profileId()
                            + "' fingerprint does not match the frozen snapshot");
        }
        return pinned;
    }

    /** Resolves current active authorization without falling back to another profile. */
    RunProfile resolveActiveProfile(String profileId) {
        return session.deps.profileResolver().resolve(session.key, profileId)
                .orElseThrow(() -> JaException.executionRejected(
                        "Active run profile '" + profileId + "' is missing or revoked"));
    }

    /** Builds the recovered policy view from the pinned definition and current active constraints. */
    ResolvedRunProfile resolvedProfileFor(RunProfileSnapshot snapshot) {
        RunProfile pinned = resolvePinnedProfile(snapshot);
        RunProfile active = resolveActiveProfile(snapshot.profileId());
        return ResolvedRunProfile.from(
                pinned,
                snapshot,
                session.deps.approvalPolicy(),
                session.deps.contextPolicy(),
                session.deps.maxTurns(),
                session.deps.profileCeiling(),
                active);
    }

    /** Returns the active run's frozen policy view, or resolves the scoped default when idle. */
    ResolvedRunProfile activeOrDefaultResolvedProfile() {
        DefaultAgentRun<?> run;
        synchronized (state.stateLock) {
            run = state.activeRun;
        }
        if (run != null) {
            return resolvedProfileForRun(run);
        }
        RunProfile profile = resolveProfile(null);
        RunProfileSnapshot snapshot = session.runStarter.freezeEffectiveProfile(profile, RunOptions.empty(), null);
        return ResolvedRunProfile.from(
                profile,
                snapshot,
                session.deps.approvalPolicy(),
                session.deps.contextPolicy(),
                session.deps.maxTurns(),
                session.deps.profileCeiling(),
                profile);
    }

    /** Returns a live run's bound policy, restoring it from durable state only when necessary. */
    ResolvedRunProfile resolvedProfileForRun(DefaultAgentRun<?> run) {
        ResolvedRunProfile resolved = run.resolvedProfile();
        if (resolved != null) {
            return resolved;
        }
        StoredRun stored = session.deps.runStore().findRun(run.runKey())
                .orElseThrow(() -> JaException.executionRejected(
                        "Active run '" + run.runId() + "' has no durable profile"));
        resolved = resolvedProfileFor(stored.profile());
        run.resolvedProfile(resolved);
        return resolved;
    }

    /** Returns the model used to validate attachments for the current session operation. */
    ModelRef sessionOperationModel() {
        return activeOrDefaultResolvedProfile().snapshot().defaultModel();
    }

    /** Returns the target run's frozen model, falling back to the idle scoped default only if absent. */
    ModelRef sessionOperationModel(String runId) {
        DefaultAgentRun<?> run;
        synchronized (state.stateLock) {
            run = state.liveOrSuspendedLocked(runId);
            if (run == null) {
                run = state.reconcilableRunsById.get(runId);
            }
        }
        return run == null ? sessionOperationModel() : resolvedProfileForRun(run).snapshot().defaultModel();
    }

    /** Resolves a stored structured-output contract only when registered with an exact fingerprint. */
    OutputContract<?> resolveRegisteredContract(StoredRun stored) {
        if (stored.outputContractId() == null) {
            return null;
        }
        return session.deps.contractResolver().apply(stored.outputContractId())
                .filter(contract -> Objects.equals(
                        contract.fingerprint(), stored.outputContractFingerprint()))
                .orElse(null);
    }
}
