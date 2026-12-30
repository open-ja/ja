/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.internal.ExecutionSegment;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.middleware.ContentGuardDecision;
import io.github.kongweiguang.ja.agent.middleware.InputGuardContext;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.AccessScope;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.ProfileRunRequest;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.OperationKeys;
import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.suspension.ApprovalConstraints;
import io.github.kongweiguang.ja.agent.trace.TraceContext;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.media.ValidatedAttachment;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles {@code start} and {@code startWithProfileDefaults} idempotent operationKey validation, profile freezing, attachment decoding, permit reservation, and initial commit.
 *
 * @author kongweiguang
 */
final class SessionRunStarter {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionRunStarter.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionRunStarter(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /**
     * Admits and starts a plain-text or structured run, enforcing idempotency on
     * {@link RunRequest#operationKey()}, narrowing options against the resolved {@link RunProfile},
     * pre-validating attachments once, acquiring bounded blocking admission <em>before</em> writing
     * to the store so rejected requests leave zero database residual, and transferring ownership of
     * both permits and caller-thread {@link TraceContext} via {@link ExecutionSegment}.
     */
    public <T> AgentRun<T> start(RunRequest<T> request) {
        Objects.requireNonNull(request, "request");
        String operationKey = OperationKeys.requireValidOperationKey(request.operationKey());
        // Defer profile resolution until after the caller-only idempotency check. A retry with a
        // changed or revoked profile id must report the operation conflict, not a lookup fallback.
        return startResolved(
                request.message(),
                operationKey,
                null,
                request.profileId(),
                request.options(),
                request.output());
    }

    /**
     * Admits and starts a run inheriting its registered profile's
     * {@link RunProfile#defaultOutputContractId()} without unsafe generic casts.
     *
     * <p>If the resolved profile declares a default output contract id, the contract must be
     * registered on the runtime so its real schema and fingerprint are persisted from admission
     * through recovery and terminal restoration.
     */
    public AgentRun<?> startWithProfileDefaults(ProfileRunRequest request) {
        Objects.requireNonNull(request, "request");
        String operationKey = OperationKeys.requireValidOperationKey(request.operationKey());
        RunProfile profile = session.profileSupport.resolveProfile(request.profileId());
        OutputContract<?> defaultContract = resolveProfileDefaultContract(profile);
        return startResolved(
                request.message(),
                operationKey,
                profile,
                request.profileId(),
                request.options(),
                defaultContract);
    }

    /** Resolves a profile's declared default output contract id, failing fast when unregistered. */
    OutputContract<?> resolveProfileDefaultContract(RunProfile profile) {
        String contractId = profile.defaultOutputContractId();
        if (contractId == null) {
            return null;
        }
        return session.deps.contractResolver().apply(contractId)
                .orElseThrow(() -> JaException.invalidArgument(
                        "Default OutputContract '" + contractId
                                + "' for profile '" + profile.id() + "' is not registered"));
    }

    /** Shared type-safe start implementation reused by {@link AgentSession#start} and {@link AgentSession#startWithProfileDefaults}. */
    /** Starts a run with contract correction policy frozen alongside its durable identity. */
    <T> AgentRun<T> startResolved(
            UserMessage message,
            String operationKey,
            RunProfile profile,
            String requestedProfileId,
            RunOptions options,
            OutputContract<T> output) {
        RunOptions effectiveOptions = options == null ? RunOptions.empty() : options;
        // Centralize effective output contract selection so (id == null) == (fingerprint == null).
        String contractId = output == null ? null : output.id();
        String contractFingerprint = output == null ? null : output.fingerprint();
        OutputProgress outputProgress = contractId == null
                ? OutputProgress.none()
                : new OutputProgress(contractId, contractFingerprint, 0, null, output.maxCorrectionAttempts());
        String callerFingerprint = RunFingerprints.callerRequest(
                requestedProfileId,
                effectiveOptions,
                outputProgress,
                message,
                effectiveOptions.metadata());

        // Check caller identity before freezing the currently active definition. A compatible
        // hot-update must not make an exact retry fail merely because v2 has different defaults.
        Optional<StoredOperation> existingOp = session.deps.runStore().findOperation(session.key, operationKey);
        if (existingOp.isPresent()) {
            StoredOperation bound = existingOp.get();
            Optional<StoredRun> existingRun =
                    session.deps.runStore().findRun(RunKey.of(session.key, bound.runId()));
            boolean matches = bound.requestFingerprint().equals(callerFingerprint);
            if (!matches && existingRun.isPresent()) {
                String legacyFingerprint = RunFingerprints.request(
                        existingRun.get().profile(),
                        outputProgress,
                        message,
                        effectiveOptions.metadata());
                matches = bound.requestFingerprint().equals(legacyFingerprint);
            }
            if (!matches) {
                throw new SessionConflictException(
                        session.key.sessionId(),
                        "Operation key '" + operationKey
                                + "' was already bound with a different request fingerprint");
            }
            if (existingRun.isPresent()) {
                return resolveReplayRun(existingRun.get(), output);
            }
        }

        if (profile == null) {
            profile = session.profileSupport.resolveProfile(requestedProfileId);
        }
        String requestFingerprint = callerFingerprint;
        RunProfileSnapshot profileSnapshot = freezeEffectiveProfile(profile, effectiveOptions, output);
        ResolvedRunProfile resolvedProfile = ResolvedRunProfile.from(
                profile,
                profileSnapshot,
                session.deps.approvalPolicy(),
                session.deps.contextPolicy(),
                session.deps.maxTurns(),
                session.deps.profileCeiling(),
                profile);

        // Increment the in-flight admission barrier BEFORE checking acceptsNewWork() so drain()
        // observes every admission attempt that could race with shutdown.
        session.deps.beginAdmission().run();
        try {
            if (!session.deps.acceptsNewWork().getAsBoolean()) {
                throw JaException.executionRejected(
                        "Agent runtime is not accepting new runs (draining or closing)");
            }

            String runId = UUID.randomUUID().toString();
            RunKey plannedRunKey = RunKey.of(session.key, runId);
            List<AgentEvent.GuardrailTriggered> deferredGuardEvents = new ArrayList<>();
            UserMessage effectiveMessage;
            try {
                effectiveMessage = evaluateInputGuardrails(
                        session.deps.inputGuardrails(),
                        new InputGuardContext(session.key, runId, InputGuardContext.SOURCE_START),
                        message,
                        session.deps.clock(),
                        deferredGuardEvents::add);
            } catch (JaException rejected) {
                publishRejectedInputGuardEvents(plannedRunKey, deferredGuardEvents);
                throw rejected;
            }

            Map<AttachmentContent, ValidatedAttachment> validatedBytes =
                    validateAndDecodeAttachments(List.of(effectiveMessage), profileSnapshot.defaultModel());

            // Reconcile any stale locally pinned handles before checking session occupancy.
            session.profileSupport.reconcileLocalHandles();

            ExecutionAdmission.AdmissionPermit runPermit =
                    session.deps.runDispatcher().acquireBlockingRunPermit(session.key.tenantId(), CancellationToken.none());
            SessionLifecycle.SessionPermit permit = null;
            boolean transferred = false;
            DefaultAgentRun<T> createdRun = null;
            try {
                // Re-check runtime acceptance AFTER acquiring the blocking permit and BEFORE
                // persisting any new work so drain() can never race past an admission waiter.
                if (!session.deps.acceptsNewWork().getAsBoolean()) {
                    throw JaException.executionRejected(
                            "Agent runtime is not accepting new runs (draining or closing)");
                }
                permit = session.lifecycle.acquire(SessionLifecycle.Operation.RUN);
                ensureNoOpenSuspension();
                Instant now = session.deps.clock().instant();
                SessionSnapshot snapshot = session.profileSupport.snapshot();
                PendingQueues preRunQueues;
                List<UserMessage> drainedSteering;
                List<UserMessage> drainedFollowUp;
                synchronized (state.stateLock) {
                    session.commandCoordinator.transferDeferredCommandsLocked();
                    drainedSteering = session.steeringQueue.drain(QueueDrainMode.ALL);
                    drainedFollowUp = session.followUpQueue.drain(QueueDrainMode.ALL);
                    preRunQueues = new PendingQueues(drainedSteering, drainedFollowUp);
                }
                boolean preRunRestored = preRunQueues.steering().isEmpty() && preRunQueues.followUp().isEmpty();
                EntryBatch initialBatch = encodeMessages(
                        List.of(effectiveMessage),
                        snapshot.tipEntryId(),
                        snapshot.version(),
                        now,
                        validatedBytes);
                String firstEntryId = initialBatch.entries().getFirst().id();
                RunKey runKey = plannedRunKey;
                ExecutionFence fence = new ExecutionFence(
                        session.deps.instanceId(), 0L, now.plus(session.deps.leaseDuration()));

                StoredRun initialRun = new StoredRun(
                        runKey,
                        RunState.ACCEPTED,
                        ExecutionPhase.PREPARE_TURN,
                        0L,
                        fence,
                        firstEntryId,
                        null,
                        profileSnapshot,
                        RunAccounting.ZERO,
                        contractId,
                        contractFingerprint,
                        null,
                        null,
                        0,
                        null,
                        null,
                        null,
                        now,
                        now,
                        null,
                        null);
                RunCheckpoint initialCheckpoint = new RunCheckpoint(
                        runKey,
                        0L,
                        ExecutionPhase.PREPARE_TURN,
                        0,
                        firstEntryId,
                        null,
                        null,
                        profileSnapshot,
                        TurnSnapshot.initial(0),
                        RunAccounting.ZERO,
                        outputProgress,
                        preRunQueues,
                        List.of());
                List<JournalEventDraft> drafts = List.of(new JournalEventDraft(
                        "run.started",
                        firstEntryId,
                        JsonObject.builder()
                                .put("profileId", profileSnapshot.profileId())
                                .build()));
                StartRunCommand command = new StartRunCommand(
                        session.key,
                        snapshot.version(),
                        snapshot.tipEntryId(),
                        initialBatch,
                        initialRun,
                        initialCheckpoint,
                        operationKey,
                        requestFingerprint,
                        fence,
                        drafts);
                if (!session.deps.acceptsNewWork().getAsBoolean()) {
                    restorePreRunQueuesIfNeeded(preRunRestored, drainedSteering, drainedFollowUp);
                    preRunRestored = true;
                    throw JaException.executionRejected(
                            "Agent runtime is not accepting new runs (draining or closing)");
                }
                TraceContext traceContext = session.deps.runDispatcher().captureTraceContext();
                CommitResult committed;
                try {
                    committed = session.deps.runDispatcher().startRunDurably(command);
                } catch (RuntimeException startError) {
                    restorePreRunQueuesIfNeeded(preRunRestored, drainedSteering, drainedFollowUp);
                    preRunRestored = true;
                    throw startError;
                }
                if (committed.idempotentReplay()) {
                    restorePreRunQueuesIfNeeded(preRunRestored, drainedSteering, drainedFollowUp);
                    preRunRestored = true;
                    return resolveReplayRun(committed.run(), output);
                }
                preRunRestored = true;

                createdRun = state.createLiveRun(
                        committed.run().key(),
                        RunState.ACCEPTED,
                        permit.cancellation(),
                        output,
                        profile,
                        profileSnapshot.maxTokens(),
                        profileSnapshot.temperature());
                createdRun.resolvedProfile(resolvedProfile);
                createdRun.fence(committed.run().fence());
                createdRun.onCommittedEvents(committed.appendedEvents());
                createdRun.registerObservers();
                for (AgentEvent.GuardrailTriggered guardEvent : deferredGuardEvents) {
                    createdRun.emit(guardEvent);
                }
                ExecutionFence effectiveFence = committed.run().fence();
                ExecutionSegment segment = new ExecutionSegment(
                        createdRun, effectiveFence, permit, runPermit, traceContext);
                boolean published;
                synchronized (state.stateLock) {
                    published = state.tryPublishRunSegmentLocked(createdRun, segment, permit, true);
                }
                if (!published) {
                    SessionLifecycleCoordinator.settleUnpublishedRunForShutdown(createdRun);
                    throw SessionLifecycleCoordinator.shutdownObservationError();
                }
                transferred = true;
                session.resumeCoordinator.dispatchSegment(createdRun, segment);
                return createdRun;
            } finally {
                if (!transferred) {
                    session.lifecycleCoordinator.closePermitsSafely(permit, runPermit);
                }
            }
        } finally {
            session.deps.endAdmission().run();
        }
    }

    /**
     * Re-enqueues drained pre-run commands back into local session queues when a run fails to
     * start durably or replays an already-started run.
     */
    private void restorePreRunQueuesIfNeeded(
            boolean alreadyRestored,
            List<UserMessage> steering,
            List<UserMessage> followUp) {
        if (alreadyRestored) {
            return;
        }
        synchronized (state.stateLock) {
            for (UserMessage message : steering) {
                try {
                    session.steeringQueue.enqueue(message);
                } catch (JaException ignored) {
                    // Best-effort restore when queue bounds are saturated by concurrent callers.
                }
            }
            for (UserMessage message : followUp) {
                try {
                    session.followUpQueue.enqueue(message);
                } catch (JaException ignored) {
                    // Best-effort restore when queue bounds are saturated by concurrent callers.
                }
            }
        }
    }

    /** Resolves an idempotent replay against live handles or durable state with contract checks. */
    @SuppressWarnings("unchecked")
    <T> AgentRun<T> resolveReplayRun(StoredRun stored, OutputContract<T> requestedContract) {
        if (requestedContract != null) {
            if (!Objects.equals(stored.outputContractId(), requestedContract.id())
                    || !Objects.equals(
                            stored.outputContractFingerprint(), requestedContract.fingerprint())) {
                throw JaException.suspensionConflict(
                        "OutputContract mismatch for replayed run '" + stored.runId() + "'");
            }
        }
        synchronized (state.stateLock) {
            DefaultAgentRun<?> live = state.liveOrSuspendedLocked(stored.runId());
            if (live != null) {
                return (AgentRun<T>) live;
            }
            DefaultAgentRun<?> cached = state.terminalCache.get(stored.runId());
            if (cached != null) {
                return (AgentRun<T>) cached;
            }
        }
        OutputContract<T> contract = requestedContract != null
                ? requestedContract
                : (OutputContract<T>) session.profileSupport.resolveRegisteredContract(stored);
        if (stored.state().isTerminal()) {
            return state.restoredTerminalRun(stored, contract);
        }
        // Register non-terminal replay handles with the reconciler so callers awaiting result()
        // converge automatically once the owning worker completes or cancels the durable run.
        DefaultAgentRun<T> snapshot;
        boolean settleForShutdown = false;
        synchronized (state.stateLock) {
            DefaultAgentRun<?> existing = state.liveOrSuspendedLocked(stored.runId());
            if (existing != null) {
                return (AgentRun<T>) existing;
            }
            snapshot = DefaultAgentRun.restoredSnapshot(
                    stored,
                    contract,
                    session.deps.liveEventChannel(),
                    session.deps.streamEpoch(),
                    session.deps.clock(),
                    session.abortCoordinator::abortHandle);
            snapshot.commandHandler(session.commandHandler);
            state.wireLiveSequence(snapshot);
            if (state.closingOrClosed || session.lifecycle.isClosed()) {
                settleForShutdown = true;
            } else {
                state.reconcilableRunsById.put(stored.runId(), snapshot);
                state.registerObserverLocked(snapshot);
            }
        }
        if (settleForShutdown) {
            snapshot.failObservation(SessionLifecycleCoordinator.shutdownObservationError());
        }
        return snapshot;
    }

    /** Rejects new runs, steering, follow-ups, or compaction while an open suspension owns the session. */
    void ensureNoOpenSuspension() {
        synchronized (state.stateLock) {
            if (!state.suspendedRunsById.isEmpty()) {
                throw new SessionBusyException(session.sessionId());
            }
        }
    }

    /**
     * Freezes caller narrowing against both the profile and runtime ceiling.
     *
     * <p>Explicit allowlists may not escalate beyond either layer. An empty non-null tool
     * allowlist retains the legacy no-op behavior; explicit {@link AccessScope#none()} never does.
     * Budget and turn caps are narrowed rather than replaced so a caller cannot remove a cap.
     */
    RunProfileSnapshot freezeEffectiveProfile(
            RunProfile profile, RunOptions options, OutputContract<?> output) {
        RunOptions effectiveOptions = options == null ? RunOptions.empty() : options;
        ProfileCeiling ceiling = session.deps.profileCeiling();
        ModelRef defaultModel = profile.defaultModel();
        List<ModelRef> candidateModels = profile.candidateModels();
        for (ModelRef candidate : candidateModels) {
            if (!ceiling.permitsModel(candidate)) {
                throw JaException.executionRejected(
                        "Profile model '" + candidate.model() + "' is outside the runtime ceiling");
            }
        }
        if (effectiveOptions.model() != null) {
            if (!profile.isModelAllowed(effectiveOptions.model())) {
                throw JaException.executionRejected(
                        "Requested model is outside profile '" + profile.id() + "' candidateModels");
            }
            if (!ceiling.permitsModel(effectiveOptions.model())) {
                throw JaException.executionRejected(
                        "Requested model is outside the runtime profile ceiling");
            }
            defaultModel = effectiveOptions.model();
            candidateModels = List.of(defaultModel);
        }

        if (profile.toolScope().mode() == AccessScope.Mode.ONLY
                && !profile.toolScope().isSubsetOf(ceiling.toolScope())) {
            throw JaException.executionRejected(
                    "Profile tool scope exceeds the runtime ceiling");
        }
        AccessScope effectiveToolScope = profile.toolScope().intersect(ceiling.toolScope());
        if (effectiveOptions.toolAllowlist() != null
                && !effectiveOptions.toolAllowlist().isEmpty()) {
            for (String tool : effectiveOptions.toolAllowlist()) {
                if (!effectiveToolScope.permits(tool)) {
                    throw JaException.executionRejected(
                            "Requested tool '" + tool + "' is outside profile '"
                                    + profile.id() + "' effective tool scope");
                }
            }
            effectiveToolScope = effectiveToolScope.intersect(
                    AccessScope.only(effectiveOptions.toolAllowlist()));
        }
        if (profile.mcpServerScope().mode() == AccessScope.Mode.ONLY
                && !profile.mcpServerScope().isSubsetOf(ceiling.mcpServerScope())) {
            throw JaException.executionRejected(
                    "Profile MCP server scope exceeds the runtime ceiling");
        }
        AccessScope effectiveMcpScope =
                profile.mcpServerScope().intersect(ceiling.mcpServerScope());

        String outputContractId = output != null ? output.id() : null;
        RunBudget budget = RunBudget.narrow(
                ceiling.budget(),
                RunBudget.narrow(profile.defaultBudget(), effectiveOptions.budget()));
        PromptCachePolicy cachePolicy = effectiveOptions.cachePolicy() != null
                ? effectiveOptions.cachePolicy()
                : profile.cachePolicy();
        ThinkingLevel thinkingLevel = effectiveOptions.thinkingLevel() != null
                ? effectiveOptions.thinkingLevel()
                : profile.thinkingLevel();
        Integer effectiveMaxTokens = effectiveOptions.maxTokens() != null
                ? effectiveOptions.maxTokens()
                : session.deps.maxTokens();
        Double effectiveTemperature = effectiveOptions.temperature() != null
                ? effectiveOptions.temperature()
                : session.deps.temperature();
        ApprovalConstraints frozenApprovalConstraints = ApprovalConstraints.merge(
                ceiling.approvalConstraints(), profile.approvalConstraints());
        Integer frozenMaxTurns = minNullable(ceiling.maxTurns(), profile.maxTurns());
        String fingerprint = RunFingerprints.profile(profile);
        return new RunProfileSnapshot(
                profile.id(),
                profile.version(),
                fingerprint,
                session.key,
                defaultModel,
                candidateModels,
                scopeProjection(effectiveToolScope),
                scopeProjection(effectiveMcpScope),
                budget,
                profile.toolExecutionPolicy(),
                profile.loopGuardPolicy(),
                cachePolicy,
                thinkingLevel,
                profile.subRunPolicy(),
                outputContractId,
                effectiveMaxTokens,
                effectiveTemperature,
                effectiveToolScope,
                effectiveMcpScope,
                profile.contextPolicy(),
                frozenApprovalConstraints,
                frozenMaxTurns,
                "v3");
    }

    /** Projects an explicit scope into the legacy collection without changing its meaning. */
    static Set<String> scopeProjection(AccessScope scope) {
        return scope.mode() == AccessScope.Mode.ONLY ? scope.allowedIds() : Set.of();
    }

    /** Returns the smallest non-null integer cap, or null when every layer is uncapped. */
    static Integer minNullable(Integer first, Integer second) {
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        return Math.min(first, second);
    }

    /**
     * Validates incoming attachments once against runtime policy and model capabilities, skipping
     * provider capability lookup entirely for plain-text messages.
     */
    Map<AttachmentContent, ValidatedAttachment> validateAndDecodeAttachments(
            List<Message> messages, ModelRef model) {
        boolean hasAttachment = false;
        for (Message message : messages) {
            for (ContentBlock block : contentBlocks(message)) {
                if (block instanceof AttachmentContent) {
                    hasAttachment = true;
                    break;
                }
            }
            if (hasAttachment) {
                break;
            }
        }
        if (!hasAttachment) {
            return Map.of();
        }
        ModelCapabilities capabilities = session.deps.providerRegistry().resolve(model).capabilities(model);
        return session.deps.attachmentPolicy().validateAndDecode(messages, capabilities);
    }

    /** Encodes messages into entries while externalizing binary attachments into stored payloads. */
    EntryBatch encodeMessages(
            List<Message> messages,
            String startParentId,
            long startVersion,
            Instant timestamp,
            Map<AttachmentContent, ValidatedAttachment> validatedBytes) {
        List<SessionEntry> entries = new ArrayList<>(messages.size());
        List<StoredAttachment> attachments = new ArrayList<>();
        AttachmentWriter writer = content -> {
            ValidatedAttachment validated = validatedBytes.get(content);
            byte[] bytes = validated != null ? validated.decodedBytes() : decodeBase64Once(content);
            String sha256 = validated != null
                    ? validated.sha256Hex()
                    : sha256Hex(bytes);
            String attachmentId = "att-" + UUID.randomUUID();
            String fileName = content instanceof DocumentContent document ? document.fileName() : null;
            AttachmentRef reference = new AttachmentRef(
                    attachmentId,
                    content.modality(),
                    content.mimeType(),
                    fileName,
                    bytes.length,
                    sha256);
            attachments.add(new StoredAttachment(reference, bytes));
            return reference;
        };
        String parentId = startParentId;
        long revision = startVersion;
        for (Message message : messages) {
            revision = Math.addExact(revision, 1L);
            SessionEntry entry = new SessionEntry(
                    UUID.randomUUID().toString(),
                    session.sessionId(),
                    parentId,
                    revision,
                    EntryType.MESSAGE,
                    MessageCodec.toJson(message, writer),
                    timestamp);
            entries.add(entry);
            parentId = entry.id();
        }
        return new EntryBatch(entries, attachments);
    }

    /** Extracts content blocks across sealed message variants. */
    static List<ContentBlock> contentBlocks(Message message) {
        return switch (message) {
            case SystemMessage ignored -> List.of();
            case UserMessage user -> user.content();
            case AssistantMessage assistant -> assistant.content();
            case ToolResultMessage result -> result.content();
            default -> List.of();
        };
    }

    /** Decodes one attachment payload strictly with standard Base64 semantics. */
    static byte[] decodeBase64Once(AttachmentContent content) {
        try {
            return Base64.getDecoder().decode(content.base64Data());
        } catch (IllegalArgumentException error) {
            throw JaException.invalidAttachment("Attachment base64Data is not valid strict base64");
        }
    }

    /**
     * Evaluates ordered {@link InputGuardrail}s against a user message before it enters model
     * context or durable queues.
     *
     * <p>Unexpected {@link ContentGuardDecision.Retry} results on input fail closed with
     * {@code REJECT} because user prompts cannot be regenerated by the model.
     */
    static UserMessage evaluateInputGuardrails(
            List<InputGuardrail> guardrails,
            InputGuardContext context,
            UserMessage message,
            Clock clock,
            Consumer<AgentEvent.GuardrailTriggered> eventSink) {
        if (guardrails == null || guardrails.isEmpty()) {
            return message;
        }
        RunKey runKey = RunKey.of(context.sessionKey(), context.runId());
        UserMessage current = message;
        Instant now = clock.instant();
        for (InputGuardrail guardrail : guardrails) {
            ContentGuardDecision decision = guardrail.evaluate(context, current);
            if (decision == null || decision instanceof ContentGuardDecision.Allow) {
                continue;
            }
            switch (decision) {
                case ContentGuardDecision.Transform transform -> {
                    if (!(transform.transformed() instanceof UserMessage replacement)) {
                        JaException error = JaException.executionRejected(
                                "Input guardrail '" + guardrail.name()
                                        + "' transformed prompt to non-user message");
                        emitSafely(eventSink, new AgentEvent.GuardrailTriggered(
                                runKey,
                                "input",
                                guardrail.name(),
                                "REJECT",
                                sanitizeGuardReason(error.getMessage()),
                                now));
                        throw error;
                    }
                    current = replacement;
                    emitSafely(eventSink, new AgentEvent.GuardrailTriggered(
                            runKey,
                            "input",
                            guardrail.name(),
                            "TRANSFORM",
                            sanitizeGuardReason(transform.reason()),
                            now));
                }
                case ContentGuardDecision.Reject reject -> {
                    emitSafely(eventSink, new AgentEvent.GuardrailTriggered(
                            runKey,
                            "input",
                            guardrail.name(),
                            "REJECT",
                            sanitizeGuardReason(reject.reason()),
                            now));
                    throw JaException.of(
                            reject.errorCode(),
                            false,
                            null,
                            null,
                            reject.safeMessage(),
                            null);
                }
                case ContentGuardDecision.Retry retry -> {
                    String safeReason = sanitizeGuardReason(
                            "Retry decision is not supported for input guardrails: " + retry.reason());
                    LOGGER.warn(
                            "Input guardrail '{}' returned unsupported Retry decision; rejecting safely",
                            guardrail.name());
                    emitSafely(eventSink, new AgentEvent.GuardrailTriggered(
                            runKey,
                            "input",
                            guardrail.name(),
                            "REJECT",
                            safeReason,
                            now));
                    throw JaException.executionRejected(safeReason);
                }
                default -> throw JaException.internalError(
                        "Unsupported ContentGuardDecision: " + decision.getClass().getName(), null);
            }
        }
        return current;
    }

    /** Publishes pre-start guardrail audit events onto the live channel when a prompt is rejected. */
    private void publishRejectedInputGuardEvents(
            RunKey runKey, List<AgentEvent.GuardrailTriggered> events) {
        if (events.isEmpty()) {
            return;
        }
        DefaultAgentRun.LiveEventPublisher publisher = session.deps.liveEnvelopePublisher();
        if (publisher == null) {
            return;
        }
        for (AgentEvent.GuardrailTriggered event : events) {
            try {
                publisher.publish(runKey, null, event);
            } catch (Throwable error) {
                LOGGER.debug(
                        "Failed publishing pre-start guardrail event for {}: {}",
                        runKey.runId(),
                        sanitizeGuardReason(error.getMessage()));
            }
        }
    }

    /** Invokes an optional guardrail event sink without letting observer faults mask decisions. */
    private static void emitSafely(
            Consumer<AgentEvent.GuardrailTriggered> eventSink,
            AgentEvent.GuardrailTriggered event) {
        if (eventSink == null) {
            return;
        }
        try {
            eventSink.accept(event);
        } catch (Throwable error) {
            LOGGER.debug(
                    "Failed delivering guardrail event for {}: {}",
                    event.runKey().runId(),
                    sanitizeGuardReason(error.getMessage()));
        }
    }

    /** Redacts and bounds guardrail reason text before publishing audit events or logs. */
    private static String sanitizeGuardReason(String reason) {
        if (reason == null || reason.isBlank()) {
            return "";
        }
        return SensitiveDataSanitizer.sanitizeDiagnostic(reason, AgentSession.MAX_DIAGNOSTIC_CHARS);
    }

    /** Computes a lowercase hexadecimal SHA-256 digest. */
    static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw JaException.internalError("SHA-256 is unavailable", error);
        }
    }
}
