/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.internal.StoredRunResultResolver;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.subrun.ChildRunResult;
import io.github.kongweiguang.ja.agent.subrun.DefaultSubRunExecutor;
import io.github.kongweiguang.ja.agent.subrun.SubRunEventRelay;
import io.github.kongweiguang.ja.agent.subrun.SubRunParentScope;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

/**
 * Bridges {@link DefaultSubRunExecutor} and scoped {@code wait_subtasks} tool preflight back to
 * {@link AgentRuntime}'s session cache, lifecycle barriers, and reconciliation callbacks.
 *
 * @author kongweiguang
 */
final class RuntimeSubRunBridge {
    private static final int MAX_CHILD_WAIT_IDS = 32;
    private static final int DEFAULT_CHILD_WAIT_TIMEOUT_SECONDS = 30;
    private static final int MAX_CHILD_WAIT_TIMEOUT_SECONDS = 3_600;
    private static final Set<String> WAIT_SUBTASKS_FIELDS =
            Set.of("childRunIds", "requireAll", "timeoutSeconds");

    private final AgentStore store;
    private final Clock clock;
    private final RuntimeLifecycleManager lifecycle;
    private final RuntimeSessionCache sessionCache;
    private final ProfileCeiling profileCeiling;
    private final StoredRunResultResolver resultResolver;
    private final ChildEndSink childEndSink;
    private final ProfileResolverFacade profiles;
    private final LiveEventChannel liveEventChannel;
    private final BiConsumer<RunKey, AgentEvent> parentLiveSink;

    /** Callback notified when a child run reaches a terminal state. */
    @FunctionalInterface
    interface ChildEndSink {
        void onChildRunEnded(RunKey parentRun, RunKey childRun, RunState terminalState, String errorCode);
    }

    /** Narrow profile resolution facade passed to {@link DefaultSubRunExecutor}. */
    interface ProfileResolverFacade {
        Optional<RunProfile> resolve(SessionKey sessionKey, String profileId);

        Optional<RunProfile> find(String profileId);

        Optional<RunProfile> resolveForRecovery(
                SessionKey sessionKey, String profileId, String version, String expectedFingerprint);
    }

    /** Creates the sub-run runtime bridge with optional transient child live-event relaying. */
    RuntimeSubRunBridge(
            AgentStore store,
            Clock clock,
            RuntimeLifecycleManager lifecycle,
            RuntimeSessionCache sessionCache,
            ProfileCeiling profileCeiling,
            StoredRunResultResolver resultResolver,
            ChildEndSink childEndSink,
            ProfileResolverFacade profiles,
            LiveEventChannel liveEventChannel,
            BiConsumer<RunKey, AgentEvent> parentLiveSink) {
        this.store = store;
        this.clock = clock;
        this.lifecycle = lifecycle;
        this.sessionCache = sessionCache;
        this.profileCeiling = profileCeiling;
        this.resultResolver = resultResolver;
        this.childEndSink = childEndSink;
        this.profiles = profiles;
        this.liveEventChannel = liveEventChannel;
        this.parentLiveSink = parentLiveSink;
    }

    /** Resolves parent profile and depth for built-in delegation tools. */
    Optional<SubRunParentScope> resolveParentScope(RunKey parentRun) {
        return store.findRun(parentRun)
                .map(run -> new SubRunParentScope(run.profile(), run.subrunDepth()));
    }

    /** Builds the narrow runtime adapter keeping {@link DefaultSubRunExecutor} decoupled. */
    DefaultSubRunExecutor.SubRunRuntimeAdapter createSubRunAdapter() {
        return new DefaultSubRunExecutor.SubRunRuntimeAdapter() {
            @Override
            public Optional<RunProfile> resolveProfile(SessionKey sessionKey, String profileId) {
                return profiles.resolve(sessionKey, profileId);
            }

            @Override
            public Optional<RunProfile> resolveProfile(String profileId) {
                return profiles.find(profileId);
            }

            @Override
            public ProfileCeiling profileCeiling() {
                return profileCeiling;
            }

            @Override
            public Optional<RunProfile> resolveProfileForRecovery(
                    SessionKey sessionKey,
                    String profileId,
                    String version,
                    String expectedFingerprint) {
                return profiles.resolveForRecovery(
                        sessionKey, profileId, version, expectedFingerprint);
            }

            @Override
            public AutoCloseable beginChildAdmission() {
                lifecycle.beginAdmission();
                if (!lifecycle.isRunning()) {
                    lifecycle.endAdmission();
                    throw JaException.executionRejected(
                            "Agent runtime is not accepting new child runs (draining or closing)");
                }
                AtomicBoolean released = new AtomicBoolean();
                return () -> {
                    if (released.compareAndSet(false, true)) {
                        lifecycle.endAdmission();
                    }
                };
            }

            @Override
            public boolean acceptsNewWork() {
                return lifecycle.isRunning();
            }

            @Override
            public boolean isRuntimeClosing() {
                return lifecycle.isClosingOrClosed();
            }

            @Override
            public <T> CompletionStage<ChildRunResult<T>> startChildSessionRun(
                    ChildRunAdmission admission,
                    UserMessage taskMessage,
                    RunProfileSnapshot effectiveProfile,
                    OutputContract<T> output,
                    CancellationTokenSource childCancellation) {
                AgentSession childSession =
                        sessionCache.openPinnedSessionForAdmittedChild(admission.snapshot().key());
                try {
                    return childSession.startChildRun(
                            admission, taskMessage, effectiveProfile, output, childCancellation);
                } finally {
                    childSession.unpinForAdmission();
                }
            }

            @Override
            public <T> CompletionStage<ChildRunResult<T>> resumeChildSessionRun(
                    RunKey childRun,
                    OutputContract<T> output,
                    CancellationTokenSource childCancellation) {
                AgentSession childSession =
                        sessionCache.openPinnedSessionForAdmittedChild(childRun.sessionKey());
                try {
                    return childSession.resumeChildRun(childRun, output, childCancellation);
                } finally {
                    childSession.unpinForAdmission();
                }
            }

            @Override
            public Optional<StoredRun> findRun(RunKey runKey) {
                return store.findRun(runKey);
            }

            @Override
            public <T> AgentResult<T> resolveTerminalRun(StoredRun stored, OutputContract<T> output) {
                return resultResolver.resolveStrict(stored, output);
            }

            @Override
            public CancellationToken parentRunCancellation(RunKey parentRun) {
                AgentSession cached = sessionCache.getCached(parentRun.sessionKey());
                if (cached == null) {
                    return CancellationToken.none();
                }
                return cached.liveCancellation(parentRun.runId());
            }

            @Override
            public String profileFingerprint(RunProfile profile) {
                return AgentRuntime.profileFingerprint(profile);
            }

            @Override
            public void onChildRunEnded(
                    RunKey parentRun, RunKey childRun, RunState terminalState, String errorCode) {
                childEndSink.onChildRunEnded(parentRun, childRun, terminalState, errorCode);
            }

            @Override
            public AutoCloseable attachChildEventRelay(RunKey parentRun, RunKey childRun) {
                if (liveEventChannel == null || parentLiveSink == null) {
                    return () -> {
                        // Live channel unavailable; skip relay attachment.
                    };
                }
                return SubRunEventRelay.attach(
                        liveEventChannel, parentRun, childRun, clock, parentLiveSink);
            }

            @Override
            public void abortRun(RunKey runKey, String reason) {
                if (lifecycle.isClosingOrClosed()) {
                    interruptLocalForShutdown(runKey, reason);
                    return;
                }
                AgentSession cached = sessionCache.getCached(runKey.sessionKey());
                if (cached != null) {
                    cached.abortRun(runKey.runId(), reason);
                }
            }

            @Override
            public void cancelLocalRun(RunKey runKey, String reason) {
                AgentSession cached = sessionCache.getCached(runKey.sessionKey());
                if (cached != null) {
                    cached.cancelLocalHandle(runKey.runId(), reason);
                }
            }

            @Override
            public boolean isShutdownCancellation(RunKey parentRun) {
                if (lifecycle.isClosingOrClosed()) {
                    return true;
                }
                AgentSession cached = sessionCache.getCached(parentRun.sessionKey());
                return cached != null && cached.isShutdownRequested(parentRun.runId());
            }

            @Override
            public void interruptLocalForShutdown(RunKey runKey, String reason) {
                AgentSession cached = sessionCache.getCached(runKey.sessionKey());
                if (cached != null) {
                    cached.interruptLocalForShutdown(runKey.runId(), reason);
                }
            }
        };
    }

    /**
     * Resolves a {@code wait_subtasks} tool call into a durable {@link ChildWaitRequest} only when
     * every referenced child is owned by {@code parentRun}, timeout is positive, and the wait
     * condition is not already satisfied.
     */
    Optional<ChildWaitRequest> resolveChildWait(RunKey parentRun, ToolCall call) {
        JsonObject arguments = call.arguments();
        if (arguments == null) {
            return Optional.empty();
        }
        for (String field : arguments.fields().keySet()) {
            if (!WAIT_SUBTASKS_FIELDS.contains(field)) {
                return Optional.empty();
            }
        }
        JsonValue idsValue = arguments.get("childRunIds");
        if (!(idsValue instanceof JsonArray idsArray)
                || idsArray.size() == 0
                || idsArray.size() > MAX_CHILD_WAIT_IDS) {
            return Optional.empty();
        }
        LinkedHashSet<String> childRunIds = new LinkedHashSet<>();
        for (JsonValue element : idsArray.values()) {
            if (!(element instanceof JsonString idString) || idString.value().isBlank()) {
                return Optional.empty();
            }
            childRunIds.add(idString.value());
        }
        boolean requireAll = true;
        if (arguments.containsKey("requireAll")) {
            if (!(arguments.get("requireAll") instanceof JsonBoolean flag)) {
                return Optional.empty();
            }
            requireAll = flag.value();
        }
        int timeoutSeconds = DEFAULT_CHILD_WAIT_TIMEOUT_SECONDS;
        if (arguments.containsKey("timeoutSeconds")) {
            if (!(arguments.get("timeoutSeconds") instanceof JsonNumber number)) {
                return Optional.empty();
            }
            try {
                timeoutSeconds = number.intValueExact();
            } catch (ArithmeticException overflow) {
                return Optional.empty();
            }
            if (timeoutSeconds <= 0 || timeoutSeconds > MAX_CHILD_WAIT_TIMEOUT_SECONDS) {
                return Optional.empty();
            }
        }
        Map<String, StoredRun> ownedById = new LinkedHashMap<>();
        for (StoredRun child : store.findChildren(parentRun)) {
            ownedById.put(child.runId(), child);
        }
        List<RunKey> childKeys = new ArrayList<>(childRunIds.size());
        int terminalCount = 0;
        for (String childRunId : childRunIds) {
            StoredRun owned = ownedById.get(childRunId);
            if (owned == null) {
                return Optional.empty();
            }
            childKeys.add(owned.key());
            if (owned.state().isTerminal()) {
                terminalCount++;
            }
        }
        boolean satisfied = requireAll ? terminalCount == childKeys.size() : terminalCount > 0;
        if (satisfied) {
            return Optional.empty();
        }
        Instant waitUntil = clock.instant().plus(Duration.ofSeconds(timeoutSeconds));
        return Optional.of(new ChildWaitRequest(childKeys, requireAll, waitUntil));
    }
}
