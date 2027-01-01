/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.provider;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.DefaultEventStream;
import io.github.kongweiguang.ja.ai.stream.ModelEventSink;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Mutable per-request assembly boundary producing immutable partial and terminal message snapshots.
 *
 * @author kongweiguang
 */
public final class AssistantMessageAccumulator {
    /** Sentinel id used only for the transient placeholder before a streamed identity arrives. */
    private static final String PENDING_TOOL_CALL_ID = "__ja-pending-tool-call-id__";
    /** Sentinel name used only for the transient placeholder before a streamed identity arrives. */
    private static final String PENDING_TOOL_CALL_NAME = "__ja-pending-tool-call-name__";

    private final java.util.concurrent.locks.ReentrantLock lock =
            new java.util.concurrent.locks.ReentrantLock();
    private final CompletionRequest request;
    private final DefaultEventStream<AssistantMessageEvent, AssistantMessage> stream;
    private final ModelEventSink sink;
    private final List<ContentBlock> content = new ArrayList<>();
    private final List<TextBuffer> textBuffers = new ArrayList<>();
    private final Instant timestamp = Instant.now();
    private final long startedNanos = System.nanoTime();

    private String responseId;
    private Usage usage = Usage.ZERO;
    private StopReason stopReason = StopReason.STOP;
    private String errorMessage;
    private boolean started;
    private boolean terminalDelivered;
    private volatile boolean visibleOutput;

    /** Creates an accumulator owned by one logical request, shared only by its retry attempts. */
    public AssistantMessageAccumulator(
            CompletionRequest request,
            DefaultEventStream<AssistantMessageEvent, AssistantMessage> stream) {
        this(request, stream, ModelEventSink.noop());
    }

    /**
     * Creates an accumulator owned by one logical request that forwards every ordered event to
     * both the lossless internal sink and the bounded external event stream.
     */
    public AssistantMessageAccumulator(
            CompletionRequest request,
            DefaultEventStream<AssistantMessageEvent, AssistantMessage> stream,
            ModelEventSink sink) {
        this.request = Objects.requireNonNull(request, "request");
        this.stream = Objects.requireNonNull(stream, "stream");
        this.sink = Objects.requireNonNull(sink, "sink");
    }

    /** Emits Start exactly once across all retry attempts. */
    public void start() {
        lock.lock();
        try {
            if (started) {
                return;
            }
            started = true;
            emit(new AssistantMessageEvent.Start(snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /** Starts a text block and returns its stable content index. */
    public int beginText() {
        lock.lock();
        try {
            visibleOutput = true;
            TextContent initial = TextContent.of("");
            content.add(initial);
            textBuffers.add(new TextBuffer(false, null, false, initial));
            int index = content.size() - 1;
            emit(new AssistantMessageEvent.TextStart(index, snapshot(false)));
            return index;
        } finally {
            lock.unlock();
        }
    }

    /** Appends text to an existing block in O(1) amortized time and emits its immutable partial snapshot. */
    public void appendText(int index, String delta) {
        Objects.requireNonNull(delta, "delta");
        lock.lock();
        try {
            textBuffer(index, false).append(delta);
            visibleOutput = true;
            emit(new AssistantMessageEvent.TextDelta(index, delta, snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /** Emits the authoritative end of a text block, reusing the cached block when unchanged. */
    public void endText(int index) {
        lock.lock();
        try {
            TextBuffer buffer = textBuffer(index, false);
            TextContent block = (TextContent) buffer.materialize();
            content.set(index, block);
            emit(new AssistantMessageEvent.TextEnd(index, block.text(), snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /** Starts a visible reasoning block. */
    public int beginThinking() {
        return beginThinking(null, false);
    }

    /** Starts a reasoning block with an optional opaque signature and redaction marker. */
    public int beginThinking(String signature, boolean redacted) {
        lock.lock();
        try {
            visibleOutput = true;
            ThinkingContent initial = new ThinkingContent("", signature, redacted);
            content.add(initial);
            textBuffers.add(new TextBuffer(true, signature, redacted, initial));
            int index = content.size() - 1;
            emit(new AssistantMessageEvent.ThinkingStart(index, snapshot(false)));
            return index;
        } finally {
            lock.unlock();
        }
    }

    /** Appends reasoning text in O(1) amortized time while preserving signature and redaction metadata. */
    public void appendThinking(int index, String delta) {
        Objects.requireNonNull(delta, "delta");
        lock.lock();
        try {
            textBuffer(index, true).append(delta);
            visibleOutput = true;
            emit(new AssistantMessageEvent.ThinkingDelta(index, delta, snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /** Updates opaque reasoning replay metadata without inventing a user-visible text delta. */
    public void updateThinkingSignature(int index, String signature) {
        lock.lock();
        try {
            textBuffer(index, true).updateSignature(signature);
        } finally {
            lock.unlock();
        }
    }

    /** Emits the authoritative end of a reasoning block, reusing the cached block when unchanged. */
    public void endThinking(int index) {
        lock.lock();
        try {
            TextBuffer buffer = textBuffer(index, true);
            ThinkingContent block = (ThinkingContent) buffer.materialize();
            content.set(index, block);
            emit(new AssistantMessageEvent.ThinkingEnd(index, block.thinking(), snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Starts a tool call whose arguments are still incomplete and must not be executed.
     *
     * <p>Streaming providers may not have received the real {@code id} or {@code name} yet when
     * the first fragment arrives. Because {@link ToolCall} rejects blank identities at the domain
     * boundary, an internal sentinel substitutes for blank inputs until resolved by
     * {@link #endToolCall(int, ToolCall)}, {@link #updateToolCallIdentity(int, String, String)},
     * or {@link #invalidateToolCall(int, String)}. Emitted events carry empty strings for
     * unresolved fields and {@link #snapshot(boolean)} filters any unresolved placeholder call.
     */
    public int beginToolCall(String id, String name) {
        lock.lock();
        try {
            visibleOutput = true;
            boolean pendingId = id == null || id.isBlank();
            boolean pendingName = name == null || name.isBlank();
            String internalId = pendingId ? PENDING_TOOL_CALL_ID : id;
            String internalName = pendingName ? PENDING_TOOL_CALL_NAME : name;
            content.add(ToolCall.of(
                    internalId,
                    internalName,
                    java.util.Map.of()));
            textBuffers.add(null);
            int index = content.size() - 1;
            // Never emit internal sentinels; use empty strings for unresolved identity fields.
            emit(new AssistantMessageEvent.ToolCallStart(
                    index,
                    pendingId ? "" : id,
                    pendingName ? "" : name,
                    snapshot(false)));
            return index;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Updates the accumulator's pending tool-call identity slot when a provider resolves a
     * non-blank {@code id} or {@code name} from a later streaming delta so interrupted streams
     * never expose internal placeholders.
     *
     * @param index content index returned by {@link #beginToolCall(String, String)}
     * @param id resolved non-blank call id, or {@code null} to leave the current id unchanged
     * @param name resolved non-blank tool name, or {@code null} to leave the current name unchanged
     */
    public void updateToolCallIdentity(int index, String id, String name) {
        lock.lock();
        try {
            ToolCall call = block(index, ToolCall.class);
            String resolvedId = id != null && !id.isBlank() ? id : call.id();
            String resolvedName = name != null && !name.isBlank() ? name : call.name();
            // Never regress an authentic identity back to a pending placeholder.
            if (PENDING_TOOL_CALL_ID.equals(resolvedId) && !PENDING_TOOL_CALL_ID.equals(call.id())) {
                resolvedId = call.id();
            }
            if (PENDING_TOOL_CALL_NAME.equals(resolvedName) && !PENDING_TOOL_CALL_NAME.equals(call.name())) {
                resolvedName = call.name();
            }
            if (!resolvedId.equals(call.id()) || !resolvedName.equals(call.name())) {
                content.set(index, new ToolCall(
                        resolvedId,
                        resolvedName,
                        call.arguments(),
                        call.argumentsError(),
                        call.thoughtSignature()));
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Updates opaque provider replay metadata on a tool call without emitting a user-visible delta.
     *
     * <p>Mirrors {@link #updateThinkingSignature(int, String)} so protocols like Gemini can carry
     * thought signatures across multi-turn tool replay without leaking them into streaming deltas.
     */
    public void updateToolCallThoughtSignature(int index, String thoughtSignature) {
        lock.lock();
        try {
            ToolCall call = block(index, ToolCall.class);
            if (!Objects.equals(call.thoughtSignature(), thoughtSignature)) {
                content.set(index, call.withThoughtSignature(thoughtSignature));
            }
        } finally {
            lock.unlock();
        }
    }

    /** Emits a raw argument fragment without treating it as valid JSON. */
    public void appendToolCall(int index, String delta) {
        Objects.requireNonNull(delta, "delta");
        lock.lock();
        try {
            block(index, ToolCall.class);
            visibleOutput = true;
            emit(new AssistantMessageEvent.ToolCallDelta(index, delta, snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Replaces a partial call with its final parsed or explicitly invalid value, preserving any
     * previously recorded thought signature when the finalized call omits one.
     */
    public void endToolCall(int index, ToolCall toolCall) {
        Objects.requireNonNull(toolCall, "toolCall");
        lock.lock();
        try {
            ToolCall existing = block(index, ToolCall.class);
            ToolCall resolved = toolCall.thoughtSignature() == null && existing.thoughtSignature() != null
                    ? toolCall.withThoughtSignature(existing.thoughtSignature())
                    : toolCall;
            content.set(index, resolved);
            emit(new AssistantMessageEvent.ToolCallEnd(index, resolved, snapshot(false)));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks an interrupted call invalid in place so subsequent content indices remain stable.
     *
     * <p>Entries whose identity fields still carry internal sentinels are filtered out by
     * {@link #snapshot(boolean)}.
     */
    public void invalidateToolCall(int index, String error) {
        lock.lock();
        try {
            ToolCall call = block(index, ToolCall.class);
            content.set(index, new ToolCall(
                    call.id(),
                    call.name(),
                    java.util.Map.of(),
                    error,
                    call.thoughtSignature()));
        } finally {
            lock.unlock();
        }
    }

    /** Returns the current partial call for protocol assembly bookkeeping. */
    public ToolCall toolCall(int index) {
        lock.lock();
        try {
            return block(index, ToolCall.class);
        } finally {
            lock.unlock();
        }
    }

    /** Returns the current content count for adapters allocating block indices. */
    public int contentSize() {
        lock.lock();
        try {
            return content.size();
        } finally {
            lock.unlock();
        }
    }

    /** Updates the upstream response identifier when supplied. */
    public void updateResponseId(String value) {
        lock.lock();
        try {
            if (value != null && !value.isBlank()) {
                responseId = value;
            }
        } finally {
            lock.unlock();
        }
    }

    /** Replaces usage with the latest cumulative provider report. */
    public void updateUsage(Usage value) {
        lock.lock();
        try {
            if (value != null) {
                usage = value;
            }
        } finally {
            lock.unlock();
        }
    }

    /** Returns whether any content structure or delta makes retry replay unsafe. */
    public boolean hasEmittedVisibleOutput() {
        return visibleOutput;
    }

    /** Builds the successful terminal message with monotonic elapsed duration. */
    public AssistantMessage complete(
            StopReason reason, Usage finalUsage, String finalResponseId) {
        lock.lock();
        try {
            stopReason = Objects.requireNonNull(reason, "reason");
            usage = Objects.requireNonNull(finalUsage, "finalUsage");
            responseId = finalResponseId == null || finalResponseId.isBlank() ? null : finalResponseId;
            errorMessage = null;
            return snapshot(true);
        } finally {
            lock.unlock();
        }
    }

    /** Builds the failed terminal message with ERROR or ABORTED semantics. */
    public AssistantMessage error(JaException cause) {
        Objects.requireNonNull(cause, "cause");
        lock.lock();
        try {
            stopReason = cause.errorCode() == JaErrorCode.CANCELLED ? StopReason.ABORTED : StopReason.ERROR;
            errorMessage = SensitiveDataSanitizer.sanitizeDiagnostic(cause.getMessage(), 1_024);
            return snapshot(true);
        } finally {
            lock.unlock();
        }
    }

    /** Returns the normalized terminal reason selected by {@link #error(JaException)}. */
    public StopReason errorStopReason() {
        lock.lock();
        try {
            return stopReason;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Delivers the terminal {@link AssistantMessageEvent.Done} event to the internal sink and then
     * atomically completes the underlying event stream.
     */
    public boolean completeStream(
            AssistantMessageEvent.Done event, AssistantMessage message) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(message, "message");
        lock.lock();
        try {
            if (terminalDelivered) {
                return false;
            }
            terminalDelivered = true;
            sink.accept(event);
            return stream.complete(event, message);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Delivers the terminal {@link AssistantMessageEvent.Error} event to the internal sink and then
     * atomically fails the underlying event stream.
     */
    public boolean failStream(
            AssistantMessageEvent.Error event, Throwable cause) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(cause, "cause");
        lock.lock();
        try {
            if (terminalDelivered) {
                return false;
            }
            terminalDelivered = true;
            sink.accept(event);
            return stream.fail(event, cause);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Dispatches one non-terminal event synchronously to the lossless internal sink before
     * publishing to the bounded external stream.
     */
    private void emit(AssistantMessageEvent event) {
        sink.accept(event);
        stream.emit(event);
    }

    /**
     * Creates an immutable snapshot; only terminal snapshots include elapsed duration and errors.
     *
     * Any ToolCall still carrying internal pending placeholder identity strings is filtered out
     * before the snapshot is published so placeholders can never appear in any emitted
     * {@link AssistantMessage}.
     */
    private AssistantMessage snapshot(boolean terminal) {
        boolean hasPendingToolCall = false;
        for (int i = 0, size = content.size(); i < size; i++) {
            ContentBlock block = materializeBlock(i);
            if (isPendingToolCall(block)) {
                hasPendingToolCall = true;
            }
        }
        // AssistantMessage defensively runs List.copyOf(content), so passing content directly when
        // unfiltered avoids an extra intermediate ArrayList copy on every streaming delta.
        List<ContentBlock> safeContent;
        if (!hasPendingToolCall) {
            safeContent = content;
        } else {
            List<ContentBlock> filtered = new ArrayList<>(content.size() - 1);
            for (int i = 0, size = content.size(); i < size; i++) {
                ContentBlock block = content.get(i);
                if (!isPendingToolCall(block)) {
                    filtered.add(block);
                }
            }
            safeContent = filtered;
        }
        return new AssistantMessage(
                safeContent,
                request.model().api(),
                request.model().provider(),
                request.model().model(),
                responseId,
                usage,
                stopReason,
                terminal ? errorMessage : null,
                timestamp,
                terminal ? Duration.ofNanos(Math.max(0, System.nanoTime() - startedNanos)) : Duration.ZERO);
    }

    /** Returns whether a block is a placeholder tool call whose identity has not resolved yet. */
    private static boolean isPendingToolCall(ContentBlock block) {
        return block instanceof ToolCall call
                && (PENDING_TOOL_CALL_ID.equals(call.id())
                        || PENDING_TOOL_CALL_NAME.equals(call.name()));
    }

    /** Materializes a dirty text or thinking buffer into {@link #content}, reusing clean blocks. */
    private ContentBlock materializeBlock(int index) {
        TextBuffer buffer = textBuffers.get(index);
        if (buffer != null) {
            ContentBlock materialized = buffer.materialize();
            content.set(index, materialized);
            return materialized;
        }
        return content.get(index);
    }

    /** Returns the incremental buffer for a text or thinking slot or reports an adapter bug. */
    private TextBuffer textBuffer(int index, boolean thinking) {
        if (index < 0 || index >= textBuffers.size()) {
            throw JaException.internalError("Invalid content block index " + index, null);
        }
        TextBuffer buffer = textBuffers.get(index);
        if (buffer == null || buffer.thinking != thinking) {
            throw JaException.internalError("Invalid content block index " + index, null);
        }
        return buffer;
    }

    /** Returns a correctly typed block or identifies an adapter bug as an internal failure. */
    private <T> T block(int index, Class<T> type) {
        if (index < 0 || index >= content.size() || !type.isInstance(content.get(index))) {
            throw JaException.internalError("Invalid content block index " + index, null);
        }
        return type.cast(content.get(index));
    }

    /** Tracks incremental text or thinking growth and lazily caches its immutable content block. */
    private static final class TextBuffer {
        private final StringBuilder builder = new StringBuilder();
        private final boolean thinking;
        private final boolean redacted;
        private String signature;
        private ContentBlock materialized;
        private boolean dirty;

        /** Initializes a buffer paired with its initial empty immutable block. */
        private TextBuffer(boolean thinking, String signature, boolean redacted, ContentBlock initial) {
            this.thinking = thinking;
            this.signature = signature;
            this.redacted = redacted;
            this.materialized = initial;
        }

        /** Appends a fragment in O(1) amortized time and marks the cached block stale. */
        private void append(String delta) {
            builder.append(delta);
            dirty = true;
        }

        /** Updates opaque replay signature and invalidates the cache only when it changes. */
        private void updateSignature(String newSignature) {
            if (!Objects.equals(signature, newSignature)) {
                signature = newSignature;
                dirty = true;
            }
        }

        /** Rebuilds the immutable block only when mutated since the previous materialization. */
        private ContentBlock materialize() {
            if (dirty) {
                String text = builder.toString();
                materialized = thinking
                        ? new ThinkingContent(text, signature, redacted)
                        : new TextContent(text, signature);
                dirty = false;
            }
            return materialized;
        }
    }
}
