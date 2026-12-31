/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.suspension;

import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Suspension payload delegating a validated tool call to an external client or remote executor.
 *
 * <p>Carries the frozen {@code executionKey} and validated {@code arguments} so clients can
 * execute idempotently and return the outcome via {@link ExternalCallAnswer}.
 *
 * @author kongweiguang
 * @param toolCallId provider tool-call identity
 * @param toolName declared external tool name
 * @param arguments validated immutable argument object
 * @param targetHint optional routing hint normalized to an empty string when absent or blank
 * @param executionKey deterministic idempotency key bound to the owning {@code ToolIntent}
 * @param expiresAt optional expiry deadline for external execution
 */
public record ExternalCallRequest(
        String toolCallId,
        String toolName,
        Map<String, Object> arguments,
        String targetHint,
        String executionKey,
        Instant expiresAt) implements SuspensionRequest {
    /** Validates required identities, non-null arguments, and normalizes optional routing hint. */
    public ExternalCallRequest {
        toolCallId = SuspensionValidation.requireToolField(toolCallId, "toolCallId");
        toolName = SuspensionValidation.requireToolField(toolName, "toolName");
        arguments = JsonMaps.copyObject(Objects.requireNonNull(arguments, "arguments"));
        targetHint = SuspensionValidation.normalizeOptionalText(
                targetHint, "targetHint", SuspensionValidation.MAX_TOOL_FIELD_LENGTH);
        executionKey = SuspensionValidation.requireId(executionKey, "executionKey");
    }

    /** Returns {@link SuspensionKind#EXTERNAL_CALL}. */
    @Override
    public SuspensionKind kind() {
        return SuspensionKind.EXTERNAL_CALL;
    }
}
