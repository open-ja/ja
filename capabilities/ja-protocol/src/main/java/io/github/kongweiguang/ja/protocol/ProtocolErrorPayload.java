/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.agent.session.SessionBusyException;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;

/**
 * Protocol-neutral normalized error metadata shared by every {@link ProtocolAdapter}.
 *
 * <p>Centralizes {@link JaException} / {@link JaErrorCode} HTTP status mapping and credential
 * redaction via {@link SensitiveDataSanitizer} so every wire adapter produces consistent status
 * codes and never leaks secrets into client-visible error payloads.
 *
 * @author kongweiguang
 * @param httpStatus standard HTTP status code associated with the failure
 * @param errorType stable protocol error category (for example {@code "invalid_request_error"})
 * @param errorCode stable machine-readable error code (Ja 5-character code or fallback token)
 * @param message credential-redacted human-readable diagnostic message
 */
public record ProtocolErrorPayload(
        int httpStatus,
        String errorType,
        String errorCode,
        String message) {

    /** Validates HTTP status bounds and normalizes optional labels with secret redaction. */
    public ProtocolErrorPayload {
        if (httpStatus < 100 || httpStatus > 599) {
            throw JaException.invalidArgument(
                    "httpStatus must be between 100 and 599: " + httpStatus);
        }
        errorType = errorType == null || errorType.isBlank() ? "api_error" : errorType;
        errorCode = errorCode == null || errorCode.isBlank() ? "internal_error" : errorCode;
        message = message == null ? "" : SensitiveDataSanitizer.sanitize(message);
    }

    /**
     * Normalizes any {@link Throwable} into a redacted {@link ProtocolErrorPayload}.
     *
     * <p>Specific session exceptions ({@link SessionNotFoundException},
     * {@link SessionConflictException}, {@link SessionBusyException}) are checked before generic
     * {@link JaErrorCode} switching because they refine {@link JaErrorCode#CLIENT_ERROR} into
     * 404/409 semantics.
     *
     * @param error failure to normalize, possibly {@code null}
     * @return redacted error payload with deterministic HTTP status, type, and code
     */
    public static ProtocolErrorPayload from(Throwable error) {
        if (error == null) {
            return new ProtocolErrorPayload(500, "api_error", "internal_error", "Unknown error");
        }
        String rawMessage = error.getMessage();
        String safeMessage = rawMessage == null || rawMessage.isBlank()
                ? error.getClass().getSimpleName()
                : SensitiveDataSanitizer.sanitize(rawMessage);

        if (error instanceof SessionNotFoundException notFound) {
            return new ProtocolErrorPayload(404, "not_found_error", notFound.code(), safeMessage);
        }
        if (error instanceof SessionConflictException conflict) {
            return new ProtocolErrorPayload(409, "conflict_error", conflict.code(), safeMessage);
        }
        if (error instanceof SessionBusyException busy) {
            return new ProtocolErrorPayload(409, "conflict_error", busy.code(), safeMessage);
        }
        if (error instanceof JaException ja) {
            return fromJaException(ja, safeMessage);
        }
        if (error instanceof IllegalArgumentException) {
            return new ProtocolErrorPayload(
                    400, "invalid_request_error", "invalid_argument", safeMessage);
        }
        return new ProtocolErrorPayload(500, "api_error", "internal_error", safeMessage);
    }

    /** Maps a {@link JaException} to its canonical HTTP status and protocol error category. */
    private static ProtocolErrorPayload fromJaException(JaException ja, String safeMessage) {
        JaErrorCode category = ja.errorCode();
        String code = ja.code();
        return switch (category) {
            case INVALID_ARGUMENT,
                    DIAGNOSTIC_INVALID,
                    INVALID_ATTACHMENT,
                    UNSUPPORTED_RESPONSE_FORMAT,
                    CONTEXT_LENGTH_EXCEEDED,
                    CONTEXT_BUDGET_EXCEEDED ->
                    new ProtocolErrorPayload(400, "invalid_request_error", code, safeMessage);
            case CLIENT_ERROR -> {
                Integer upstream = ja.httpStatus();
                int status = upstream != null && upstream >= 400 && upstream < 500
                        ? upstream
                        : 400;
                yield new ProtocolErrorPayload(status, "invalid_request_error", code, safeMessage);
            }
            case UNAUTHORIZED ->
                    new ProtocolErrorPayload(401, "authentication_error", code, safeMessage);
            case EXECUTION_REJECTED ->
                    new ProtocolErrorPayload(403, "permission_error", code, safeMessage);
            case SUSPENSION_CONFLICT, RUN_OUTCOME_UNKNOWN, RUN_ADMISSION_OUTCOME_UNKNOWN ->
                    new ProtocolErrorPayload(409, "conflict_error", code, safeMessage);
            case SUSPENSION_EXPIRED ->
                    new ProtocolErrorPayload(410, "conflict_error", code, safeMessage);
            case REQUEST_TOO_LARGE, ATTACHMENT_TOO_LARGE ->
                    new ProtocolErrorPayload(413, "invalid_request_error", code, safeMessage);
            case UNSUPPORTED_MEDIA ->
                    new ProtocolErrorPayload(415, "invalid_request_error", code, safeMessage);
            case OUTPUT_VALIDATION_FAILED ->
                    new ProtocolErrorPayload(422, "invalid_request_error", code, safeMessage);
            case RATE_LIMITED, BUDGET_EXCEEDED ->
                    new ProtocolErrorPayload(429, "rate_limit_error", code, safeMessage);
            case PROVIDER_ERROR, PROTOCOL_ERROR ->
                    new ProtocolErrorPayload(502, "upstream_error", code, safeMessage);
            case NETWORK_TIMEOUT, TOOL_TIMEOUT ->
                    new ProtocolErrorPayload(504, "timeout_error", code, safeMessage);
            case INTERNAL_ERROR, CANCELLED, SLOW_SUBSCRIBER, PROVIDER_NOT_FOUND, LOOP_DETECTED ->
                    new ProtocolErrorPayload(500, "api_error", code, safeMessage);
            default -> new ProtocolErrorPayload(500, "api_error", code, safeMessage);
        };
    }
}
