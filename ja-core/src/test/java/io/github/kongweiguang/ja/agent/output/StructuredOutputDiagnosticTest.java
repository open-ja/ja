/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Verifies bounded correction diagnostics, secret redaction, and native-fallback eligibility.
 *
 * @author kongweiguang
 */
class StructuredOutputDiagnosticTest {
    private final JacksonStructuredOutputDecoder decoder = new JacksonStructuredOutputDecoder();
    private final StructuredOutputCoordinator coordinator = new StructuredOutputCoordinator();
    private final OutputContract<Map<String, Object>> schemaContract =
            OutputContracts.json("report", strictSchema());

    /** Verifies correction payload shape and the eight-violation cap. */
    @Test
    void formatsCorrectionPromptWithCappedViolations() {
        List<OutputViolation> violations = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            violations.add(new OutputViolation(
                    "/p" + index, "required", "Required property is missing."));
        }

        String prompt = StructuredOutputDiagnostics.formatCorrectionPrompt(violations);
        Map<String, Object> parsed = decoder.parseStrictObject(prompt);
        assertEquals("OUTPUT_SCHEMA_VIOLATION", JsonMaps.getString(parsed, "error"));
        List<Object> entries = JsonMaps.getList(parsed, "violations");
        assertEquals(8, entries.size());
        @SuppressWarnings("unchecked")
        Map<String, Object> first = (Map<String, Object>) entries.get(0);
        assertEquals("/p0", JsonMaps.getString(first, "path"));
        assertEquals("required", JsonMaps.getString(first, "code"));
        assertEquals("Required property is missing.", JsonMaps.getString(first, "message"));
        @SuppressWarnings("unchecked")
        Map<String, Object> last = (Map<String, Object>) entries.get(7);
        assertEquals("/p7", JsonMaps.getString(last, "path"));

        assertEquals(prompt, coordinator.formatCorrectionPrompt(violations));
        Map<String, Object> emptyPrompt = decoder.parseStrictObject(
                StructuredOutputDiagnostics.formatCorrectionPrompt(null));
        assertEquals(0, JsonMaps.getList(emptyPrompt, "violations").size());
        assertEquals("OUTPUT_SCHEMA_VIOLATION", JsonMaps.getString(emptyPrompt, "error"));
    }

    /** Verifies secrets are redacted before truncation and every diagnostic message stays bounded. */
    @Test
    void sanitizeViolationsRedactsSecretsAndBoundsMessages() {
        String longMessage = "x".repeat(1000);
        List<OutputViolation> violations = List.of(
                new OutputViolation(
                        "/headers", "pattern", "Authorization: Bearer sk-live-secret-1234567890"),
                new OutputViolation(
                        "/config", "pattern", "api_key=\"sk-proj-abcdef123456\""),
                new OutputViolation("/password", "pattern", "password=hunter2"),
                new OutputViolation("/long", "pattern", longMessage));

        List<OutputViolation> sanitized =
                StructuredOutputDiagnostics.sanitizeViolations(violations);
        assertEquals(4, sanitized.size());
        for (OutputViolation violation : sanitized) {
            assertTrue(violation.message().length() <= 256);
            assertFalse(violation.message().contains("sk-live-secret"));
            assertFalse(violation.message().contains("sk-proj-abcdef"));
            assertFalse(violation.message().contains("hunter2"));
        }
        assertTrue(sanitized.get(0).message().contains("[redacted]"));
        assertTrue(sanitized.get(1).message().contains("[redacted]"));
        assertTrue(sanitized.get(2).message().contains("[redacted]"));
        assertTrue(sanitized.get(3).message().endsWith("..."));

        String prompt = StructuredOutputDiagnostics.formatCorrectionPrompt(violations);
        assertFalse(prompt.contains("sk-live-secret-1234567890"));
        assertFalse(prompt.contains("sk-proj-abcdef123456"));
        assertFalse(prompt.contains("hunter2"));
        assertFalse(prompt.contains("x".repeat(300)));
        assertTrue(prompt.length() < 2500);

        Map<String, Object> parsed = decoder.parseStrictObject(prompt);
        List<Object> entries = JsonMaps.getList(parsed, "violations");
        for (int index = 0; index < entries.size(); index++) {
            @SuppressWarnings("unchecked")
            Map<String, Object> entry = (Map<String, Object>) entries.get(index);
            assertTrue(JsonMaps.getString(entry, "message").length() <= 256);
        }
    }

    /** Verifies validator diagnostics never echo candidate values or stack traces into correction prompts. */
    @Test
    void validatorViolationsNeverLeakRawCandidateValues() {
        StructuredOutputValidator validator = new StructuredOutputValidator();
        String raw = "{\"title\":\"MODEL_SECRET_VALUE\",\"count\":\"not-an-int-SECRET\","
                + "\"extra\":\"sk-live-extra-secret\"}";

        ValidationOutcome<Map<String, Object>> outcome = validator.validate(schemaContract, raw);
        String prompt = StructuredOutputDiagnostics.formatCorrectionPrompt(
                invalidOutcome(outcome).violations());

        assertFalse(prompt.contains("MODEL_SECRET_VALUE"));
        assertFalse(prompt.contains("not-an-int-SECRET"));
        assertFalse(prompt.contains("sk-live-extra-secret"));
        assertFalse(prompt.contains("Exception"));
        assertFalse(prompt.contains("\tat "));
        assertTrue(prompt.contains("OUTPUT_SCHEMA_VIOLATION"));
        assertTrue(prompt.contains("additional_properties"));
        assertTrue(prompt.contains("type"));
    }

    /** Verifies the fallback eligibility matrix over error codes, explicit modes, and tool capability. */
    @Test
    void fallbackEligibilityMatrixCoversErrorCodesAndCapabilities() {
        ModelCapabilities withTools = ModelCapabilities.builderDefaults();
        ModelCapabilities withoutTools = ModelCapabilities.textOnly();
        OutputContract<Map<String, Object>> auto = schemaContract;
        OutputContract<Map<String, Object>> nativeOnly =
                schemaContract.withStrategy(OutputStrategyMode.NATIVE_JSON_SCHEMA);
        OutputContract<Map<String, Object>> toolOnly =
                schemaContract.withStrategy(OutputStrategyMode.TOOL_FALLBACK);

        JaException unsupportedFormat = JaException.unsupportedResponseFormat(
                "provider rejected response_format json_schema");
        assertTrue(coordinator.canFallbackFromNative(auto, withTools, unsupportedFormat));
        assertEquals(
                JaErrorCode.UNSUPPORTED_RESPONSE_FORMAT, unsupportedFormat.errorCode());

        // Generic client/protocol errors carry no affirmative evidence of format rejection and
        // must never trigger fallback, along with auth, rate-limit, network, and attachment errors.
        List<JaException> nonFallback = List.of(
                JaException.clientError("generic HTTP 400", 400),
                JaException.protocolError("malformed upstream payload"),
                JaException.unauthorized("bad key"),
                JaException.rateLimited("slow down", 429, Duration.ofSeconds(1)),
                JaException.networkTimeout("timed out", new RuntimeException("socket")),
                JaException.cancelled("cancelled"),
                JaException.runOutcomeUnknown("outcome unknown"),
                JaException.invalidAttachment("bad attachment"),
                JaException.unsupportedMedia("bad media"),
                JaException.outputValidationFailed("invalid output"),
                JaException.invalidArgument("bad argument"),
                JaException.providerError("refused", false, 400, null));
        for (JaException error : nonFallback) {
            assertFalse(
                    coordinator.canFallbackFromNative(auto, withTools, error),
                    "must not fall back for " + error.errorCode());
        }

        assertFalse(coordinator.canFallbackFromNative(auto, withoutTools, unsupportedFormat));
        assertFalse(coordinator.canFallbackFromNative(nativeOnly, withTools, unsupportedFormat));
        assertFalse(coordinator.canFallbackFromNative(toolOnly, withTools, unsupportedFormat));
        assertFalse(coordinator.canFallbackFromNative(null, withTools, unsupportedFormat));
        assertFalse(coordinator.canFallbackFromNative(auto, null, unsupportedFormat));
        assertFalse(coordinator.canFallbackFromNative(auto, withTools, null));
    }

    /** Casts an outcome to its generic invalid branch after asserting the branch at runtime. */
    @SuppressWarnings("unchecked")
    private static <T> ValidationOutcome.Invalid<T> invalidOutcome(ValidationOutcome<T> outcome) {
        return (ValidationOutcome.Invalid<T>) assertInstanceOf(
                ValidationOutcome.Invalid.class, outcome);
    }

    /** Returns a closed object schema used for diagnostics tests. */
    private static Map<String, Object> strictSchema() {
        return JsonMaps.builder()
                .put("type", "object")
                .put("properties", JsonMaps.builder()
                        .put("title", JsonMaps.of("type", "string"))
                        .put("count", JsonMaps.of("type", "integer"))
                        .build())
                .put("required", List.of("title", "count"))
                .put("additionalProperties", false)
                .build();
    }
}
