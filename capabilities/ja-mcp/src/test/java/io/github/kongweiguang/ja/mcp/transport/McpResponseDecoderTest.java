/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.spi.HttpResponseSpec;
import io.github.kongweiguang.ja.mcp.McpCallResult;
import io.github.kongweiguang.ja.mcp.McpToolAnnotations;
import io.github.kongweiguang.ja.mcp.McpToolDescriptor;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Verifies MCP results expose bounded metadata instead of raw Base64 response bodies.
 *
 * @author kongweiguang
 */
class McpResponseDecoderTest {
    private final JacksonJsonCodec codec = new JacksonJsonCodec();

    /** Projects text and image content into metadata without retaining the Base64 image body. */
    @Test
    void callResultDetailsAreBoundedMetadataWithoutBinaryContent() {
        String imageBase64 = Base64.getEncoder().encodeToString(
                "dummy-image-payload-for-metadata-projection".repeat(64).getBytes(StandardCharsets.UTF_8));
        Map<String, Object> result = codec.parseObject(
                "{\"content\":[{\"type\":\"text\",\"text\":\"captured\"},"
                        + "{\"type\":\"image\",\"data\":\"" + imageBase64 + "\","
                        + "\"mimeType\":\"image/png\"}],\"isError\":false,"
                        + "\"structuredContent\":{\"blob\":\"raw-inline-secret\"}}");

        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        McpCallResult decoded = decoder.callResult(result, "server-1", "capture");

        assertFalse(decoded.isError());
        assertEquals(2, decoded.content().size());
        @SuppressWarnings("unchecked")
        Map<String, Object> details = assertInstanceOf(Map.class, decoded.rawPayload());
        assertEquals("server-1", JsonMaps.getString(details, "mcpServerId"));
        assertEquals("capture", JsonMaps.getString(details, "mcpToolName"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(details, "isError"));
        assertEquals(Integer.valueOf(2), JsonMaps.getInt(details, "contentCount"));
        assertEquals(Integer.valueOf(1), JsonMaps.getInt(details, "attachmentCount"));
        List<Object> contentTypes = JsonMaps.getList(details, "contentTypes");
        List<String> types = contentTypes.stream()
                .map(String.class::cast)
                .collect(Collectors.toList());
        assertTrue(types.contains("text"));
        assertTrue(types.contains("image"));
        String serialized = codec.toJson(details);
        assertFalse(serialized.contains(imageBase64));
        assertFalse(serialized.contains("raw-inline-secret"));
    }

    /** Verifies strict envelope validation and exact correlation at the shared stdio boundary. */
    @Test
    void decodeEnvelopeValidatesVersionIdsAndResultErrorExclusion() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        Map<String, Object> valid = codec.parseObject(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ok\":true}}");
        assertSame(valid, decoder.decodeEnvelope(valid, 1L));
        Map<String, Object> decimalId = codec.parseObject(
                "{\"jsonrpc\":\"2.0\",\"id\":1.0,\"result\":{\"ok\":true}}");
        assertSame(decimalId, decoder.decodeEnvelope(decimalId, 1L));
        assertEquals(JsonMaps.canonicalObject(valid), JsonMaps.canonicalObject(decimalId));

        assertThrows(McpTransportException.class, () -> decoder.decodeEnvelope(null, 1L));
        assertThrows(McpTransportException.class,
                () -> decoder.decodeEnvelope(codec.parseObject(
                        "{\"jsonrpc\":\"1.0\",\"id\":1,\"result\":{}}"), 1L));
        assertThrows(McpTransportException.class,
                () -> decoder.decodeEnvelope(codec.parseObject(
                        "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}"), 1L));
        assertThrows(McpTransportException.class,
                () -> decoder.decodeEnvelope(codec.parseObject(
                        "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{},\"error\":{\"code\":-32600,\"message\":\"bad\"}}"),
                        1L));
        assertThrows(McpTransportException.class,
                () -> decoder.decodeEnvelope(codec.parseObject(
                        "{\"jsonrpc\":\"2.0\",\"id\":1}"), 1L));

        for (String id : List.of("01", "+1", " 1 ")) {
            Map<String, Object> padded = codec.parseObject(
                    "{\"jsonrpc\":\"2.0\",\"id\":\"" + id + "\",\"result\":{}}");
            assertThrows(McpTransportException.class, () -> decoder.decodeEnvelope(padded, 1L));
        }
        Map<String, Object> negativeZero = codec.parseObject(
                "{\"jsonrpc\":\"2.0\",\"id\":\"-0\",\"result\":{}}");
        assertThrows(McpTransportException.class, () -> decoder.decodeEnvelope(negativeZero, 0L));
    }

    /** Verifies malformed error objects stay ambiguous post-send decode failures. */
    @Test
    void decodeEnvelopeRejectsMalformedErrorObjects() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        for (String error : List.of(
                "null",
                "{}",
                "{\"code\":1.5,\"message\":\"bad\"}",
                "{\"code\":-32600}",
                "{\"code\":\"-32600\",\"message\":\"bad\"}")) {
            Map<String, Object> envelope = codec.parseObject(
                    "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":" + error + "}");
            McpTransportException failure = assertThrows(
                    McpTransportException.class, () -> decoder.decodeEnvelope(envelope, 1L));
            assertEquals(DispatchState.MAY_HAVE_BEEN_SENT, failure.dispatchState());
            assertFalse(failure.definitiveRejection());
            assertEquals(JaErrorCode.PROTOCOL_ERROR, failure.errorCode());
        }
    }

    /** Verifies protocol rejections are definitive while internal/server/unknown codes are ambiguous. */
    @Test
    void jsonRpcErrorClassificationDistinguishesRejectionFromUnknownOutcome() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        for (int code : new int[] {-32700, -32600, -32601, -32602}) {
            McpTransportException failure = decodeError(decoder, code);
            assertEquals(DispatchState.RESPONSE_RECEIVED, failure.dispatchState());
            assertTrue(failure.definitiveRejection(), "Error code " + code);
            assertEquals(JaErrorCode.PROTOCOL_ERROR, failure.errorCode());
        }
        for (int code : new int[] {-32603, -32000, -32099, -12345}) {
            McpTransportException failure = decodeError(decoder, code);
            assertEquals(DispatchState.RESPONSE_RECEIVED, failure.dispatchState());
            assertFalse(failure.definitiveRejection(), "Error code " + code);
            assertEquals(JaErrorCode.PROTOCOL_ERROR, failure.errorCode());
        }
    }

    /** Verifies HTTP retains its null-id parse-error exception without weakening strict stdio decoding. */
    @Test
    void httpNullIdParseErrorIsAcceptedOnlyByStreamSelection() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        String body = "{\"jsonrpc\":\"2.0\",\"id\":null,"
                + "\"error\":{\"code\":-32700,\"message\":\"parse failure\"}}";
        HttpResponseSpec response = new HttpResponseSpec(
                200, Map.of("Content-Type", "application/json"), body);
        McpTransportException httpFailure = assertThrows(
                McpTransportException.class, () -> decoder.decode(response, 99L));
        assertEquals(DispatchState.RESPONSE_RECEIVED, httpFailure.dispatchState());
        assertTrue(httpFailure.definitiveRejection());

        McpTransportException stdioFailure = assertThrows(
                McpTransportException.class,
                () -> decoder.decodeEnvelope(codec.parseObject(body), 99L));
        assertEquals(DispatchState.MAY_HAVE_BEEN_SENT, stdioFailure.dispatchState());
    }

    /** Verifies error messages and data are sanitized before becoming diagnostics. */
    @Test
    void jsonRpcErrorDiagnosticsAreSanitized() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        Map<String, Object> envelope = codec.parseObject(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32603,"
                        + "\"message\":\"upstream denied Bearer secret-xyz sk-live-secret123\","
                        + "\"data\":{\"authorization\":\"Bearer secret-xyz\"}}}");
        McpTransportException failure = assertThrows(
                McpTransportException.class, () -> decoder.decodeEnvelope(envelope, 1L));
        assertTrue(failure.getMessage().contains("[redacted]"));
        assertFalse(failure.getMessage().contains("sk-live-secret123"));
        assertFalse(failure.getMessage().contains("Bearer secret-xyz"));
    }

    /** Verifies {@code tools/list} decoding preserves full, partial, and absent tool annotations. */
    @Test
    void toolDescriptorDecodesFullPartialAndAbsentAnnotations() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        String body = "{\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"tools\":["
                + "{\"name\":\"get_order\",\"description\":\"Fetch order\","
                + "\"inputSchema\":{\"type\":\"object\"},"
                + "\"annotations\":{\"title\":\"  Get Order \",\"readOnlyHint\":true,"
                + "\"destructiveHint\":false,\"idempotentHint\":true,\"openWorldHint\":false,"
                + "\"vendorExtension\":{\"ignored\":123}}},"
                + "{\"name\":\"delete_order\",\"description\":\"Delete order\","
                + "\"inputSchema\":{\"type\":\"object\"},"
                + "\"annotations\":{\"destructiveHint\":true,\"title\":\"   \"}},"
                + "{\"name\":\"ping\",\"description\":\"Ping\","
                + "\"inputSchema\":{\"type\":\"object\"}},"
                + "{\"name\":\"noop\",\"description\":\"Noop\","
                + "\"inputSchema\":{\"type\":\"object\"},\"annotations\":null},"
                + "{\"name\":\"blank_ann\",\"description\":\"Blank annotations\","
                + "\"inputSchema\":{\"type\":\"object\"},"
                + "\"annotations\":{\"title\":\"  \",\"unknownKey\":\"ignored\"}}"
                + "]}}";
        HttpResponseSpec response = new HttpResponseSpec(
                200, Map.of("Content-Type", "application/json"), body);

        Map<String, Object> envelope = decoder.decode(response, 7L);
        Map<String, Object> result = decoder.resultObject(envelope, "tools/list");
        List<Object> tools = JsonMaps.getList(result, "tools");
        assertEquals(5, tools.size());

        McpToolDescriptor full = decoder.toolDescriptor(tools.get(0));
        assertEquals("get_order", full.name());
        assertEquals(
                new McpToolAnnotations(
                        "Get Order", Boolean.TRUE, Boolean.FALSE, Boolean.TRUE, Boolean.FALSE),
                full.annotations());

        McpToolDescriptor partial = decoder.toolDescriptor(tools.get(1));
        assertNull(partial.annotations().title());
        assertNull(partial.annotations().readOnlyHint());
        assertEquals(Boolean.TRUE, partial.annotations().destructiveHint());
        assertNull(partial.annotations().idempotentHint());
        assertNull(partial.annotations().openWorldHint());

        McpToolDescriptor absent = decoder.toolDescriptor(tools.get(2));
        assertSame(McpToolAnnotations.empty(), absent.annotations());

        McpToolDescriptor explicitNull = decoder.toolDescriptor(tools.get(3));
        assertSame(McpToolAnnotations.empty(), explicitNull.annotations());

        McpToolDescriptor blankAnnotations = decoder.toolDescriptor(tools.get(4));
        assertSame(McpToolAnnotations.empty(), blankAnnotations.annotations());
    }

    /** Verifies malformed or wrong-typed tool annotations fail cleanly as protocol errors. */
    @Test
    void toolDescriptorRejectsMalformedAnnotations() {
        McpResponseDecoder decoder = new McpResponseDecoder(codec);
        for (String annotationsJson : List.of(
                "[]",
                "\"readOnly\"",
                "123",
                "{\"title\":42}",
                "{\"readOnlyHint\":\"true\"}",
                "{\"destructiveHint\":1}",
                "{\"idempotentHint\":{}}",
                "{\"openWorldHint\":[]}")) {
            Map<String, Object> tool = codec.parseObject(
                    "{\"name\":\"bad\",\"inputSchema\":{\"type\":\"object\"},"
                            + "\"annotations\":" + annotationsJson + "}");
            JaException error = assertThrows(JaException.class, () -> decoder.toolDescriptor(tool));
            assertEquals(JaErrorCode.PROTOCOL_ERROR, error.errorCode());
        }
    }

    /** Decodes one numbered error envelope for classification assertions. */
    private McpTransportException decodeError(McpResponseDecoder decoder, int code) {
        Map<String, Object> envelope = codec.parseObject(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":"
                        + code + ",\"message\":\"failure\"}}");
        return assertThrows(McpTransportException.class, () -> decoder.decodeEnvelope(envelope, 1L));
    }
}
