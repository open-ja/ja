/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * Verifies transport-neutral negotiation, pagination, and failure boundaries.
 *
 * @author kongweiguang
 */
class McpProtocolOperationsTest {
    private final McpProtocolOperations operations =
            new McpProtocolOperations(new McpResponseDecoder(new JacksonJsonCodec()));

    /** Verifies every supported version is returned and published before the initialized notification. */
    @Test
    void initializeAcceptsSupportedVersionsAndPublishesNegotiatedVersionBeforeNotification() {
        for (String version : McpProtocolOperations.SUPPORTED_PROTOCOL_VERSIONS) {
            FakeExchange exchange = new FakeExchange(ignored -> result(JsonMaps.builder()
                    .put("protocolVersion", version)
                    .build()));
            List<String> events = exchange.events;

            String negotiated = operations.initialize(
                    exchange, selected -> events.add("version:" + selected), CancellationToken.none());

            assertEquals(version, negotiated);
            assertEquals(
                    List.of("request:initialize", "version:" + version,
                            "notify:notifications/initialized"),
                    events);
            assertEquals(
                    "2025-03-26",
                    JsonMaps.getString(exchange.requestParams.getFirst(), "protocolVersion"));
            assertEquals(
                    "Ja Agent MCP",
                    JsonMaps.getString(
                            JsonMaps.getObject(exchange.requestParams.getFirst(), "clientInfo"),
                            "name"));
        }
    }

    /** Verifies missing, blank, and unsupported versions fail before callback or notification. */
    @Test
    void initializeRejectsMissingBlankAndUnsupportedVersions() {
        for (String version : new String[] {null, "", "1999-01-01"}) {
            FakeExchange exchange = new FakeExchange(ignored -> result(
                    version == null
                            ? JsonMaps.empty()
                            : JsonMaps.builder().put("protocolVersion", version).build()));
            AtomicBoolean callbackCalled = new AtomicBoolean();

            JaException failure = assertThrows(
                    JaException.class,
                    () -> operations.initialize(
                            exchange,
                            ignored -> callbackCalled.set(true),
                            CancellationToken.none()));

            assertEquals(JaErrorCode.PROTOCOL_ERROR, failure.errorCode());
            assertFalse(callbackCalled.get());
            assertTrue(exchange.events.stream().noneMatch(event -> event.startsWith("notify:")));
        }
    }

    /** Verifies a repeated continuation cursor is rejected instead of looping forever. */
    @Test
    void paginateListDetectsRepeatedCursorCycle() {
        FakeExchange exchange = new FakeExchange(ignored -> result(JsonMaps.builder()
                .put("tools", List.of("tool"))
                .put("nextCursor", "repeat")
                .build()));

        JaException failure = assertThrows(
                JaException.class,
                () -> operations.paginateList(
                        exchange,
                        "tools/list",
                        "tools",
                        value -> (String) value,
                        CancellationToken.none()));

        assertEquals(JaErrorCode.PROTOCOL_ERROR, failure.errorCode());
        assertTrue(failure.getMessage().contains("repeated nextCursor"));
        assertEquals(2, exchange.requestParams.size());
    }

    /** Verifies unique cursors cannot bypass the maximum page bound. */
    @Test
    void paginateListEnforcesMaximumPageCount() {
        FakeExchange exchange = new FakeExchange(count -> result(JsonMaps.builder()
                .put("tools", List.of())
                .put("nextCursor", "cursor-" + count)
                .build()));

        JaException failure = assertThrows(
                JaException.class,
                () -> operations.paginateList(
                        exchange,
                        "tools/list",
                        "tools",
                        value -> value,
                        CancellationToken.none()));

        assertEquals(JaErrorCode.PROTOCOL_ERROR, failure.errorCode());
        assertTrue(failure.getMessage().contains("pagination safety limit"));
        assertEquals(McpProtocolOperations.MAX_LIST_PAGES, exchange.requestParams.size());
    }

    /** Verifies non-finite numeric arguments fail pre-send as NOT_SENT McpTransportException. */
    @Test
    void callToolWrapsNonFiniteArgumentValidationAsNotSent() {
        FakeExchange exchange = new FakeExchange(count -> result(Map.of()));
        McpTransportException failure = assertThrows(
                McpTransportException.class,
                () -> operations.callTool(
                        exchange, "srv", "calc", Map.of("x", Double.NaN), CancellationToken.none()));
        assertEquals(DispatchState.NOT_SENT, failure.dispatchState());
        assertEquals(JaErrorCode.INVALID_ARGUMENT, failure.errorCode());
        assertTrue(exchange.events.isEmpty());
    }

    /** Wraps a result object in the already-decoded envelope expected from an exchange. */
    private static Map<String, Object> result(Map<String, Object> result) {
        return JsonMaps.builder().put("result", result).build();
    }

    /** Records requests and returns deterministic response envelopes for protocol tests. */
    private static final class FakeExchange implements McpExchange {
        private final Function<Integer, Map<String, Object>> responder;
        private final List<String> events = new ArrayList<>();
        private final List<Map<String, Object>> requestParams = new ArrayList<>();

        /** Creates an exchange whose responder receives the one-based request sequence. */
        private FakeExchange(Function<Integer, Map<String, Object>> responder) {
            this.responder = responder;
        }

        /** Records a request and returns the next scripted result. */
        @Override
        public Map<String, Object> request(
                String method, Map<String, Object> params, CancellationToken cancellation) {
            events.add("request:" + method);
            requestParams.add(params);
            return responder.apply(requestParams.size());
        }

        /** Records a notification without producing a response. */
        @Override
        public void notify(
                String method, Map<String, Object> params, CancellationToken cancellation) {
            events.add("notify:" + method);
        }
    }
}
