/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.provider;

import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.CODEC;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.CREDENTIALS;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.completions;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.sse;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.takeRequest;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.List;
import java.util.Map;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ResponseFormat;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.support.ProviderTestSupport.Collector;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies OpenAI chat-completions native JSON Schema wire encoding and capability preflight.
 *
 * @author kongweiguang
 */
class OpenAiCompletionsStructuredOutputTest {
    private MockWebServer server;
    private OkHttpTransport transport;
    private OpenAiCompletionsProvider provider;

    /** Starts an isolated local server and provider for each test. */
    @BeforeEach
    void setUp() throws Exception {
        server = new MockWebServer();
        server.start();
        transport = new OkHttpTransport();
        provider = new OpenAiCompletionsProvider(transport, CODEC, CREDENTIALS, RetryPolicy.none());
    }

    /** Releases client and server resources after each test. */
    @AfterEach
    void tearDown() throws Exception {
        transport.close();
        server.shutdown();
    }

    /** Verifies response_format json_schema is sent exactly when native capability is available. */
    @Test
    void sendsNativeJsonSchemaResponseFormat() throws Exception {
        server.enqueue(new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/event-stream")
                .setBody(sse("{\"choices\":[{\"delta\":{\"content\":\"{\\\"title\\\":\\\"ok\\\"}\"},"
                        + "\"finish_reason\":\"stop\"}]}") + "data: [DONE]\n\n"));
        Map<String, Object> schema = objectSchema();
        CompletionRequest request = CompletionRequest.builder()
                .model(completions(server).withCapabilities(ModelCapabilities.openAiOfficialDefaults()))
                .addMessage(UserMessage.text("Generate a report"))
                .responseFormat(new ResponseFormat("incident_report_v1", schema, true))
                .build();
        EventStream<AssistantMessageEvent, AssistantMessage> stream =
                provider.stream(request, CancellationToken.none());
        Collector collector = new Collector().attach(stream);

        AssistantMessage message = stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS);
        collector.awaitTerminal();

        assertEquals("{\"title\":\"ok\"}", message.text());
        RecordedRequest recorded = takeRequest(server);
        Map<String, Object> body = CODEC.parseObject(recorded.getBody().readUtf8());
        Map<String, Object> responseFormat = JsonMaps.getObject(body, "response_format");
        assertEquals("json_schema", JsonMaps.getString(responseFormat, "type"));
        Map<String, Object> jsonSchema = JsonMaps.getObject(responseFormat, "json_schema");
        assertEquals("incident_report_v1", JsonMaps.getString(jsonSchema, "name"));
        assertEquals(true, JsonMaps.getBoolean(jsonSchema, "strict"));
        assertEquals(schema, JsonMaps.getObject(jsonSchema, "schema"));
        assertNull(body.get("tool_choice"));
        assertNull(body.get("response_format_extra"));
        collector.close();
    }

    /** Verifies a model without native JSON Schema support fails before any HTTP request. */
    @Test
    void rejectsNativeJsonSchemaWhenEffectiveCapabilitiesDoNotSupportIt() throws Exception {
        EventStream<AssistantMessageEvent, AssistantMessage> stream = provider.stream(
                CompletionRequest.builder()
                        .model(completions(server))
                        .addMessage(UserMessage.text("Generate a report"))
                        .responseFormat(new ResponseFormat("incident_report_v1", objectSchema(), true))
                        .build(),
                CancellationToken.none());
        Collector collector = new Collector().attach(stream);

        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS));
        collector.awaitTerminal();

        JaException error = (JaException) failure.getCause();
        assertEquals(JaErrorCode.INVALID_ARGUMENT, error.errorCode());
        assertFalse(error.getMessage().contains("base64"));
        assertEquals(0, server.getRequestCount());
        collector.close();
    }

    /** Provides a representative strict object schema for structured-output request tests. */
    private static Map<String, Object> objectSchema() {
        return JsonMaps.of(
                "type", "object",
                "properties", JsonMaps.of("title", JsonMaps.of("type", "string")),
                "required", List.of("title"),
                "additionalProperties", false);
    }
}
