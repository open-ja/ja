/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.CODEC;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.CREDENTIALS;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.anthropic;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.completions;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.responses;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.sse;
import static io.github.kongweiguang.ja.ai.support.ProviderTestSupport.takeRequest;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.provider.AnthropicMessagesProvider;
import io.github.kongweiguang.ja.ai.provider.OpenAiCompletionsProvider;
import io.github.kongweiguang.ja.ai.provider.OpenAiResponsesProvider;
import io.github.kongweiguang.ja.ai.provider.ProviderRequestSupport;
import io.github.kongweiguang.ja.ai.provider.google.GoogleGeminiProvider;
import io.github.kongweiguang.ja.ai.spi.ModelProvider;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.EventStream;
import io.github.kongweiguang.ja.ai.support.ProviderTestSupport.Collector;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Contract tests for URL-referenced {@link ImageContent}, SSRF validation in
 * {@link ImageUrlValidator}, {@link AttachmentPolicy} accounting, and provider wire mappings.
 *
 * @author kongweiguang
 */
class ImageContentUrlTest {
    private static final String VALID_URL = "https://cdn.example.com/images/cat.png";
    private static final String PRESIGNED_URL =
            "https://cdn.example.com/images/cat.png?X-Amz-Signature=super-secret-token#frag";
    private static final String IMAGE_BASE64 =
            Base64.getEncoder().encodeToString(MediaTestFixtures.png(2, 2));

    private MockWebServer server;
    private OkHttpTransport transport;

    /** Starts an isolated local HTTP server for provider wire-format assertions. */
    @BeforeEach
    void setUp() throws Exception {
        server = new MockWebServer();
        server.start();
        transport = new OkHttpTransport();
    }

    /** Releases transport and local server resources after each test. */
    @AfterEach
    void tearDown() throws Exception {
        transport.close();
        server.shutdown();
    }

    /** Verifies valid HTTP/HTTPS URL images with and without MIME hints preserve URL semantics. */
    @Test
    void acceptsValidHttpAndHttpsUrlsWithOptionalMime() {
        ImageContent untyped = ImageContent.url("  " + VALID_URL + "  ");
        assertEquals(VALID_URL, untyped.url());
        assertNull(untyped.base64Data());
        assertNull(untyped.mimeType());
        assertTrue(untyped.isUrl());
        assertFalse(untyped.isInline());
        assertEquals(MediaModality.IMAGE, untyped.modality());

        ImageContent typed = ImageContent.url("http://images.example.org/photo.jpg", "IMAGE/JPEG");
        assertEquals("http://images.example.org/photo.jpg", typed.url());
        assertEquals("image/jpeg", typed.mimeType());
        assertTrue(typed.isUrl());
        assertFalse(typed.isInline());

        ImageContent inline = ImageContent.base64(IMAGE_BASE64, "image/png");
        assertTrue(inline.isInline());
        assertFalse(inline.isUrl());
        assertNull(inline.url());
    }

    /** Verifies null/blank URLs, dual sources, and non-image MIME hints fail eagerly. */
    @Test
    void rejectsNullBlankDualSourceAndNonImageMime() {
        JaException nullUrl = assertThrows(JaException.class, () -> ImageContent.url(null));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, nullUrl.errorCode());
        JaException blankUrl = assertThrows(JaException.class, () -> ImageContent.url("   "));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, blankUrl.errorCode());

        assertThrows(
                IllegalArgumentException.class,
                () -> new ImageContent(IMAGE_BASE64, "image/png", VALID_URL));

        JaException badMime = assertThrows(
                JaException.class, () -> ImageContent.url(VALID_URL, "application/pdf"));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, badMime.errorCode());

        // Preserves legacy 2-arg inline NPE contract.
        assertThrows(NullPointerException.class, () -> new ImageContent(null, "image/png"));
        assertThrows(NullPointerException.class, () -> new ImageContent(IMAGE_BASE64, null));
    }

    /** Verifies SSRF-dangerous schemes, userinfo, hosts, IPv4/IPv6 ranges, and shorthand IPs fail. */
    @ParameterizedTest
    @ValueSource(strings = {
        "file:///etc/passwd",
        "data:image/png;base64,iVBORw0KGgo=",
        "ftp://cdn.example.com/a.png",
        "javascript:alert(1)",
        "https://user:pass@cdn.example.com/a.png",
        "https://localhost/a.png",
        "https://LOCALHOST:8080/a.png",
        "https://api.localhost/a.png",
        "https://sub.localhost./a.png",
        "https://.example.com/a.png",
        "https://a..b.example.com/a.png",
        "http://127.0.0.1/a.png",
        "http://10.0.0.1/a.png",
        "http://172.16.0.1/a.png",
        "http://192.0.0.1/a.png",
        "http://192.0.2.1/a.png",
        "http://192.168.1.1/a.png",
        "http://198.18.0.1/a.png",
        "http://198.51.100.1/a.png",
        "http://203.0.113.1/a.png",
        "http://169.254.169.254/latest/meta-data/",
        "http://100.64.0.1/a.png",
        "http://0.0.0.0/a.png",
        "http://224.0.0.1/a.png",
        "http://240.0.0.1/a.png",
        "http://[::]/a.png",
        "http://[::1]/a.png",
        "http://[::127.0.0.1]/a.png",
        "http://[::7f00:1]/a.png",
        "http://[::169.254.169.254]/a.png",
        "http://[::10.0.0.1]/a.png",
        "http://[64:ff9b::127.0.0.1]/a.png",
        "http://[64:ff9b::169.254.169.254]/a.png",
        "http://[64:ff9b:1::10.0.0.1]/a.png",
        "http://[::ffff:0:127.0.0.1]/a.png",
        "http://[2002:7f00:0001::]/a.png",
        "http://[2001:0::]/a.png",
        "http://[fec0::1]/a.png",
        "http://[100::1]/a.png",
        "http://[2001:db8::1]/a.png",
        "http://[2001:2::1]/a.png",
        "http://[fe80::1]/a.png",
        "http://[fe80::1%25eth0]/a.png",
        "http://[fc00::1]/a.png",
        "http://[ff02::1]/a.png",
        "http://[::ffff:127.0.0.1]/a.png",
        "http://[::ffff:7f00:1]/a.png",
        "https://cdn.example.com:0/a.png",
        "https://cdn.example.com:99999/a.png",
        "http://2130706433/a.png",
        "http://0x7f000001/a.png",
        "http://127.1/a.png",
        "http://0177.0.0.1/a.png",
        "https://cdn.example.com/a b.png",
        "https://cdn.example.com/a.png\n"
    })
    void rejectsSsrfAndUnsafeUrls(String unsafeUrl) {
        JaException error = assertThrows(JaException.class, () -> ImageUrlValidator.validate(unsafeUrl));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, error.errorCode());
    }

    /** Verifies valid ports pass and uppercase schemes normalize without altering case-sensitive parts. */
    @Test
    void validatesPortsAndNormalizesSchemeCaseOnly() {
        assertEquals(
                "https://cdn.example.com:443/a.png",
                ImageUrlValidator.validate("https://cdn.example.com:443/a.png"));
        assertEquals(
                "https://cdn.example.com:8443/a.png",
                ImageUrlValidator.validate("https://cdn.example.com:8443/a.png"));
        assertEquals(
                "https://cdn.example.com/Path?Sig=AbC",
                ImageUrlValidator.validate("HTTPS://cdn.example.com/Path?Sig=AbC"));
        assertEquals(
                "http://cdn.example.com/Path?Sig=AbC",
                ImageUrlValidator.validate("HTTP://cdn.example.com/Path?Sig=AbC"));
    }

    /** Verifies oversized URLs exceeding MAX_URL_LENGTH are rejected. */
    @Test
    void rejectsOverlongUrl() {
        String longUrl = "https://cdn.example.com/" + "a".repeat(ImageUrlValidator.MAX_URL_LENGTH);
        JaException error = assertThrows(JaException.class, () -> ImageUrlValidator.validate(longUrl));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, error.errorCode());
    }

    /** Verifies toString() and redactForLog() strip presigned query/fragment secrets safely. */
    @Test
    void toStringAndRedactForLogStripQuerySecrets() {
        ImageContent image = ImageContent.url(PRESIGNED_URL, "image/png");
        String rendered = image.toString();
        assertFalse(rendered.contains("super-secret-token"));
        assertFalse(rendered.contains("frag"));
        assertTrue(rendered.contains("https://cdn.example.com/images/cat.png?<redacted>"));
        assertTrue(rendered.contains("mimeType=image/png"));

        assertEquals("null", ImageUrlValidator.redactForLog(null));
        assertEquals("", ImageUrlValidator.redactForLog("  "));
        assertEquals(
                "https://cdn.example.com/images/cat.png",
                ImageUrlValidator.redactForLog(VALID_URL));
        assertFalse(
                ImageUrlValidator.redactForLog("https://user:pw@cdn.example.com/a.png?tok=xyz")
                        .contains("pw"));
        assertFalse(ImageUrlValidator.redactForLog(":::not a url?tok=secret").contains("secret"));
        assertEquals(
                "<invalid-url>",
                ImageUrlValidator.redactForLog("data:image/png;base64,SECRET?x=1"));
        assertEquals(
                "<invalid-url>",
                ImageUrlValidator.redactForLog("https://evil.com/a\nFakeLog: ok?x=1"));
    }

    /** Verifies AttachmentPolicy enforces count budgets, modality checks, and inline-only decoding map. */
    @Test
    void attachmentPolicyHandlesUrlImagesAndMixedBatches() {
        AttachmentPolicy policy = AttachmentPolicy.withDefaults();
        ModelCapabilities full = fullCapabilities();

        policy.validate(ImageContent.url(VALID_URL));
        policy.validate(ImageContent.url(VALID_URL, "image/png"));

        AttachmentPolicy textOnlyPolicy = new AttachmentPolicy(AttachmentLimits.none());
        JaException policyRejected = assertThrows(
                JaException.class, () -> textOnlyPolicy.validate(ImageContent.url(VALID_URL)));
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, policyRejected.errorCode());

        UserMessage mixed = new UserMessage(List.of(
                TextContent.of("Compare"),
                ImageContent.url(VALID_URL),
                ImageContent.base64(IMAGE_BASE64, "image/png")));
        JaException textModelRejected = assertThrows(
                JaException.class, () -> policy.validate(List.of(mixed), ModelCapabilities.textOnly()));
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, textModelRejected.errorCode());

        Map<AttachmentContent, ValidatedAttachment> decoded =
                policy.validateAndDecode(List.of(mixed), full);
        assertEquals(1, decoded.size());
        assertTrue(decoded.containsKey(mixed.content().get(2)));
        assertFalse(decoded.containsKey(mixed.content().get(1)));

        AttachmentUsage usage = policy.validate(List.of(mixed), full);
        assertEquals(2, usage.count());
        assertEquals(MediaTestFixtures.png(2, 2).length, usage.decodedBytes());
        assertEquals(IMAGE_BASE64.length(), usage.encodedBytes());

        AttachmentPolicy onePerMessage = new AttachmentPolicy(new AttachmentLimits(
                AttachmentLimits.DEFAULT_MAX_FILE_BYTES,
                AttachmentLimits.DEFAULT_MAX_REQUEST_BYTES,
                1,
                2,
                AttachmentLimits.defaults().allowedMimeTypes()));
        JaException tooMany = assertThrows(
                JaException.class, () -> onePerMessage.validate(List.of(mixed), full));
        assertEquals(JaErrorCode.ATTACHMENT_TOO_LARGE, tooMany.errorCode());

        ModelCapabilities noImageMimeCaps = new ModelCapabilities(
                true,
                true,
                true,
                true,
                Set.of(MediaModality.TEXT, MediaModality.IMAGE),
                Set.of("application/pdf"),
                AttachmentLimits.defaults());
        UserMessage untypedMessage = new UserMessage(List.of(ImageContent.url(VALID_URL)));
        JaException policyNoImageMime = assertThrows(
                JaException.class,
                () -> policy.validate(List.of(untypedMessage), noImageMimeCaps));
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, policyNoImageMime.errorCode());

        CompletionRequest untypedRequest = CompletionRequest.builder()
                .model(completions(server).withCapabilities(noImageMimeCaps))
                .addMessage(untypedMessage)
                .build();
        JaException supportNoImageMime = assertThrows(
                JaException.class,
                () -> ProviderRequestSupport.validateRequestConstraints(
                        untypedRequest, noImageMimeCaps, "OpenAI"));
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, supportNoImageMime.errorCode());
    }

    /** Verifies OpenAI Chat Completions emits remote image URLs directly without data-URL wrapping. */
    @Test
    void openAiCompletionsEncodesUrlImage() throws Exception {
        OpenAiCompletionsProvider provider =
                new OpenAiCompletionsProvider(transport, CODEC, CREDENTIALS, RetryPolicy.none());
        server.enqueue(new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/event-stream")
                .setBody(sse("{\"choices\":[{\"delta\":{\"content\":\"ok\"},"
                        + "\"finish_reason\":\"stop\"}]}") + "data: [DONE]\n\n"));

        await(provider, urlImageRequest(completions(server).withCapabilities(fullCapabilities())));

        Map<String, Object> body = CODEC.parseObject(takeRequest(server).getBody().readUtf8());
        List<Object> blocks = JsonMaps.getList(
                ProviderRequestSupport.objectAt(JsonMaps.getList(body, "messages"), 0), "content");
        Map<String, Object> image = ProviderRequestSupport.objectAt(blocks, 1);
        assertEquals("image_url", JsonMaps.getString(image, "type"));
        assertEquals(VALID_URL, JsonMaps.getString(JsonMaps.getObject(image, "image_url"), "url"));
    }

    /** Verifies OpenAI Responses emits remote image URLs as input_image strings. */
    @Test
    void openAiResponsesEncodesUrlImage() throws Exception {
        OpenAiResponsesProvider provider =
                new OpenAiResponsesProvider(transport, CODEC, CREDENTIALS, RetryPolicy.none());
        server.enqueue(new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/event-stream")
                .setBody(sse("{\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\"}}")));

        await(provider, urlImageRequest(responses(server).withCapabilities(fullCapabilities())));

        Map<String, Object> body = CODEC.parseObject(takeRequest(server).getBody().readUtf8());
        List<Object> blocks = JsonMaps.getList(
                ProviderRequestSupport.objectAt(JsonMaps.getList(body, "input"), 0), "content");
        Map<String, Object> image = ProviderRequestSupport.objectAt(blocks, 1);
        assertEquals("input_image", JsonMaps.getString(image, "type"));
        assertEquals(VALID_URL, JsonMaps.getString(image, "image_url"));
    }

    /** Verifies Anthropic Messages emits URL source objects without media_type or data fields. */
    @Test
    void anthropicEncodesUrlImageSource() throws Exception {
        AnthropicMessagesProvider provider =
                new AnthropicMessagesProvider(transport, CODEC, CREDENTIALS, RetryPolicy.none());
        server.enqueue(new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/event-stream")
                .setBody(""
                        + sse("{\"type\":\"message_start\",\"message\":{\"id\":\"msg-1\",\"usage\":{}}}")
                        + sse("{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},"
                                + "\"usage\":{}}")
                        + sse("{\"type\":\"message_stop\"}")));

        await(provider, urlImageRequest(anthropic(server).withCapabilities(fullCapabilities())));

        Map<String, Object> body = CODEC.parseObject(takeRequest(server).getBody().readUtf8());
        List<Object> blocks = JsonMaps.getList(
                ProviderRequestSupport.objectAt(JsonMaps.getList(body, "messages"), 0), "content");
        Map<String, Object> image = ProviderRequestSupport.objectAt(blocks, 1);
        assertEquals("image", JsonMaps.getString(image, "type"));
        Map<String, Object> source = JsonMaps.getObject(image, "source");
        assertEquals("url", JsonMaps.getString(source, "type"));
        assertEquals(VALID_URL, JsonMaps.getString(source, "url"));
        assertFalse(source.containsKey("media_type"));
        assertFalse(source.containsKey("data"));
    }

    /** Verifies Gemini and tool-result URL images fail fast before any HTTP request is issued. */
    @Test
    void geminiAndToolResultsRejectUrlImagesBeforeHttpCall() throws Exception {
        GoogleGeminiProvider gemini =
                new GoogleGeminiProvider(transport, CODEC, CREDENTIALS, RetryPolicy.none());
        ModelRef geminiModel = ModelRef.gemini("gemini-2.5-flash", URI.create(server.url("/").toString()))
                .withCapabilities(fullCapabilities());
        JaException geminiError = assertFailure(gemini, urlImageRequest(geminiModel));
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, geminiError.errorCode());
        assertEquals(0, server.getRequestCount());

        ModelCapabilities zeroPerMessageCaps = new ModelCapabilities(
                true,
                true,
                true,
                true,
                Set.of(MediaModality.TEXT, MediaModality.IMAGE),
                AttachmentLimits.defaults().allowedMimeTypes(),
                new AttachmentLimits(
                        AttachmentLimits.DEFAULT_MAX_FILE_BYTES,
                        AttachmentLimits.DEFAULT_MAX_REQUEST_BYTES,
                        0,
                        0,
                        AttachmentLimits.defaults().allowedMimeTypes()));
        ModelRef tightGemini = ModelRef.gemini("gemini-2.5-flash", URI.create(server.url("/").toString()))
                .withCapabilities(zeroPerMessageCaps);
        JaException geminiPrecedenceError = assertFailure(gemini, urlImageRequest(tightGemini));
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, geminiPrecedenceError.errorCode());
        assertEquals(0, server.getRequestCount());

        AssistantMessage assistantWithUrl = new AssistantMessage(
                List.of(ImageContent.url(VALID_URL)),
                ModelApi.GOOGLE_GEMINI,
                "google",
                "gemini-2.5-flash",
                null,
                new Usage(0L, 0L, 0L, 0L, 0L, 0L),
                StopReason.STOP,
                null,
                Instant.now(),
                Duration.ZERO);
        CompletionRequest assistantUrlRequest = CompletionRequest.builder()
                .model(geminiModel)
                .addMessage(assistantWithUrl)
                .addMessage(UserMessage.text("Continue"))
                .build();
        JaException geminiAssistantError = assertFailure(gemini, assistantUrlRequest);
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, geminiAssistantError.errorCode());
        assertEquals(0, server.getRequestCount());

        OpenAiCompletionsProvider completionsProvider =
                new OpenAiCompletionsProvider(transport, CODEC, CREDENTIALS, RetryPolicy.none());
        CompletionRequest toolResultRequest = CompletionRequest.builder()
                .model(completions(server).withCapabilities(fullCapabilities()))
                .addMessage(new ToolResultMessage(
                        "call-1",
                        "inspect",
                        List.of(ImageContent.url(VALID_URL)),
                        false,
                        java.time.Instant.now(),
                        java.time.Duration.ZERO))
                .build();
        JaException toolError = assertFailure(completionsProvider, toolResultRequest);
        assertEquals(JaErrorCode.UNSUPPORTED_MEDIA, toolError.errorCode());
        assertEquals(0, server.getRequestCount());
    }

    /** Builds a simple text + URL-image request targeting {@code model}. */
    private static CompletionRequest urlImageRequest(ModelRef model) {
        return CompletionRequest.builder()
                .model(model)
                .addMessage(new UserMessage(List.of(
                        TextContent.of("Describe"),
                        ImageContent.url(VALID_URL))))
                .build();
    }

    /** Declares multimodal capabilities allowing images and documents. */
    private static ModelCapabilities fullCapabilities() {
        return new ModelCapabilities(
                true,
                true,
                true,
                true,
                Set.of(
                        MediaModality.TEXT,
                        MediaModality.IMAGE,
                        MediaModality.PDF,
                        MediaModality.TEXT_DOCUMENT),
                AttachmentLimits.defaults().allowedMimeTypes(),
                AttachmentLimits.defaults());
    }

    /** Awaits successful completion of a streaming request. */
    private static void await(ModelProvider provider, CompletionRequest request) throws Exception {
        EventStream<AssistantMessageEvent, AssistantMessage> stream =
                provider.stream(request, CancellationToken.none());
        try (Collector collector = new Collector().attach(stream)) {
            stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS);
            collector.awaitTerminal();
        }
    }

    /** Awaits a stream failure and returns the underlying {@link JaException}. */
    private static JaException assertFailure(ModelProvider provider, CompletionRequest request)
            throws Exception {
        EventStream<AssistantMessageEvent, AssistantMessage> stream =
                provider.stream(request, CancellationToken.none());
        try (Collector collector = new Collector().attach(stream)) {
            ExecutionException error = assertThrows(
                    ExecutionException.class,
                    () -> stream.result().toCompletableFuture().get(5, TimeUnit.SECONDS));
            collector.awaitTerminal();
            return (JaException) error.getCause();
        }
    }
}
