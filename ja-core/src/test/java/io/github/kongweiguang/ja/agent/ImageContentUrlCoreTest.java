/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.agent.context.DefaultTokenEstimator;
import io.github.kongweiguang.ja.agent.context.SummaryTranscriptRenderer;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.internal.PendingMessageQueue;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.tool.BlobToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.StoredToolOutputRef;
import io.github.kongweiguang.ja.agent.tool.ToolOutputSlice;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/**
 * Core regression tests covering URL-referenced {@link ImageContent} across persistence codecs,
 * summarization, fingerprinting, queueing, wire redaction, token estimation, sub-run omission, and
 * tool-output line-range overflow protection.
 *
 * @author kongweiguang
 */
class ImageContentUrlCoreTest {
    private static final String IMAGE_URL = "https://cdn.example.com/assets/diagram.png";
    private static final String PRESIGNED_URL =
            "https://cdn.example.com/assets/diagram.png?token=top-secret-value";
    private static final String SAMPLE_BASE64 = "iVBORw0KGgo=";
    private static final JsonCodec CODEC = new JacksonJsonCodec();

    /** Verifies URL images round-trip through MessageCodec without invoking AttachmentWriter. */
    @Test
    void messageCodecRoundTripsUrlImagesWithoutCallingWriter() {
        AtomicBoolean writerCalled = new AtomicBoolean(false);
        AttachmentWriter writer = attachment -> {
            writerCalled.set(true);
            throw new AssertionError("AttachmentWriter must not be called for URL images");
        };

        Instant now = Instant.parse("2026-12-31T00:00:00Z");
        UserMessage original = new UserMessage(List.of(
                TextContent.of("Inspect"),
                ImageContent.url(IMAGE_URL),
                ImageContent.url(IMAGE_URL, "image/png")), now);

        Map<String, Object> json = MessageCodec.toJson(original, writer);
        assertFalse(writerCalled.get());

        UserMessage decoded = (UserMessage) MessageCodec.fromJson(json);
        assertEquals(3, decoded.content().size());

        ImageContent untyped = assertInstanceOf(ImageContent.class, decoded.content().get(1));
        assertTrue(untyped.isUrl());
        assertEquals(IMAGE_URL, untyped.url());
        assertNull(untyped.mimeType());

        ImageContent typed = assertInstanceOf(ImageContent.class, decoded.content().get(2));
        assertTrue(typed.isUrl());
        assertEquals(IMAGE_URL, typed.url());
        assertEquals("image/png", typed.mimeType());
    }

    /** Verifies malformed JSON containing both url and base64Data fails as PROTOCOL_ERROR. */
    @Test
    void messageCodecRejectsDualUrlAndBase64() {
        Map<String, Object> malformed = JsonMaps.builder()
                .put("type", "image")
                .put("url", IMAGE_URL)
                .put("base64Data", SAMPLE_BASE64)
                .put("mimeType", "image/png")
                .build();
        JaException error = assertThrows(
                JaException.class, () -> MessageCodec.contentBlockFromJson(malformed));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, error.errorCode());
    }

    /** Verifies summary transcripts render safe markers without leaking presigned URL tokens. */
    @Test
    void summaryTranscriptRendererRedactsPresignedUrl() {
        UserMessage untyped = new UserMessage(List.of(ImageContent.url(PRESIGNED_URL)));
        String renderedUntyped = SummaryTranscriptRenderer.renderMessage(untyped);
        assertTrue(renderedUntyped.contains("[Attachment: image, external URL]"));
        assertFalse(renderedUntyped.contains("top-secret-value"));

        UserMessage typed = new UserMessage(List.of(ImageContent.url(PRESIGNED_URL, "image/webp")));
        String renderedTyped = SummaryTranscriptRenderer.renderMessage(typed);
        assertTrue(renderedTyped.contains("[Attachment: image/webp, external URL]"));
        assertFalse(renderedTyped.contains("top-secret-value"));
    }

    /** Verifies URL fingerprints are deterministic and distinct from inline base64 fingerprints. */
    @Test
    void runFingerprintsDifferentiateUrlFromBase64() {
        UserMessage urlMessage = new UserMessage(List.of(ImageContent.url(IMAGE_URL, "image/png")));
        UserMessage inlineMessage =
                new UserMessage(List.of(ImageContent.base64(SAMPLE_BASE64, "image/png")));

        String fpUrl1 = RunFingerprints.callerRequest(
                "default", RunOptions.empty(), OutputProgress.none(), urlMessage, Map.of());
        String fpUrl2 = RunFingerprints.callerRequest(
                "default", RunOptions.empty(), OutputProgress.none(), urlMessage, Map.of());
        String fpInline = RunFingerprints.callerRequest(
                "default", RunOptions.empty(), OutputProgress.none(), inlineMessage, Map.of());

        assertEquals(fpUrl1, fpUrl2);
        assertNotEquals(fpUrl1, fpInline);
    }

    /** Verifies PendingMessageQueue accounts for URL UTF-8 byte length safely. */
    @Test
    void pendingMessageQueueCountsUrlBytes() {
        PendingMessageQueue queue = new PendingMessageQueue();
        ImageContent untypedUrl = ImageContent.url(IMAGE_URL);
        queue.enqueue(new UserMessage(List.of(untypedUrl)));

        long expected = "IMAGE".getBytes(StandardCharsets.UTF_8).length
                + IMAGE_URL.getBytes(StandardCharsets.UTF_8).length;
        assertEquals(expected, queue.totalBytes());
    }

    /** Verifies AgentEventWireCodec handles null mimeType and marks URL images without leaking secrets. */
    @Test
    void agentEventWireCodecEncodesUrlImageWithoutLeakingSecrets() {
        AgentEventWireCodec wireCodec = new AgentEventWireCodec(CODEC);
        RunKey runKey = RunKey.of(new SessionKey("t1", "u1", "s1"), "run-1");
        UserMessage message = new UserMessage(List.of(ImageContent.url(PRESIGNED_URL)));
        AgentEvent event = new AgentEvent.MessageStart(runKey, "att-1", message);

        String encoded = wireCodec.encodeEvent(event, 1L, 0L, 1L);
        assertFalse(encoded.contains("top-secret-value"));
        assertFalse(encoded.contains(IMAGE_URL));

        Map<String, Object> root = CODEC.parseObject(encoded);
        @SuppressWarnings("unchecked")
        Map<String, Object> block = (Map<String, Object>) JsonMaps.getList(
                        JsonMaps.getObject(JsonMaps.getObject(root, "payload"), "message"), "content")
                .get(0);
        assertEquals("image", JsonMaps.getString(block, "type"));
        assertEquals("IMAGE", JsonMaps.getString(block, "modality"));
        assertEquals("url", JsonMaps.getString(block, "source"));
        assertEquals(Boolean.TRUE, JsonMaps.getBoolean(block, "dataRedacted"));
        assertTrue(block.containsKey("mimeType"));
        assertNull(block.get("mimeType"));
    }

    /** Verifies DefaultTokenEstimator charges the fixed 1024-token image cost for URL images. */
    @Test
    void defaultTokenEstimatorCharges1024TokensForUrlImage() {
        DefaultTokenEstimator estimator = new DefaultTokenEstimator();
        UserMessage empty = new UserMessage(List.of());
        UserMessage withUrlImage = new UserMessage(List.of(ImageContent.url(IMAGE_URL)));
        long imageBlockDelta = estimator.estimate(withUrlImage) - estimator.estimate(empty);
        // Block overhead (2) + fixed image cost (1024).
        assertEquals(1026L, imageBlockDelta);
    }

    /** Verifies ChildContextSeeder.omitAttachments omits URL images without throwing on null mimeType. */
    @Test
    void childContextSeederOmitsUrlImagesCleanly() throws Exception {
        Class<?> seeder = Class.forName("io.github.kongweiguang.ja.agent.subrun.ChildContextSeeder");
        Method omitAttachments = seeder.getDeclaredMethod("omitAttachments", Object.class);
        omitAttachments.setAccessible(true);

        Map<String, Object> persisted = MessageCodec.toJson(
                new UserMessage(List.of(ImageContent.url(PRESIGNED_URL))));
        @SuppressWarnings("unchecked")
        Map<String, Object> omitted = (Map<String, Object>) omitAttachments.invoke(null, persisted);
        List<Object> content = JsonMaps.getList(omitted, "content");
        @SuppressWarnings("unchecked")
        Map<String, Object> replaced = (Map<String, Object>) content.get(0);
        assertEquals("text", JsonMaps.getString(replaced, "type"));
        assertEquals("[omitted attachment: unknown]", JsonMaps.getString(replaced, "text"));
        assertFalse(JsonMaps.getString(replaced, "text").contains("top-secret-value"));
    }

    /** Verifies readLines avoids integer overflow when startLine > 1 and maxLines is MAX_VALUE. */
    @Test
    void toolOutputStoresAvoidReadLinesIntegerOverflow() {
        SessionKey sessionKey = new SessionKey("t1", "u1", "s-overflow");
        String body = "line1\nline2\nline3";

        InMemoryToolOutputStore memoryStore = new InMemoryToolOutputStore();
        StoredToolOutputRef memRef = memoryStore.save(sessionKey, "run-1", "c-1", "tool", body);
        ToolOutputSlice memSlice =
                memoryStore.readLines(sessionKey, memRef.outputId(), 2, Integer.MAX_VALUE)
                        .orElseThrow();
        assertEquals("line2\nline3", memSlice.content());
        assertEquals(2, memSlice.startLine());
        assertEquals(3, memSlice.endLine());
        assertFalse(memSlice.truncated());

        BlobToolOutputStore blobStore = new BlobToolOutputStore(new InMemoryAttachmentBlobStore());
        StoredToolOutputRef blobRef = blobStore.save(sessionKey, "run-1", "c-2", "tool", body);
        ToolOutputSlice blobSlice =
                blobStore.readLines(sessionKey, blobRef.outputId(), 2, Integer.MAX_VALUE)
                        .orElseThrow();
        assertEquals("line2\nline3", blobSlice.content());
        assertEquals(2, blobSlice.startLine());
        assertEquals(3, blobSlice.endLine());
        assertFalse(blobSlice.truncated());
    }

    /** Verifies BlobToolOutputStore refuses non-output identifiers such as attachment IDs. */
    @Test
    void blobToolOutputStoreRejectsAttachmentIdProbeOnSharedBlobStore() throws Exception {
        SessionKey sessionKey = new SessionKey("t1", "u1", "s-shared-blob");
        InMemoryAttachmentBlobStore shared = new InMemoryAttachmentBlobStore();
        byte[] secret = "top-secret attachment content".getBytes(StandardCharsets.UTF_8);
        String sha256 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(secret));
        shared.put(
                sessionKey,
                new AttachmentRef(
                        "att-123", MediaModality.TEXT_DOCUMENT, "text/plain", "secret.txt", secret.length, sha256),
                secret);

        BlobToolOutputStore blobStore = new BlobToolOutputStore(shared);
        assertTrue(blobStore.readLines(sessionKey, "att-123", 1, 10).isEmpty());
        assertTrue(blobStore.search(sessionKey, "att-123", "secret", 10).isEmpty());
    }

    /** Verifies InMemoryToolOutputStore avoids long overflow when maxTotalBytes is Long.MAX_VALUE. */
    @Test
    void inMemoryToolOutputStoreHandlesMaxLongByteBudgetWithoutOverflow() {
        SessionKey sessionKey = new SessionKey("t1", "u1", "s-max-budget");
        InMemoryToolOutputStore store = new InMemoryToolOutputStore(8, Long.MAX_VALUE);

        String first = "alpha\nbeta";
        String second = "gamma\ndelta";
        StoredToolOutputRef firstRef = store.save(sessionKey, "run-1", "c-1", "tool", first);
        StoredToolOutputRef secondRef = store.save(sessionKey, "run-1", "c-2", "tool", second);

        long expectedBytes = first.getBytes(StandardCharsets.UTF_8).length
                + second.getBytes(StandardCharsets.UTF_8).length;
        assertEquals(2, store.size());
        assertEquals(expectedBytes, store.totalBytes());
        assertEquals(
                first,
                store.readLines(sessionKey, firstRef.outputId(), 1, 10).orElseThrow().content());
        assertEquals(
                second,
                store.readLines(sessionKey, secondRef.outputId(), 1, 10).orElseThrow().content());
    }
}
