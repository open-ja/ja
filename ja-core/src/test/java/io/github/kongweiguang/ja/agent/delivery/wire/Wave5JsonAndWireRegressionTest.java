/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.delivery.wire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.SerializableString;
import com.fasterxml.jackson.core.io.CharacterEscapes;
import com.fasterxml.jackson.core.io.SerializedString;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.kongweiguang.ja.agent.delivery.DeliveryMode;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for direct RFC 8259 JSON emission, custom {@link ObjectMapper} fidelity,
 * and virtual-thread encoding safety in {@link JacksonJsonCodec} and {@link AgentEventWireCodec}.
 *
 * @author kongweiguang
 */
class Wave5JsonAndWireRegressionTest {
    private static final RunKey RUN_KEY =
            RunKey.of(new SessionKey("tenant-a", "user-1", "session-1"), "run-1");

    /** Verifies direct emission matches a fresh Jackson {@link ObjectMapper} byte-for-byte. */
    @Test
    void sharedCodecMatchesObjectMapperOutputVerbatim() throws Exception {
        JacksonJsonCodec shared = JacksonJsonCodec.shared();
        ObjectMapper reference = new ObjectMapper();
        assertTrue(shared.usesDefaultFormatting());
        assertTrue(new JacksonJsonCodec().usesDefaultFormatting());
        assertFalse(new JacksonJsonCodec(reference).usesDefaultFormatting());

        StringBuilder controlChars = new StringBuilder();
        for (int ch = 0x00; ch <= 0x1F; ch++) {
            controlChars.append((char) ch);
        }
        String specialKey = "k\"\\\t\n\u0000\u001F";
        String unicodeText = "hello 世界 \uD83D\uDE80 \uD83D\uDE00 \"quoted\" \\slash\\";

        JsonObject nested = JsonObject.builder()
                .put("controls", controlChars.toString())
                .put(specialKey, unicodeText)
                .put("emptyObj", JsonObject.empty())
                .put("emptyArr", JsonArray.of(List.of()))
                .put("boolTrue", JsonBoolean.TRUE)
                .put("boolFalse", JsonBoolean.FALSE)
                .putNull("nullVal")
                .put("zero", JsonNumber.of(0L))
                .put("negOne", JsonNumber.of(-1L))
                .put("int1024", JsonNumber.of(1024L))
                .put("longMin", JsonNumber.of(Long.MIN_VALUE))
                .put("longMax", JsonNumber.of(Long.MAX_VALUE))
                .put("bdScale", JsonNumber.of(new BigDecimal("1.00")))
                .put("bdSmall", JsonNumber.of(new BigDecimal("0.005")))
                .put("bdExp", JsonNumber.of(new BigDecimal("1E+10")))
                .put("bdNegZero", JsonNumber.of(new BigDecimal("-0.0")))
                .put("arr", JsonArray.of(List.of(
                        JsonNull.INSTANCE,
                        JsonBoolean.TRUE,
                        JsonBoolean.FALSE,
                        JsonString.of(controlChars.toString()),
                        JsonNumber.of(new BigDecimal("1.00")),
                        JsonObject.builder().put("inner", unicodeText).build())))
                .build();

        Map<String, Object> referenceGraph = new LinkedHashMap<>();
        referenceGraph.put("controls", controlChars.toString());
        referenceGraph.put(specialKey, unicodeText);
        referenceGraph.put("emptyObj", Map.of());
        referenceGraph.put("emptyArr", List.of());
        referenceGraph.put("boolTrue", Boolean.TRUE);
        referenceGraph.put("boolFalse", Boolean.FALSE);
        referenceGraph.put("nullVal", null);
        referenceGraph.put("zero", 0L);
        referenceGraph.put("negOne", -1L);
        referenceGraph.put("int1024", 1024L);
        referenceGraph.put("longMin", Long.MIN_VALUE);
        referenceGraph.put("longMax", Long.MAX_VALUE);
        referenceGraph.put("bdScale", new BigDecimal("1.00"));
        referenceGraph.put("bdSmall", new BigDecimal("0.005"));
        referenceGraph.put("bdExp", new BigDecimal("1E+10"));
        referenceGraph.put("bdNegZero", new BigDecimal("-0.0"));
        List<Object> refList = new ArrayList<>();
        refList.add(null);
        refList.add(Boolean.TRUE);
        refList.add(Boolean.FALSE);
        refList.add(controlChars.toString());
        refList.add(new BigDecimal("1.00"));
        refList.add(Map.of("inner", unicodeText));
        referenceGraph.put("arr", refList);

        String expected = reference.writeValueAsString(referenceGraph);
        String actual = shared.toJson(nested);
        assertEquals(expected, actual);

        // Verify scalar roots match Jackson directly as well.
        List<JsonValue> scalars = List.of(
                JsonNull.INSTANCE,
                JsonBoolean.TRUE,
                JsonBoolean.FALSE,
                JsonString.of(controlChars.toString()),
                JsonString.of(unicodeText),
                JsonNumber.of(new BigDecimal("1.00")),
                JsonNumber.of(new BigDecimal("0.005")),
                JsonNumber.of(new BigDecimal("1E+10")),
                JsonNumber.of(new BigDecimal("-0.0")));
        List<Object> refScalars = new ArrayList<>();
        refScalars.add(null);
        refScalars.add(Boolean.TRUE);
        refScalars.add(Boolean.FALSE);
        refScalars.add(controlChars.toString());
        refScalars.add(unicodeText);
        refScalars.add(new BigDecimal("1.00"));
        refScalars.add(new BigDecimal("0.005"));
        refScalars.add(new BigDecimal("1E+10"));
        refScalars.add(new BigDecimal("-0.0"));
        for (int i = 0; i < scalars.size(); i++) {
            assertEquals(reference.writeValueAsString(refScalars.get(i)), shared.toJson(scalars.get(i)));
        }

        // Verify large payload past the 8 KiB retention cap leaves subsequent platform-thread encodes clean.
        String huge = "x".repeat(16_384) + "\n\"\\";
        String hugeJson = shared.toJson(JsonString.of(huge));
        assertEquals(reference.writeValueAsString(huge), hugeJson);
        assertEquals("\"ok\"", shared.toJson(JsonString.of("ok")));
    }

    /** Verifies fast-path wire delta emission matches Jackson generator output byte-for-byte. */
    @Test
    void fastMessageDeltaMatchesCustomPlainMapperVerbatim() {
        AgentEventWireCodec fastCodec = new AgentEventWireCodec(JacksonJsonCodec.shared());
        AgentEventWireCodec generatorCodec =
                new AgentEventWireCodec(new JacksonJsonCodec(new ObjectMapper()));

        StringBuilder controls = new StringBuilder();
        for (int ch = 0x00; ch <= 0x1F; ch++) {
            controls.append((char) ch);
        }
        String deltaText = controls + "\"\\ 世界 \uD83D\uDE80";
        AssistantMessage partial = emptyAssistant();

        List<AssistantMessageEvent> deltas = List.of(
                new AssistantMessageEvent.TextDelta(0, deltaText, partial),
                new AssistantMessageEvent.ThinkingDelta(1, deltaText, partial),
                new AssistantMessageEvent.ToolCallDelta(2, deltaText, partial));
        for (AssistantMessageEvent delta : deltas) {
            AgentEvent.MessageDelta event = new AgentEvent.MessageDelta(RUN_KEY, "att-1", delta);
            String fast = fastCodec.encodeEvent(event, 7L, 3L, 42L, DeliveryMode.LIVE);
            String viaGenerator = generatorCodec.encodeEvent(event, 7L, 3L, 42L, DeliveryMode.LIVE);
            assertEquals(viaGenerator, fast);
        }
    }

    /** Verifies custom {@link ObjectMapper} formatting and escapes are never bypassed. */
    @Test
    void customObjectMapperFormattingAndEscapesAreHonored() {
        ObjectMapper indentedMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        JacksonJsonCodec indentedCodec = new JacksonJsonCodec(indentedMapper);
        assertFalse(indentedCodec.usesDefaultFormatting());

        JsonObject sample = JsonObject.builder().put("a", 1).put("b", "two").build();
        String indentedJson = indentedCodec.toJson(sample);
        assertTrue(indentedJson.contains("\n"), () -> "Expected indented JSON, got: " + indentedJson);
        assertTrue(indentedJson.contains("  \"a\""), () -> "Expected indented field, got: " + indentedJson);

        AgentEventWireCodec wireCodec = new AgentEventWireCodec(indentedCodec);
        AssistantMessage partial = emptyAssistant();
        AgentEvent.MessageDelta textDelta = new AgentEvent.MessageDelta(
                RUN_KEY, "att-1", new AssistantMessageEvent.TextDelta(0, "hi", partial));
        String encodedDelta = wireCodec.encodeEvent(textDelta, 1L, 2L, 3L, DeliveryMode.LIVE);
        assertTrue(encodedDelta.contains("\n"),
                () -> "Expected fast-path bypass for indented mapper, got: " + encodedDelta);
        assertTrue(encodedDelta.contains("  \"event\""),
                () -> "Expected indented event field, got: " + encodedDelta);

        ObjectMapper escapingMapper = new ObjectMapper();
        escapingMapper.getFactory().setCharacterEscapes(new AngleBracketEscapes());
        JacksonJsonCodec escapingCodec = new JacksonJsonCodec(escapingMapper);
        assertEquals("\"\\u003Ctag\\u003E\"", escapingCodec.toJson(JsonString.of("<tag>")));

        AgentEventWireCodec escapingWireCodec = new AgentEventWireCodec(escapingCodec);
        AgentEvent.MessageDelta htmlDelta = new AgentEvent.MessageDelta(
                RUN_KEY, "att-2", new AssistantMessageEvent.TextDelta(0, "<tag>", partial));
        String encodedHtml = escapingWireCodec.encodeEvent(htmlDelta, 1L, 1L, 1L, DeliveryMode.LIVE);
        assertTrue(encodedHtml.contains("\\u003Ctag\\u003E"),
                () -> "Expected custom CharacterEscapes in wire delta, got: " + encodedHtml);
    }

    /** Verifies concurrent virtual-thread encodes succeed cleanly without heap-retaining corruption. */
    @Test
    void concurrentVirtualThreadEncodesMatchExpectedOutput() throws Exception {
        JacksonJsonCodec shared = JacksonJsonCodec.shared();
        AgentEventWireCodec wireCodec = new AgentEventWireCodec(shared);
        ObjectMapper reference = new ObjectMapper();
        AgentEventWireCodec referenceWire = new AgentEventWireCodec(new JacksonJsonCodec(reference));
        AssistantMessage partial = emptyAssistant();

        int tasks = 64;
        CountDownLatch ready = new CountDownLatch(tasks);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(tasks);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int t = 0; t < tasks; t++) {
                final int workerId = t;
                futures.add(executor.submit(() -> {
                    assertTrue(Thread.currentThread().isVirtual());
                    ready.countDown();
                    start.await();
                    for (int i = 0; i < 20; i++) {
                        String payload = "v-" + workerId + "-" + i + "-\t\n\"\\\u0007世界\uD83D\uDE80"
                                + (i == 19 ? "z".repeat(10_000) : "");
                        JsonObject obj = JsonObject.builder()
                                .put("w", workerId)
                                .put("i", i)
                                .put("p", payload)
                                .put("d", JsonNumber.of(new BigDecimal("1.00")))
                                .build();
                        Map<String, Object> refMap = new LinkedHashMap<>();
                        refMap.put("w", workerId);
                        refMap.put("i", i);
                        refMap.put("p", payload);
                        refMap.put("d", new BigDecimal("1.00"));
                        String expectedJson = reference.writeValueAsString(refMap);
                        assertEquals(expectedJson, shared.toJson(obj));

                        AgentEvent.MessageDelta delta = new AgentEvent.MessageDelta(
                                RUN_KEY,
                                "att-" + workerId,
                                new AssistantMessageEvent.TextDelta(0, payload, partial));
                        assertEquals(
                                referenceWire.encodeEvent(delta, workerId, 1L, i, DeliveryMode.LIVE),
                                wireCodec.encodeEvent(delta, workerId, 1L, i, DeliveryMode.LIVE));
                    }
                    return null;
                }));
            }
            assertTrue(ready.await(10L, TimeUnit.SECONDS));
            start.countDown();
            for (Future<?> future : futures) {
                future.get(30L, TimeUnit.SECONDS);
            }
        }
    }

    private static AssistantMessage emptyAssistant() {
        return new AssistantMessage(
                List.of(),
                "openai-chat",
                "openai",
                "gpt-test",
                null,
                Usage.ZERO,
                StopReason.STOP,
                null,
                Instant.EPOCH,
                Duration.ZERO);
    }

    /** Custom Jackson escaper used to verify custom mapper configurations are never bypassed. */
    private static final class AngleBracketEscapes extends CharacterEscapes {
        private static final long serialVersionUID = 1L;
        private final int[] asciiEscapes;

        private AngleBracketEscapes() {
            this.asciiEscapes = CharacterEscapes.standardAsciiEscapesForJSON();
            this.asciiEscapes['<'] = CharacterEscapes.ESCAPE_CUSTOM;
            this.asciiEscapes['>'] = CharacterEscapes.ESCAPE_CUSTOM;
        }

        @Override
        public int[] getEscapeCodesForAscii() {
            return asciiEscapes.clone();
        }

        @Override
        public SerializableString getEscapeSequence(int ch) {
            return switch (ch) {
                case '<' -> new SerializedString("\\u003C");
                case '>' -> new SerializedString("\\u003E");
                default -> null;
            };
        }
    }
}
