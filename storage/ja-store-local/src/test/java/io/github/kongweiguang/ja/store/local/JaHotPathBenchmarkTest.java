/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.store.local;

import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.command.StartRunCommand;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.media.AttachmentPolicy;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.provider.AssistantMessageAccumulator;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.ai.stream.DefaultEventStream;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import javax.imageio.ImageIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

/**
 * Reproducible micro-benchmark harness covering Ja's six primary hot paths.
 *
 * <p>Disabled during normal verification; run explicitly with {@code -Dja.bench=true}.
 *
 * @author kongweiguang
 */
@EnabledIfSystemProperty(named = "ja.bench", matches = "true")
final class JaHotPathBenchmarkTest {
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final ModelRef TEST_MODEL = ModelRef.mock("bench-model");

    @TempDir
    Path tempDir;

    /** Runs all six hot-path benchmarks and prints a markdown summary table. */
    @Test
    void runAllHotPathBenchmarks() throws Exception {
        StringBuilder report = new StringBuilder();
        report.append("\n=== JA HOT-PATH BENCHMARK RESULTS ===\n");
        report.append("| Benchmark | Ops | Total (ms) | Ops/sec |\n");
        report.append("| --- | ---: | ---: | ---: |\n");

        record(report, "AssistantMessageAccumulator (5k text + 1k thinking)", 6_000,
                this::benchAssistantMessageAccumulator);
        record(report, "JacksonJsonCodec (10k nested round-trips)", 10_000,
                this::benchJacksonJsonCodecRoundTrip);
        record(report, "JsonlAgentStore (50 commits + 50 renews + 50 reads + 20-session list)", 151,
                () -> benchJsonlAgentStoreSessionLifecycle(tempDir.resolve("jsonl")));
        record(report, "AttachmentPolicy (20-turn PNG+JPEG+PDF)", 20,
                this::benchAttachmentPolicyMultiTurn);
        record(report, "InMemoryAgentStore (200 sessions summarize + 2k journal replay)", 2_000,
                this::benchInMemorySummarizeAndJournalReplay);
        record(report, "AgentEventWireCodec (10k TextDelta encodes)", 10_000,
                this::benchAgentEventWireCodecDeltas);
        record(report, "JsonlAgentStore [BUFFERED_FLUSH] (50 commits + 50 renews + 50 reads + 20-session list)", 151,
                () -> benchJsonlAgentStoreSessionLifecycle(
                        tempDir.resolve("jsonl-buffered"), JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH));
        record(report, "JsonlAgentStore [BUFFERED_FLUSH + IN_PROCESS] (50 commits + 50 renews + 50 reads + 20-session list)", 151,
                () -> benchJsonlAgentStoreSessionLifecycle(
                        tempDir.resolve("jsonl-buffered-inproc"),
                        JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH,
                        JsonlAgentStore.LockMode.IN_PROCESS));

        System.out.println(report);
    }

    private static void record(StringBuilder report, String name, int ops, BenchAction action)
            throws Exception {
        if (!name.startsWith("JsonlAgentStore")) {
            action.run();
        }
        long start = System.nanoTime();
        long sink = action.run();
        long elapsedNanos = System.nanoTime() - start;
        double ms = elapsedNanos / 1_000_000.0;
        double opsPerSec = ops / Math.max(elapsedNanos / 1_000_000_000.0, 1e-9);
        report.append(String.format(
                "| %s | %d | %.2f | %.1f | (sink=%d)%n", name, ops, ms, opsPerSec, sink));
    }

    private long benchAssistantMessageAccumulator() {
        DefaultEventStream<AssistantMessageEvent, AssistantMessage> stream =
                new DefaultEventStream<>();
        CompletionRequest request = CompletionRequest.builder()
                .model(TEST_MODEL)
                .addMessage(new UserMessage(List.of(TextContent.of("hello")), T0))
                .build();
        AssistantMessageAccumulator acc = new AssistantMessageAccumulator(request, stream);
        acc.start();
        int textIdx = acc.beginText();
        for (int i = 0; i < 5_000; i++) {
            acc.appendText(textIdx, "tok" + (i & 7) + " ");
        }
        acc.endText(textIdx);
        int thinkIdx = acc.beginThinking();
        for (int i = 0; i < 1_000; i++) {
            acc.appendThinking(thinkIdx, "hmm ");
        }
        acc.endThinking(thinkIdx);
        AssistantMessage result = acc.complete(StopReason.STOP, Usage.ZERO, null);
        return result.content().size();
    }

    private long benchJacksonJsonCodecRoundTrip() {
        JsonCodec codec = new JacksonJsonCodec();
        JsonObject payload = JsonObject.builder()
                .put("runId", "run-123456")
                .put("turn", 7)
                .put("latencyMs", 42)
                .put("ok", true)
                .put("nested", JsonObject.builder()
                        .put("model", "claude-sonnet-4")
                        .put("inputTokens", 1234)
                        .put("outputTokens", 567)
                        .put("tags", JsonArray.of(
                                JsonObject.builder().put("k", "env").put("v", "prod").build(),
                                JsonObject.builder().put("k", "tier").put("v", "gold").build()))
                        .build())
                .build();
        long sink = 0;
        for (int i = 0; i < 10_000; i++) {
            String json = codec.toJson(payload);
            JsonObject parsed = codec.parseObject(json);
            sink += parsed.size() + json.length();
        }
        return sink;
    }

    private long benchJsonlAgentStoreSessionLifecycle(Path root) {
        return benchJsonlAgentStoreSessionLifecycle(
                root,
                JsonlAgentStore.DurabilityMode.STRICT_FSYNC,
                JsonlAgentStore.LockMode.CROSS_PROCESS);
    }

    private long benchJsonlAgentStoreSessionLifecycle(
            Path root, JsonlAgentStore.DurabilityMode durabilityMode) {
        return benchJsonlAgentStoreSessionLifecycle(
                root, durabilityMode, JsonlAgentStore.LockMode.CROSS_PROCESS);
    }

    private long benchJsonlAgentStoreSessionLifecycle(
            Path root,
            JsonlAgentStore.DurabilityMode durabilityMode,
            JsonlAgentStore.LockMode lockMode) {
        Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
        JsonlAgentStore store = durabilityMode == JsonlAgentStore.DurabilityMode.STRICT_FSYNC
                && lockMode == JsonlAgentStore.LockMode.CROSS_PROCESS
                ? new JsonlAgentStore(root, clock)
                : new JsonlAgentStore(root, clock, durabilityMode, lockMode);
        for (int s = 0; s < 19; s++) {
            SessionKey sk = new SessionKey("t1", "u1", "bg-" + s);
            store.create(sk, "bg-" + s, Map.of());
        }
        SessionKey primary = new SessionKey("t1", "u1", "primary");
        SessionSnapshot created = store.create(primary, "primary", Map.of());
        RunProfile profile = RunProfile.builder("bench", TEST_MODEL).build();
        RunProfileSnapshot profileSnapshot = RunProfileSnapshot.fromProfile(
                profile, "1.0", "fp-profile", primary);
        RunKey runKey = new RunKey(primary, "run-1");
        ExecutionFence fence = new ExecutionFence("owner-1", 1L, T0.plusSeconds(300));
        StoredRun initialRun = new StoredRun(
                runKey, RunState.RUNNING, ExecutionPhase.CALL_MODEL, 0L, fence,
                null, null, profileSnapshot, RunAccounting.ZERO, null, null, null, null, 0,
                null, null, null, T0, T0, null);
        SessionEntry startEntry = SessionEntry.message(
                "e-0", primary.sessionId(), null, 1L,
                new UserMessage(List.of(TextContent.of("start")), T0), T0);
        RunCheckpoint initialCp = checkpoint(runKey, 0L, ExecutionPhase.CALL_MODEL, "e-0", profileSnapshot);
        CommitResult started = store.start(new StartRunCommand(
                primary, created.version(), null, EntryBatch.of(List.of(startEntry)),
                initialRun, initialCp, "op-start", "fp-start", fence,
                List.of(new JournalEventDraft("run.started", "e-0", JsonObject.empty()))));
        long rev = started.run().revision();
        long sink = 0;
        for (int i = 1; i <= 50; i++) {
            RunCheckpoint cp = checkpoint(runKey, rev + 1, ExecutionPhase.CALL_MODEL, "e-0", profileSnapshot);
            CommitResult res = store.commit(new RunCommit.AdvancePhase(
                    runKey, rev, "e-0", fence, ExecutionPhase.CALL_MODEL, RunState.RUNNING, cp,
                    List.of(new JournalEventDraft("turn.step", "e-0", JsonObject.empty())), List.of()));
            rev = res.run().revision();
            store.renew(runKey, fence, T0.plusSeconds(i + 300));
            sink += store.findRun(runKey).map(StoredRun::revision).orElse(0L);
        }
        sink += store.listSessions("t1", "u1", 50, 0).size();
        return sink;
    }

    private long benchAttachmentPolicyMultiTurn() throws Exception {
        byte[] png = minimalPng(64, 64);
        byte[] jpeg = minimalJpeg(64, 64);
        byte[] pdf = minimalPdf();
        ModelCapabilities caps = ModelCapabilities.anthropicOfficialDefaults();
        AttachmentPolicy policy = AttachmentPolicy.withDefaults();
        List<Message> history = new ArrayList<>();
        history.add(new UserMessage(List.of(
                TextContent.of("inspect these"),
                new ImageContent(Base64.getEncoder().encodeToString(png), "image/png"),
                new ImageContent(Base64.getEncoder().encodeToString(jpeg), "image/jpeg"),
                new DocumentContent(Base64.getEncoder().encodeToString(pdf), "application/pdf", "c.pdf")),
                T0));
        long sink = 0;
        for (int turn = 0; turn < 20; turn++) {
            sink += policy.validate(history, caps).count();
            history.add(new AssistantMessage(
                    List.of(TextContent.of("turn " + turn)),
                    "anthropic", "bench", "bench-model", "resp-" + turn,
                    Usage.ZERO, StopReason.STOP, null, T0.plusSeconds(turn), Duration.ofMillis(10)));
        }
        return sink;
    }

    private long benchInMemorySummarizeAndJournalReplay() {
        Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
        InMemoryAgentStore store = new InMemoryAgentStore(clock);
        RunProfile profile = RunProfile.builder("bench", TEST_MODEL).build();
        for (int s = 0; s < 200; s++) {
            SessionKey sk = new SessionKey("t1", "u1", "s-" + s);
            SessionSnapshot snap = store.create(sk, "s-" + s, Map.of());
            RunProfileSnapshot profileSnapshot = RunProfileSnapshot.fromProfile(
                    profile, "1.0", "fp-" + s, sk);
            RunKey rk = new RunKey(sk, "r-" + s);
            ExecutionFence f = new ExecutionFence("owner", 1L, T0.plusSeconds(600));
            StoredRun run = new StoredRun(
                    rk, RunState.RUNNING, ExecutionPhase.CALL_MODEL, 0L, f,
                    null, null, profileSnapshot, RunAccounting.ZERO, null, null, null, null, 0,
                    null, null, null, T0, T0, null);
            SessionEntry e0 = SessionEntry.message(
                    "e0-" + s, sk.sessionId(), null, 1L,
                    new UserMessage(List.of(TextContent.of("hi")), T0), T0);
            store.start(new StartRunCommand(
                    sk, snap.version(), null, EntryBatch.of(List.of(e0)),
                    run, checkpoint(rk, 0L, ExecutionPhase.CALL_MODEL, e0.id(), profileSnapshot),
                    "op-" + s, "fp-" + s, f,
                    List.of(new JournalEventDraft("run.started", e0.id(), JsonObject.empty()))));
        }
        long sink = store.summarizeRunStates().activeRuns();

        RunKey hot = new RunKey(new SessionKey("t1", "u1", "s-0"), "r-0");
        StoredRun current = store.findRun(hot).orElseThrow();
        RunProfileSnapshot hotProfile = current.profile();
        long rev = current.revision();
        ExecutionFence f = current.fence();
        for (int i = 0; i < 200; i++) {
            List<JournalEventDraft> drafts = new ArrayList<>(10);
            for (int j = 0; j < 10; j++) {
                drafts.add(new JournalEventDraft("delta." + j, "e0-0", JsonObject.empty()));
            }
            RunCheckpoint cp = checkpoint(hot, rev + 1, ExecutionPhase.CALL_MODEL, "e0-0", hotProfile);
            rev = store.commit(new RunCommit.AdvancePhase(
                    hot, rev, "e0-0", f, ExecutionPhase.CALL_MODEL, RunState.RUNNING, cp,
                    drafts, List.of())).run().revision();
        }
        long cursor = 0;
        while (true) {
            List<JournalEvent> page = store.readAfter(hot, cursor, 20);
            if (page.isEmpty()) {
                break;
            }
            cursor = page.get(page.size() - 1).cursor();
            sink += page.size();
        }
        return sink;
    }

    private long benchAgentEventWireCodecDeltas() {
        AgentEventWireCodec codec = new AgentEventWireCodec(new JacksonJsonCodec());
        RunKey rk = new RunKey(new SessionKey("t1", "u1", "s-1"), "run-1");
        AssistantMessage partial = new AssistantMessage(
                List.of(TextContent.of("hello")),
                "anthropic", "bench", "bench-model", "resp-1",
                Usage.ZERO, StopReason.STOP, null, T0, Duration.ofMillis(10));
        AgentEvent event = new AgentEvent.MessageDelta(
                rk, "e-1", new AssistantMessageEvent.TextDelta(0, "token chunk ", partial));
        AtomicLong sink = new AtomicLong();
        for (int i = 0; i < 10_000; i++) {
            sink.addAndGet(codec.encodeEvent(event, i, 1L, i).length());
        }
        return sink.get();
    }

    private static RunCheckpoint checkpoint(
            RunKey runKey, long revision, ExecutionPhase phase, String tip, RunProfileSnapshot profile) {
        return new RunCheckpoint(
                runKey, revision, phase, 0, tip, null, null, profile,
                TurnSnapshot.initial(0), RunAccounting.ZERO, OutputProgress.none(),
                PendingQueues.empty(), List.of());
    }

    private static byte[] minimalPng(int width, int height) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A});
        ByteArrayOutputStream ihdr = new ByteArrayOutputStream(13);
        writeU32(ihdr, width);
        writeU32(ihdr, height);
        ihdr.write(new byte[] {1, 0, 0, 0, 0});
        writeChunk(out, "IHDR", ihdr.toByteArray());
        int rowLen = 1 + (width + 7) / 8;
        byte[] raw = new byte[rowLen * height];
        Deflater deflater = new Deflater();
        deflater.setInput(raw);
        deflater.finish();
        ByteArrayOutputStream z = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        while (!deflater.finished()) {
            z.write(buf, 0, deflater.deflate(buf));
        }
        deflater.end();
        writeChunk(out, "IDAT", z.toByteArray());
        writeChunk(out, "IEND", new byte[0]);
        return out.toByteArray();
    }

    private static byte[] minimalJpeg(int width, int height) throws Exception {
        BufferedImage img = new BufferedImage(width, height, BufferedImage.TYPE_BYTE_GRAY);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ImageIO.write(img, "jpeg", out);
        return out.toByteArray();
    }

    private static byte[] minimalPdf() {
        String obj1 = "1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n";
        String obj2 = "2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n";
        String obj3 = "3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] >>\nendobj\n";
        String header = "%PDF-1.4\n";
        int off1 = header.length();
        int off2 = off1 + obj1.length();
        int off3 = off2 + obj2.length();
        int xrefOff = off3 + obj3.length();
        String xref = String.format(
                "xref\n0 4\n0000000000 65535 f \n%010d 00000 n \n%010d 00000 n \n%010d 00000 n \n"
                        + "trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n",
                off1, off2, off3, xrefOff);
        return (header + obj1 + obj2 + obj3 + xref).getBytes(StandardCharsets.US_ASCII);
    }

    private static void writeU32(ByteArrayOutputStream out, int v) {
        out.write((v >>> 24) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }

    private static void writeChunk(ByteArrayOutputStream out, String type, byte[] data) {
        writeU32(out, data.length);
        byte[] typeBytes = type.getBytes(StandardCharsets.US_ASCII);
        out.writeBytes(typeBytes);
        out.writeBytes(data);
        CRC32 crc = new CRC32();
        crc.update(typeBytes);
        crc.update(data);
        writeU32(out, (int) crc.getValue());
    }

    @FunctionalInterface
    private interface BenchAction {
        long run() throws Exception;
    }
}
