<!-- @author kongweiguang -->

# Ja 0.3.5 Spring Boot 3.5 & Solon 4.1 Starters + Reconnectable SSE

## 1. Unified Starter Configuration (`ja.storage.*` & `ja.agent.*`)

Legacy `ja.agent.store.*` and `OBSOLETE_ROUTING_PROPERTIES` have been removed. Storage resolution priority when no custom `AgentStore` bean is declared: **`JDBC > LOCAL > EPHEMERAL`**.

Both starters mirror `Ja*AutoConfiguration` (including `JaToolSearchAutoConfiguration` and `JaProtocolAutoConfiguration`) and **25** `Ja*Properties` classes 1:1 (including `JaContextProperties`, `JaProtocolProperties`, `JaToolSearchProperties`):
- **Spring Boot (`ja-spring-boot-starter`)**: `io.github.kongweiguang.ja.spring.*` (`JaHealthIndicator`, `AgentSseBridge`, optional `ProtocolSseBridge`).
- **Solon (`ja-solon-starter`)**: `io.github.kongweiguang.ja.solon.*` (`JaSolonPlugin`, `solon-web-sse` `AgentSseBridge`, optional `ProtocolSseBridge`).

```yaml
ja:
  storage:
    mode: auto # auto | jdbc | local | ephemeral
    local:
      dir: ./ja-data # LocalStorageBundle: sessions/ · blobs/ · tool-outputs/
    jdbc:
      auto-install-schema: false # verify schema at startup; install DDL explicitly in prod
  agent:
    model:
      api: openai-completions
      name: gpt-4.1-mini
      # base-url: https://api.deepseek.com/v1
      # credential-id: DEEPSEEK_API_KEY
      # anonymous: true # for keyless local Ollama/vLLM
      temperature: 0.2
    guardrail:
      enabled: false
      prompt-injection-enabled: true
      prompt-injection-mode: BLOCK
      pii-redaction-enabled: true
      # max-input-chars: 16000
      # max-output-chars: 32000
      max-output-guard-retries: 2
    tool-output:
      offload:
        enabled: false # auto-wires stateless BlobToolOutputStore when persistent AttachmentBlobStore exists
        max-bytes: 65536
        max-lines: 2000
    tool-search:
      enabled: false # enables deferred tool discovery (tool_search + Bm25ToolSearchStrategy)
      default-limit: 8
      max-limit: 20
    context:
      contributor-timeout: 5s # per-turn ContextContributor timeout for external memory backends
    protocol:
      enabled: true # auto-wires ProtocolAdapterRegistry & ProtocolSseBridge when ja-protocol is on classpath
      include-reasoning: true
      include-usage: true
      emit-tool-results-as-text: false
      allow-remote-media-urls: false # fail-closed SSRF protection
      max-inline-bytes: 20971520 # 20 MiB inline base64 cap
    blob:
      s3:
        enabled: false
        # bucket: my-bucket
        # prefix: ja-attachments
        # region: us-east-1
        # endpoint-override: https://minio.internal:9000
        # force-path-style: true
        # request-timeout: 30s
        # max-object-bytes: 52428800
    redis:
      enabled: false # fails fast if true and ja-redis is not on the classpath
      # uri: redis://:secret@redis.internal:6379/0
      host: localhost
      port: 6379
      database: 0
      ssl: false
      key-prefix: ja
      connect-timeout: 2s
      socket-timeout: 2s
      permit-ttl: 60s
      max-total-connections: 16
      live-events-enabled: true
      admission-enabled: true
    sse:
      max-timeout: 10m
    http:
      connect-timeout: 10s
      read-timeout: 120s
      write-timeout: 30s
      max-requests: 128
      max-requests-per-host: 64
      max-idle-connections: 16
      keep-alive-duration: 5m
    pending-queue:
      max-items: 64
      max-bytes: 2097152
    budget:
      cost-policy: track-if-available
```

## 2. Spring Boot 3.5 Split Controller

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.spring.web.AgentSseBridge;
import java.time.Duration;

@RestController
public class RunController {
    private final AgentRuntime runtime;
    private final AgentSseBridge sseBridge;

    public RunController(AgentRuntime runtime, AgentSseBridge sseBridge) {
        this.runtime = runtime;
        this.sseBridge = sseBridge;
    }

    public record CreateRunRequest(String sessionId, String prompt, String operationKey) {}
    public record CreateRunResponse(String sessionId, String runId, String state) {}

    @PostMapping("/runs")
    public ResponseEntity<CreateRunResponse> createRun(@RequestBody CreateRunRequest request) {
        SessionKey key = new SessionKey("tenant-acme", "user-42", request.sessionId());
        AgentRun<String> run = runtime.openSession(key).start(RunRequest.<String>builder()
                .text(request.prompt())
                .operationKey(request.operationKey())
                .build());
        return ResponseEntity.accepted().body(new CreateRunResponse(run.sessionId(), run.runId(), run.state().name()));
    }

    @GetMapping(path = "/runs/{runId}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamRun(
            @PathVariable String runId,
            @RequestParam String sessionId,
            @RequestHeader(name = "Last-Event-ID", required = false) String lastEventId) {
        RunKey runKey = new RunKey(new SessionKey("tenant-acme", "user-42", sessionId), runId);
        return sseBridge.bridge(runKey, lastEventId, Duration.ofMinutes(5));
    }
}
```

## 3. Solon 4.1 Split Controller

Use `org.noear.solon.web.sse.SseEmitter` (optional `org.noear:solon-web-sse:4.1.1`) and `io.github.kongweiguang.ja.solon.web.AgentSseBridge`. `JaSolonPlugin` loads automatically via `META-INF/solon/`.

## 4. SSE Protocol & Actuator Health

- `Last-Event-ID` format: dual cursor `journalCursor:streamEpoch:liveSequence` (or plain non-negative journal sequence). Wire frames carry `deliveryMode: REPLAY | LIVE`.
- On `event: stream.gap`, fetch a fresh run snapshot and reconnect.
- Disconnecting or timing out an SSE connection **never** aborts the background `AgentRun`.
- When `ja-protocol` is on the classpath, both starters auto-configure `ProtocolAdapterRegistry` and `ProtocolSseBridge` (applying `adapter.contentType(true)` and `adapter.responseHeaders(true)`, such as `x-vercel-ai-ui-message-stream: v1`, automatically without forcing any default HTTP routes). For custom translators, `AgentSseBridge` also exposes the 4-arg `bridge(runKey, lastEventId, timeout, WireEventTranslator)`.
- Spring Boot Actuator exposes **`JaHealthIndicator`** (`io.github.kongweiguang.ja.spring.actuator.JaHealthIndicator`) reflecting `RuntimeState`.
