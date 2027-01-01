<!-- @author kongweiguang -->

# Ja

<p align="left">
  <strong>English</strong> | <a href="README_zh.md">简体中文</a> · <a href="https://github.com/open-ja">OpenJa</a> · <a href="https://open-ja.github.io/ja-docs/en/">📖 Docs</a> · <a href="https://open-ja.github.io/ja-docs/en/guide/cookbook/">Cookbook</a> · <a href="https://open-ja.github.io/ja-docs/en/reference/error-codes/">Error Codes</a>
</p>

[![OpenJa](https://img.shields.io/badge/Community-OpenJa-06D6E8.svg)](https://github.com/open-ja)
[![CI](https://github.com/open-ja/ja/actions/workflows/ci.yml/badge.svg)](https://github.com/open-ja/ja/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kongweiguang/ja-core.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/io.github.kongweiguang/ja-core)
[![Docs](https://img.shields.io/badge/Docs-Starlight-111827.svg)](https://open-ja.github.io/ja-docs/en/)
[![Agent Skill](https://img.shields.io/badge/Skill-npx%20skills%20add-10b981.svg)](#ai-coding-skill-skillsja-agent--skillmd)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![JDK](https://img.shields.io/badge/JDK-21%2B-blue.svg)](#requirements)
[![Modules](https://img.shields.io/badge/Modules-17-blue.svg)](#modules)
[![Release](https://img.shields.io/github/v/release/open-ja/ja)](https://github.com/open-ja/ja/releases/latest)

**A minimal, pure Java 21 backend AI Agent framework inspired by Pi's dual-loop runtime.**

**Ja** brings Pi's clean architecture — a dual-loop agent runtime, append-only tree sessions,
steering/follow-up queues, and lazy `SKILL.md` loading — to server-side Java 21 services without
Rust, Node.js, or vendor SDK lock-in. Model providers, unified storage, content and tool guardrails,
human-in-the-loop and external-call suspensions, structured outputs, sub-runs, MCP servers, Skills
catalogs, local/Docker/Kubernetes sandboxes, observability, and Redis cluster coordination compose
through explicit, replaceable ports.

Core libraries (`ja-ai`, `ja-core`) have **zero Spring, Solon, JDBC, YAML, AWS SDK, Kubernetes,
Redis, or Micrometer dependencies**. Optional companion modules organize into four orthogonal
layers: `storage/`, `sandbox/`, `capabilities/`, and `starters/`.

[Why Ja?](#why-ja) · [Architecture](#architecture) · [Modules](#modules) · [Installation](#installation) · [Quick Start](#quick-start) · [Recipes](#recipes) · [AI Coding Skill](#ai-coding-skill-skillsja-agent--skillmd) · [Runtime Invariants](#runtime--concurrency-invariants) · [Building & Testing](#building--testing) · [CI & Release](#continuous-integration--release)

---

## Why Ja?

| Option | Best for |
| --- | --- |
| Raw vendor LLM SDKs | Single-turn HTTP completions without durable sessions, tool batching, approvals, or recovery |
| Python / Node agent runtimes | Multi-runtime stacks comfortable running an extra process and IPC boundary beside Java |
| Heavy all-in-one AI platforms | Opinionated stacks coupling web servers, vector DBs, and provider SDKs into one bundle |
| **`Ja`** | **Pure Java 21 backend services needing a lean, auditable, multi-tenant Agent runtime with durable sessions, HITL / `EXTERNAL_CALL` suspensions, pause/resume commands, typed structured output, sub-runs, and zero vendor SDK lock-in** |

## Architecture

```mermaid
flowchart TB
    subgraph Starters["4. starters/ (Framework Integration)"]
        Direct["Direct Java API (Ja.agent() / AgentRuntime)"]
        Boot["ja-spring-boot-starter (Spring Boot 3.5 · @JaTool · JaHealthIndicator · AgentSseBridge · ProtocolSseBridge)"]
        Solon["ja-solon-starter (Solon 4.1 · JaSolonPlugin · @JaTool · AgentSseBridge · ProtocolSseBridge)"]
    end

    subgraph Core["Core Layer (ja-core + ja-ai)"]
        Agent["ja-core (RunEngine · Tree Session · Tool Search · HITL/EXTERNAL_CALL · PAUSED · Guardrails · Offload)"]
        AI["ja-ai (OpenAI Completions / Responses · Anthropic · Gemini · Mock · EventStream · OkHttp 4.12)"]
    end

    subgraph Storage["1. storage/ (Persistence)"]
        Local["ja-store-local (LocalStorageBundle: sessions/ · blobs/ · tool-outputs/)"]
        JDBC["ja-store-jdbc (5-table ACID WAL v2 · PostgreSQL 16 · MySQL 8.4 · H2)"]
    end

    subgraph Sandbox["2. sandbox/ (Isolated Execution)"]
        SbCore["ja-sandbox-core (SandboxProvider · LocalSandboxProvider · ManagedSandboxProvider)"]
        SbDocker["ja-sandbox-docker (DockerSandboxProvider CLI backend)"]
        SbK8s["ja-sandbox-k8s (KubernetesSandboxProvider Fabric8 Pod backend)"]
    end

    subgraph Cap["3. capabilities/ (Optional Extensions & Cluster)"]
        Skills["ja-skills (Lazy SKILL.md Catalog + SkillScope)"]
        MCP["ja-mcp (Streamable HTTP & stdio MCP Client)"]
        Protocol["ja-protocol (OpenAI · Anthropic · Gemini · AG-UI 1.0 · Vercel AI SDK v1)"]
        Obs["ja-observability (Micrometer Metrics · Observation · OTel Bridge)"]
        Redis["ja-redis (RedisLiveEventChannel · RedisExecutionAdmission)"]
    end

    Direct --> Agent
    Boot --> Agent
    Solon --> Agent
    Agent --> AI
    Agent <--> Local
    Agent <--> JDBC
    Agent <--> SbCore
    SbCore <--> SbDocker
    SbCore <--> SbK8s
    Agent <--> Skills
    Agent <--> MCP
    Agent <--> Protocol
    Agent <--> Obs
    Agent <--> Redis
```

### Highlights

- **Pure Java 21, zero vendor SDKs** — built on JDK 21 virtual threads, records, sealed types,
  OkHttp `4.12.0`, Jackson `2.19.4`, and NetworkNT JSON Schema `1.5.9`. Maven Enforcer explicitly
  bans vendor AI SDKs and Jackson 3.
- **First-class streaming protocols** — native SSE adapters for the four wire protocols
  **OpenAI Chat Completions** (`openai-completions`), **OpenAI Responses** (`openai-responses`),
  **Anthropic Messages** (`anthropic-messages`), and **Google Gemini** (`google-gemini`), plus a
  local `mock` protocol, with strict streaming tool-call identity validation. Vendors and gateways
  (DeepSeek, Qwen, Ollama, vLLM, OneAPI/LiteLLM) reuse the matching protocol factory with a `baseUrl`.
- **Unified durable commands, HITL & `EXTERNAL_CALL`** — active-run control commands (`STEER`,
  `FOLLOW_UP`, `PAUSE`, `RESUME`) persist via the 5-table ACID WAL v2 schema (`ja_session_wal` /
  `ja_session_index`) and are drained/consumed atomically;
  `RunState.PAUSED` and `SuspensionKind.EXTERNAL_CALL` (`ToolExecutionTarget.EXTERNAL`) release
  execution leases cleanly for operator pauses and client-executed tool delegation.
- **Fail-closed authorization & built-in guardrails** — three-state `AccessScope` (`ALL` / `NONE` /
  `ONLY`) normalizes empty allowlists to `NONE`; built-in `PromptInjectionGuardrail`,
  `PiiRedactionGuardrail`, and `ContentLengthGuardrail` enforce input/output checks alongside
  `ToolGuardrail`.
- **Self-contained 5-table ACID WAL v2 JDBC storage & flexible tool-output offload** — `ja-store-jdbc` uses a self-contained 5-table schema (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment`, `ja_tool_output`) with inline ACID `payload_bytes` attachments by default (no hidden local `blobs/` directory in JDBC mode) and `JdbcToolOutputStore` for oversized tool outputs (auto-wired when `ja.agent.tool-output.offload.enabled=true`, default `false`; atomically cleaned up on `delete`/`purge`/`purgeArchivedSessionsBefore`). Hosts that want external object storage (OSS/MinIO/S3) can supply a custom `AttachmentBlobStore` bean and use `BlobToolOutputStore`.
- **Multimodal `ImageContent` (inline base64 & HTTP(S) URLs)** — `ImageContent` supports both inline base64 (`new ImageContent(base64, mime)` / `ImageContent.base64(...)`) and external HTTP(S) URLs (`ImageContent.url(url)` / `ImageContent.url(url, mime)`). URL images bypass `AttachmentBlobStore`, pass syntactic validation via `ImageUrlValidator` (blocking non-HTTP(S) schemes, userinfo, and private/loopback/metadata IPs without blocking DNS), and redact query strings in logs/SSE; supported on OpenAI Chat Completions, OpenAI Responses, and Anthropic Messages (Google Gemini fails fast with `UNSUPPORTED_MEDIA` / `A0415` before any HTTP call). For ordinary/large business files (Excel, logs, long docs, code), store them in workspace/business OSS and pass only a path/ID in context for on-demand tool reads.
- **Deferred tool search & pluggable wire protocol adapters** — defer large local (`@JaTool(deferred = true, tags = ...)`) or MCP (`McpServerConfig.withDeferTools(true)`) tool catalogs behind a pure-JDK field-weighted BM25 `tool_search` tool with Prompt Cache stable prefix anchoring, fail-closed `AccessScope` intersection, and zero-DDL `RunCheckpoint.discoveredTools` recovery; pair `ja-core`'s `WireEventTranslator` with `capabilities/ja-protocol` to expose OpenAI Chat Completions, Anthropic Messages, Google Gemini, AG-UI 1.0, and Vercel AI SDK v1 streams with zero Spring/Solon/Servlet dependencies.
- **Optional Redis cluster coordination** — `ja-redis` adds `RedisLiveEventChannel` (Pub/Sub fan-out
  with `JedisPubSubBridge` disconnect reconciliation and PING watchdog) and `RedisExecutionAdmission`
  (Redis server `TIME` Lua + `EVALSHA` distributed semaphore with O(1) node-local counts).

## Modules

| Layer | Module | Maven coordinate | Root package | Purpose |
| --- | --- | --- | --- | --- |
| Core | `ja-bom` | `io.github.kongweiguang:ja-bom:0.3.6` | — | Standalone BOM aligning all Ja module versions without overriding third-party BOMs. |
| Core | `ja-ai` | `io.github.kongweiguang:ja-ai:0.3.6` | `io.github.kongweiguang.ja.ai` | Provider-neutral model, message, multimodal attachment, pure-JDK `JsonCodec`/`JsonMaps` (zero custom JSON AST), `OkHttpTransportOptions`, `ModelEventSink`, and bounded backpressure `EventStream`; OpenAI Completions, OpenAI Responses, Anthropic Messages, Gemini, and Mock adapters. |
| Core | `ja-core` | `io.github.kongweiguang:ja-core:0.3.6` | `io.github.kongweiguang.ja.agent` | Single `RunEngine`, Pi dual loop, Tree Session + CAS, Deferred Tool Search (`tool_search` / `Bm25ToolSearchStrategy`), `WireEventTranslator`, `TurnContext.latestUserText()`, WAL-backed durable commands (`ja_session_wal` / `ja_session_index`), `RunState.PAUSED`, `SuspensionKind.EXTERNAL_CALL`, `AccessScope`, `OutputContract<T>`, sub-runs, guardrails, `OffloadingToolOutputProjector`, stateless `BlobToolOutputStore`, `ReadToolOutputTool`, and `InMemoryAgentStore`. |
| Core | `ja-testkit` | `io.github.kongweiguang:ja-testkit:0.3.6` | `io.github.kongweiguang.ja.testkit` | Test-scope DSL: `ScriptedModelScenario`, `RecordingTool`, `ApprovalScenario`, `ManualClock`, `FaultInjectingStore`, `StoreContract`, `RunCommandStoreContract`, `ExternalSuspensionStoreContract`. |
| Storage | `storage/ja-store-local` | `io.github.kongweiguang:ja-store-local:0.3.6` | `io.github.kongweiguang.ja.store.local` | Single-node `LocalStorageBundle` unifying `JsonlAgentStore` (`sessions/`), `LocalFileAttachmentBlobStore` (`blobs/`), and `LocalFileToolOutputStore` (`tool-outputs/`) with single-hash 64-char SHA-256 dirs (Windows `MAX_PATH`-safe). |
| Storage | `storage/ja-store-jdbc` | `io.github.kongweiguang:ja-store-jdbc:0.3.6` | `io.github.kongweiguang.ja.store.jdbc` | Self-contained 5-table ACID WAL v2 `AgentStore` (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment` with inline `payload_bytes`, `ja_tool_output`), standalone-capable `JdbcToolOutputStore`, `ddlScript(JdbcDialect)`, PostgreSQL 16 / MySQL 8.4 `utf8mb4_0900_bin` / H2. |
| Sandbox | `sandbox/ja-sandbox-core` | `io.github.kongweiguang:ja-sandbox-core:0.3.6` | `io.github.kongweiguang.ja.sandbox` | Pure-JDK `SandboxProvider`, `SandboxExtension`, `LocalSandboxProvider` (`SANDBOXED` / `ROOTED`), `ManagedSandboxProvider` (`destroyOnClose(boolean)`), and atomic `SandboxStateStore` (`putIfAbsent` / `deleteIfMatches`). |
| Sandbox | `sandbox/ja-sandbox-docker` | `io.github.kongweiguang:ja-sandbox-docker:0.3.6` | `io.github.kongweiguang.ja.sandbox.docker` | CLI-backed `DockerSandboxProvider` & `DockerSandboxBackend` with `DockerSecurityPolicy` (`--cap-drop=ALL`, `no-new-privileges`, `--pids-limit=256`, `network=none` default), reusable containers, and `OUTCOME_UNKNOWN` mapping. |
| Sandbox | `sandbox/ja-sandbox-k8s` | `io.github.kongweiguang:ja-sandbox-k8s:0.3.6` | `io.github.kongweiguang.ja.sandbox.k8s` | Fabric8 `6.13.4` `KubernetesSandboxProvider` & `KubernetesSandboxBackend` for isolated Pod sandboxes without `docker.sock` exposure. |
| Capabilities | `capabilities/ja-skills` | `io.github.kongweiguang:ja-skills:0.3.6` | `io.github.kongweiguang.ja.skills` | Pluggable `SKILL.md` sources (filesystem, classpath, in-memory, plus optional JDBC support in `io.github.kongweiguang.ja.skills.jdbc.*`) with `SkillScope`, `SkillsExtension.scoped(...)`, `onSnapshotChanged`, lazy catalog prompt injection, and `read_skill`. |
| Capabilities | `capabilities/ja-mcp` | `io.github.kongweiguang:ja-mcp:0.3.6` | `io.github.kongweiguang.ja.mcp` | Streamable HTTP and stdio MCP client and `McpExtension` with lazy discovery, `McpServerConfig.http`/`builder` (`deferTools`, `trustReadOnlyAnnotations`), `McpToolAnnotations`, `DispatchState` / `OUTCOME_UNKNOWN`, SSRF `McpEndpointPolicy`, ref-counted sessions, and `tools/list_changed` refresh. |
| Capabilities | `capabilities/ja-protocol` | `io.github.kongweiguang:ja-protocol:0.3.6` | `io.github.kongweiguang.ja.protocol` | Zero-framework pluggable wire protocol adapters (`ProtocolAdapter`, `ProtocolAdapters`, `ProtocolMediaPolicy`, unified `requestConverter()`) for OpenAI Chat Completions, Anthropic Messages, Google Gemini, AG-UI 1.0, and Vercel AI SDK UI Message Stream v1. |
| Capabilities | `capabilities/ja-observability` | `io.github.kongweiguang:ja-observability:0.3.6` | `io.github.kongweiguang.ja.observability` | Low-cardinality Micrometer metrics (**37** metric names), **7** `Observation` spans, and optional OpenTelemetry `OtelExecutionTraceBridge`. |
| Capabilities | `capabilities/ja-redis` | `io.github.kongweiguang:ja-redis:0.3.6` | `io.github.kongweiguang.ja.redis` | Optional Jedis `5.2.0` cluster module: `RedisOptions`, `RedisLiveEventChannel` (`JedisPubSubBridge` disconnect reconciliation + PING watchdog), and `RedisExecutionAdmission` (Redis server `TIME` Lua + `EVALSHA`, O(1) local counts). |
| Starters | `starters/ja-starter-common` | `io.github.kongweiguang:ja-starter-common:0.3.6` | `io.github.kongweiguang.ja.starter.common` | Shared starter configuration properties (**23** `Ja*Properties` classes), storage routing, and builder assembly reused by Spring Boot and Solon starters. |
| Starters | `starters/ja-spring-boot-starter` | `io.github.kongweiguang:ja-spring-boot-starter:0.3.6` | `io.github.kongweiguang.ja.spring` | Spring Boot `3.5.14` auto-configuration (**23** `Ja*Properties` classes via `ja-starter-common`), unified `ja.storage.*`, optional `ja.agent.tool-search.*` / `protocol.*` / `context.contributor-timeout` / `redis.*` / guardrails / tool offload, `@JaTool` scan, `JaHealthIndicator`, `AgentSseBridge`, and `ProtocolSseBridge`. |
| Starters | `starters/ja-solon-starter` | `io.github.kongweiguang:ja-solon-starter:0.3.6` | `io.github.kongweiguang.ja.solon` | Solon `4.1.1` SPI plugin (`JaSolonPlugin`) mirroring all Spring Boot auto-configurations and **23** `Ja*Properties` 1:1, `@JaTool` scan, `solon-web-sse` `AgentSseBridge`, and `ProtocolSseBridge`. |

> Together with `io.github.kongweiguang:ja-parent:0.3.6`, the reactor contains **18 Maven projects / 17 child modules** (including `ja-bom`). Add only the modules your service needs.

## Installation

### Maven

Import `ja-bom` to align all Ja module versions without affecting third-party dependency management (Spring, Jackson, etc.):

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.kongweiguang</groupId>
      <artifactId>ja-bom</artifactId>
      <version>0.3.6</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

```xml
<!-- Standalone core runtime (no Spring/Solon required) -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-core</artifactId>
</dependency>

<!-- Or Spring Boot 3.5 starter -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-spring-boot-starter</artifactId>
</dependency>

<!-- Or Solon 4.1 starter -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-solon-starter</artifactId>
</dependency>

<!-- Optional storage / sandbox / capability modules -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-store-local</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-store-jdbc</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-sandbox-core</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-sandbox-docker</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-sandbox-k8s</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-skills</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-mcp</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-protocol</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-observability</artifactId>
</dependency>
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-redis</artifactId>
</dependency>
```

### Gradle (Kotlin DSL)

```kotlin
dependencies {
    implementation(platform("io.github.kongweiguang:ja-bom:0.3.6"))
    implementation("io.github.kongweiguang:ja-core")
    // Optional modules:
    // implementation("io.github.kongweiguang:ja-spring-boot-starter")
    // implementation("io.github.kongweiguang:ja-solon-starter")
    // implementation("io.github.kongweiguang:ja-store-local")
    // implementation("io.github.kongweiguang:ja-store-jdbc")
    // implementation("io.github.kongweiguang:ja-sandbox-core")
    // implementation("io.github.kongweiguang:ja-sandbox-docker")
    // implementation("io.github.kongweiguang:ja-sandbox-k8s")
    // implementation("io.github.kongweiguang:ja-skills")
    // implementation("io.github.kongweiguang:ja-mcp")
    // implementation("io.github.kongweiguang:ja-protocol")
    // implementation("io.github.kongweiguang:ja-observability")
    // implementation("io.github.kongweiguang:ja-redis")
}
```

## Requirements

- **JDK 21+** — compiled with `--release 21` and `-parameters`; **no `--enable-preview`** flags required.
- **Managed baseline** — OkHttp `4.12.0`, Jackson `2.19.4`, NetworkNT JSON Schema `1.5.9`, SLF4J `2.0.17`, Spring Boot `3.5.14`, Solon `4.1.1`, Jedis `5.2.0` (`ja-redis`), Fabric8 `6.13.4` (`ja-sandbox-k8s`), OpenTelemetry API `1.48.0` (optional in `ja-observability`).
- **SLF4J binding** — core libraries depend only on `slf4j-api`; supply your preferred logging binding (such as `logback-classic`) in the application.

## Quick Start

### 1. Five-line standalone quickstart

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.Ja;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.ai.model.ModelRef;

try (AgentRuntime runtime = Ja.agent().model(ModelRef.mock("quickstart")).build()) {
    AgentRun<String> run = runtime.openSession().prompt("Hello from Ja");
    AgentResult<String> result = run.result().toCompletableFuture().join();
    if (result.isSuccess() && result.finalMessage() != null) {
        System.out.println(result.finalMessage().text());
    }
}
```

For real providers, swap `ModelRef.mock("quickstart")` with `ModelRef.openAi("gpt-4.1-mini")`,
`ModelRef.openAiResponses(...)`, `ModelRef.anthropic("claude-sonnet-4-5")`, or `ModelRef.gemini(...)`.
All four protocol factories provide symmetric overloads `(model)`, `(model, String|URI baseUrl)`,
and `(model, String|URI baseUrl, String credentialId)`. Vendors/gateways pass `baseUrl` to the
matching protocol factory and optional `.withProvider("deepseek")`; keyless local endpoints
(Ollama/vLLM) explicitly opt out of credentials via `.withoutCredential()` (or YAML `anonymous: true`).

### 2. Spring Boot Starter (`@JaTool` + Separate Create & Reconnectable SSE)

Add `ja-spring-boot-starter` and Spring Web MVC. Keep **run creation** (`POST /runs`, idempotent
by `operationKey`) strictly separate from **SSE subscription & reconnect** (`GET /runs/{runId}/events`,
dual-cursor `Last-Event-ID`):

```java
import io.github.kongweiguang.ja.agent.tool.JaTool;
import java.time.Instant;
import org.springframework.stereotype.Component;

@Component
public class TimeTools {
    @JaTool(name = "current_time", description = "Get the current UTC time", readOnly = true)
    public String currentTime() {
        return Instant.now().toString();
    }
}
```

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.spring.web.AgentSseBridge;
import java.time.Duration;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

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
        SessionKey sessionKey = new SessionKey("tenant-acme", "user-42", request.sessionId());
        AgentRun<String> run = runtime.openSession(sessionKey).start(RunRequest.<String>builder()
                .text(request.prompt())
                .operationKey(request.operationKey())
                .build());
        return ResponseEntity.accepted()
                .body(new CreateRunResponse(run.sessionId(), run.runId(), run.state().name()));
    }

    // Dual-cursor Last-Event-ID: journalCursor:streamEpoch:liveSequence (deliveryMode: REPLAY | LIVE).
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

Disconnecting or timing out an SSE connection never aborts the background run. On
`RUN_ADMISSION_OUTCOME_UNKNOWN` (`C0409`), never switch `operationKey`; reconcile by querying the
original key.

Unified storage configuration selects `JDBC > LOCAL > EPHEMERAL` automatically (`ja.storage.*`),
replacing legacy `ja.agent.store.*` properties (removed):

```yaml
ja:
  storage:
    mode: auto # auto | jdbc | local | ephemeral
    local:
      dir: ./ja-data
    jdbc:
      auto-install-schema: false # verify schema at startup; install DDL explicitly in prod
  agent:
    model:
      api: openai-completions
      name: gpt-4.1-mini
      # base-url: https://api.deepseek.com/v1
      temperature: 0.2
    guardrail:
      enabled: false
      prompt-injection-enabled: true
      prompt-injection-mode: BLOCK
      pii-redaction-enabled: true
    tool-output:
      offload:
        enabled: false
    tool-search:
      enabled: false
      default-limit: 8
      max-limit: 20
    context:
      contributor-timeout: 5s
    protocol:
      enabled: true
      allow-remote-media-urls: false
      max-inline-bytes: 20971520
    redis:
      enabled: false # fails fast if true and ja-redis is not on the classpath
      host: localhost
      port: 6379
      key-prefix: ja
      live-events-enabled: true
      admission-enabled: true
    sse:
      max-timeout: 10m
    http:
      connect-timeout: 10s
      read-timeout: 120s
      write-timeout: 30s
    pending-queue:
      max-items: 64
      max-bytes: 2097152
    budget:
      cost-policy: track-if-available
```

### 3. Solon Starter (`JaSolonPlugin` + `@JaTool` + Reconnectable SSE)

Add `ja-solon-starter` (plus optional `org.noear:solon-web-sse` for SSE). `JaSolonPlugin` registers
via `META-INF/solon/` and mirrors all Spring Boot `Ja*AutoConfiguration` and `Ja*Properties`
classes 1:1, binding `ja.storage.*` and `ja.agent.*` from `Props`, scanning `@Component` `@JaTool`
methods, and exposing `io.github.kongweiguang.ja.solon.web.AgentSseBridge`.

## Recipes

<details>
<summary><strong>Multi-tenant JDBC persistence (5-table ACID WAL v2 schema)</strong></summary>

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.Ja;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import javax.sql.DataSource;

JdbcAgentSchema.install(dataSource); // 5-table ACID WAL v2 schema
JdbcAgentStore store = new JdbcAgentStore(dataSource);

try (AgentRuntime runtime = Ja.agent()
        .model(ModelRef.openAi("gpt-4.1-mini"))
        .store(store)
        .build()) {
    SessionKey key = new SessionKey("tenant-acme", "user-42", "session-001");
    var result = runtime.openSession(key).prompt("Summarize our latest release.")
            .result().toCompletableFuture().join();
    if (result.isSuccess() && result.finalMessage() != null) {
        System.out.println(result.finalMessage().text());
    }
}
```

`ja-store-jdbc` uses a self-contained **5-table ACID WAL v2 schema** (`ja_schema_meta`,
`ja_session_index`, `ja_session_wal`, `ja_session_attachment` with ACID inline `payload_bytes`, and
`ja_tool_output`). JDBC mode writes no hidden local `blobs/` directory; oversized tool outputs
persist to `ja_tool_output` via `JdbcToolOutputStore` (standalone-capable and atomically cleaned up
on `delete`/`purge`/`purgeArchivedSessionsBefore`). `AgentRuntime` performs **zero synchronous
startup session scans** (recovery runs asynchronously via `RunRecoveryScanner`). Hosts needing
external object storage (OSS/MinIO/S3) can explicitly supply a custom `AttachmentBlobStore` bean.

</details>

<details>
<summary><strong>Single-node local bundle (<code>LocalStorageBundle</code>)</strong></summary>

```java
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;

try (LocalStorageBundle local = LocalStorageBundle.open(Path.of("./ja-data"))) {
    // {dataDir}/sessions/ (JsonlAgentStore)
    // {dataDir}/blobs/ (LocalFileAttachmentBlobStore, single 64-char SHA-256 partition dir)
    // {dataDir}/tool-outputs/ (LocalFileToolOutputStore)
    try (AgentRuntime runtime = Ja.agent()
            .model(ModelRef.openAi("gpt-4.1-mini"))
            .store(local.agentStore())
            .toolOutputStore(local.toolOutputStore())
            .build()) {
        // Restart-durable single-node persistence with Windows MAX_PATH-safe layout.
    }
}
```

</details>

<details>
<summary><strong>HITL approval, <code>EXTERNAL_CALL</code> &amp; durable <code>pause/resume</code></strong></summary>

```java
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;

// Cooperative pause / resume persisted via 5-table ACID WAL v2 (ja_session_wal / ja_session_index, cross-node safe):
var pauseAck = session.pause(runId, "operator-alice", "manual inspection");
var resumeAck = session.resume(runId, "operator-alice", "continue");

// Bounded approval resume loop (never block on run.result().join() before answering):
Optional<SuspensionBatch> open = session.openSuspension(runId);
if (open.isPresent() && open.get().state() == SuspensionState.OPEN) {
    SuspensionBatch batch = open.get();
    long revision = batch.revision();
    for (SuspensionItem item : batch.items()) {
        if (item.state() == ItemState.PENDING && item.request() instanceof ApprovalRequest approval) {
            var submitted = session.submitSuspension(
                    runId, batch.batchId(),
                    new SuspensionSubmission(
                            item.itemId(), revision, "approve-" + item.itemId(),
                            "operator-alice", new ApprovalAnswer(true, "Approved " + approval.toolName())));
            revision = submitted.batch().revision();
        }
    }
}
```

Tools marked `ToolExecutionTarget.EXTERNAL` never execute inside the JVM; they suspend the run
with `SuspensionKind.EXTERNAL_CALL` so clients or remote workers submit outcomes via
`submitSuspension(...)`.

</details>

<details>
<summary><strong>MCP, lazy <code>SKILL.md</code> / JDBC Skills, Sandboxes, Observability &amp; Redis</strong></summary>

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.Ja;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.mcp.McpExtension;
import io.github.kongweiguang.ja.mcp.McpServerConfig;
import io.github.kongweiguang.ja.observability.JaObservability;
import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import io.github.kongweiguang.ja.observability.ObservabilityMiddleware;
import io.github.kongweiguang.ja.sandbox.SandboxExtension;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.local.LocalSandboxProvider;
import io.github.kongweiguang.ja.skills.SkillsExtension;
import io.github.kongweiguang.ja.skills.source.FileSystemSkillSource;
import java.net.URI;
import java.nio.file.Path;

var sandboxProvider = LocalSandboxProvider.sandboxed(
        Path.of(".ja-sandboxes"), SandboxPolicy.defaults());
ObservabilityMiddleware observability = JaObservability.create(
        meterRegistry, observationRegistry, JaObservabilityOptions.defaults());

try (McpExtension mcp = new McpExtension(
             McpServerConfig.http("docs", URI.create("http://localhost:8090/mcp")));
     AgentRuntime runtime = Ja.agent()
             .model(ModelRef.openAi("gpt-4.1-mini"))
             .extension(mcp)
             .extension(new SkillsExtension(new FileSystemSkillSource("fs", Path.of("skills"))))
             .extension(new SandboxExtension(sandboxProvider))
             .middleware(observability)
             .operationalMetrics(observability.metrics())
             .build()) {
    // Also supports DockerSandboxProvider, KubernetesSandboxProvider.create(...),
    // RedisLiveEventChannel, RedisExecutionAdmission, and custom AttachmentBlobStore beans.
}
```

</details>

## AI Coding Skill (`skills/ja-agent/` & `SKILL.md`)

Install the official progressive-disclosure Ja `0.3.6` coding skill into Claude Code, Cursor, Codex,
Antigravity, Windsurf, or Cline:

```bash
npx skills add open-ja/ja
```

For single-file usage, copy [`SKILL.md`](SKILL.md) into `.agents/skills/ja-agent/SKILL.md` (or
`.claude/skills/ja-agent/SKILL.md`).

## Runtime & Concurrency Invariants

1. **Single-session serial, cross-session parallel** — zero `ThreadLocal` core state; explicit
   context propagation across JDK 21 virtual threads.
2. **Unified `RunEngine` & durable commands** — `STEER`, `FOLLOW_UP`, `PAUSE`, and `RESUME` persist
   atomically in the 5-table ACID WAL v2 schema (`ja_session_wal` / `ja_session_index`). Pre-run queues drain into `initialCheckpoint.queues()` at start;
   `enqueueCommand` rejects invalid `STEER`/`FOLLOW_UP` transactionally; `FinishRun(COMPLETED)`
   guards against newly arrived pending commands.
3. **Fail-closed authorization** — `AccessScope` separates `ALL` / `NONE` / `ONLY`; empty allowlists
   normalize to `NONE`.
4. **Durable tool batches & original order** — `RunCommit.PrepareToolBatch` persists `ToolIntent`
   rows before execution; `StopReason.LENGTH` never executes truncated calls.
5. **Distributed recovery & shared lease heartbeats** — `RunRecoveryScanner` uses startup jitter,
   unshuffled cursor pagination + per-page shuffle, and `FOR UPDATE SKIP LOCKED` on PostgreSQL and
   MySQL. `SegmentLease` shares a timer scheduler dispatching virtual-thread renewals with a
   single-flight guard.
6. **Self-contained 5-table WAL v2 storage & tool-output offload** — `ja-store-jdbc` stores
   attachments inline in `ja_session_attachment.payload_bytes` by default and oversized tool outputs
   in `ja_tool_output` via `JdbcToolOutputStore` (atomically cleaned up on
   `delete`/`purge`/`purgeArchivedSessionsBefore`). `ToolOutputStore` also supports
   `InMemoryToolOutputStore`, `LocalFileToolOutputStore`, and optional `BlobToolOutputStore` over a
   custom `AttachmentBlobStore`.
7. **Tree Session + CAS** — append-only entries; stale writes and expired fences fail cleanly with
   `SessionConflictException` (`A0409`).
8. **Bounded backpressure & redaction** — isolated per-subscriber bounded queues; SSE disconnects
   never cancel runs; serialized events recursively redact secrets.

## Building & Testing

JDK 21 and the bundled Maven Wrapper are all that is required for offline verification:

```bash
./mvnw --batch-mode clean verify
```

```powershell
.\mvnw.cmd --batch-mode clean verify
```

`verify` compiles all **18 Maven reactor projects / 17 child modules** (`--release 21`,
`-parameters`), runs unit tests, **Checkstyle**, **SpotBugs**, and **Maven Enforcer**, and builds
binary, `-sources.jar`, and `-javadoc.jar` artifacts.

### External PostgreSQL / MySQL / Redis Integration Tests

> **Warning:** JDBC integration tests drop and recreate the 5-table ACID WAL v2 schema
> (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment`, `ja_tool_output`)
> before every test method. Always target a **disposable** test database and pass
> `-Dja.jdbc.it.allowReset=true` explicitly.

```bash
# PostgreSQL 16 (use -Dja.jdbc.it.dialect=MYSQL for MySQL 8.4)
./mvnw --batch-mode -pl storage/ja-store-jdbc -am verify \
  -DskipUTs=true \
  -Dcheckstyle.skip=true \
  -Dspotbugs.skip=true \
  -Dmaven.javadoc.skip=true \
  -Dja.jdbc.it.allowReset=true \
  -Dja.jdbc.it.url=jdbc:postgresql://127.0.0.1:5432/ja_test \
  -Dja.jdbc.it.username=ja \
  -Dja.jdbc.it.password=ja_password \
  -Dja.jdbc.it.dialect=POSTGRESQL

# Redis 7
./mvnw --batch-mode -pl capabilities/ja-redis -am verify \
  -DskipUTs=true \
  -Dcheckstyle.skip=true \
  -Dspotbugs.skip=true \
  -Dmaven.javadoc.skip=true \
  -Dit.test=ExternalRedisIT \
  -Dja.redis.it.uri=redis://127.0.0.1:6379
```

## Continuous Integration & Release

- **CI** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs full `verify` on **Ubuntu,
  Windows, and macOS** with Temurin JDK 21, plus **PostgreSQL 16** and **MySQL 8.4** integration
  jobs covering `ExternalJdbcDatabaseIT` (`>= 10`), `ExternalJdbcSkillIT` (`>= 3`), and
  `ExternalMysqlSkillCollationIT` (`>= 1`) with `skipped == 0`.
- **Release** ([`.github/workflows/publish.yml`](.github/workflows/publish.yml)) gates on
  PostgreSQL 16, MySQL 8.4, and **Redis 7** (`ExternalRedisIT >= 1`, `skipped == 0`), verifies
  tag/POM alignment, stages and signs all modules once via `-Possrh`, verifies all **66** signed
  `.asc` files (`66` `.jar`/`.pom` + `66` `.asc` = `132` files total) with `gpg --verify` and
  SHA-256 manifests, builds and validates `central-bundle.zip`, uploads to Sonatype Central Portal,
  and publishes the GitHub Release.

## Documentation & Reference Application

- **Official documentation**: [https://open-ja.github.io/ja-docs/en/](https://open-ja.github.io/ja-docs/en/) (source: [`open-ja/ja-docs`](https://github.com/open-ja/ja-docs))
- **Reference application**: [`open-ja/ja-agent-demo`](https://github.com/open-ja/ja-agent-demo) (Spring Boot 3.5 + React 19 + SSE)
- **OpenJa ecosystem**: Core runtime of **[OpenJa](https://github.com/open-ja)**, alongside [`livekit-agents-java`](https://github.com/open-ja/livekit-agents-java), [`livekit-java`](https://github.com/open-ja/livekit-java), and [`llm-protocol-bridge`](https://github.com/open-ja/llm-protocol-bridge).
- **Legacy codebase**: Preserved on the [`old`](https://github.com/open-ja/ja/tree/old) branch.

## License

Copyright 2026 kongweiguang / Ja Contributors. Licensed under the
[Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) and [CHANGELOG](CHANGELOG.md).
