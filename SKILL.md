---
name: ja-agent
description: Expert Java 21 developer skill for the Ja backend AI Agent runtime framework (`io.github.kongweiguang:ja-*`, v0.3.7). Use when building, reviewing, or debugging Java 21 agents with `Ja`, `AgentRuntime`, `AgentSession`, `AgentRun`, `@JaTool`, Deferred Tool Search (`tool_search`, `ToolSearchOptions`, `Bm25ToolSearchStrategy`), `TurnContext.latestUserText()`, `WireEventTranslator`, `InputGuardrail`/`OutputGuardrail`/`ToolGuardrail`, `AgentMiddleware`, `RunState.PAUSED`, `EXTERNAL_CALL` and HITL `SuspensionBatch`, `OutputContract` structured output, multimodal attachments, sub-runs, WAL v2 durable commands (`ja_session_wal` / `ja_session_index`), `LocalStorageBundle`, 5-table ACID WAL v2 JDBC, MCP, `ja-protocol` (`ProtocolAdapter`, `ProtocolAdapters`, `ProtocolSseBridge`), `SKILL.md`, Local/Docker/Kubernetes Sandboxes, Micrometer/OTel observability, `ja-redis`, `ja-starter-common`, `ja-spring-boot-starter`, or `ja-solon-starter`.
license: Apache-2.0
metadata:
  framework: Ja
  language: Java 21+
  version: "0.3.7"
---

<!-- @author kongweiguang -->

# Ja Agent Framework Skill (v0.3.7)

> **Single-file edition.** For progressive-disclosure installs that load topic references on demand, use [`skills/ja-agent/`](skills/ja-agent/SKILL.md) via `npx skills add open-ja/ja`. Documentation: <https://open-ja.github.io/ja-docs/>.

Use this skill whenever writing, refactoring, or reviewing code built on **Ja** (`io.github.kongweiguang:ja-*`), a minimal, pure Java 21 backend AI Agent runtime inspired by Pi's dual-loop architecture.

---

## CRITICAL RULES — NEVER VIOLATE THESE

### NEVER

1. **NEVER create a new `AgentRuntime` per request.** Build one shared `AgentRuntime` at startup, call `drain(Duration)` then `close()` on shutdown, and open sessions per request via `runtime.openSession(sessionKey)`.
2. **NEVER hardcode API keys in `ModelRef` or source code.** `ModelRef` holds a `credentialId` (e.g. `"OPENAI_API_KEY"`, `"DEEPSEEK_API_KEY"`), never a secret. Resolve secrets via `CredentialResolver` (default `Credentials.fromEnvironment()`).
3. **NEVER mix vendor AI SDKs or Jackson 3.** Maven Enforcer bans `com.openai:*`, `com.anthropic:*`, and `tools.jackson.core:*` transitively. Ja pins **Jackson 2.19.4** behind `JsonCodec` and pure-JDK `Map<String, Object>` / `List<Object>` + `JsonMaps`.
4. **NEVER store session or tenant state in `ThreadLocal`.** Core execution runs across JDK 21 virtual threads; pass `SessionKey`, `ToolCallContext`, and `CancellationToken` explicitly.
5. **NEVER abort `AgentRun` on SSE disconnect or timeout.** Closing an SSE emitter only releases that subscriber.
6. **NEVER trust a client-supplied `sessionId` or `tenantId` alone.** Authorize ownership server-side first, then construct `new SessionKey(tenantId, userId, sessionId)`.
7. **NEVER skip `-parameters` when compiling `@JaTool` classes.** Without it, `parameter.getName()` erases to `arg0`, `arg1` (Spring Boot 3.x parent enables it automatically; standalone Maven, Solon, Gradle, and manual IDEA modules must enable it or annotate `@JsonProperty("...")`).
8. **NEVER switch `operationKey` after `C0409` (`RUN_ADMISSION_OUTCOME_UNKNOWN`).** Reconcile by querying the original `operationKey`.
9. **NEVER assume `store.requestCancel(...)` means terminal `CANCELLED`.** Check `CancelResult(runKey, state, newlyRequested, terminal)`.
10. **NEVER block on `run.result().join()` before answering a suspended HITL or `EXTERNAL_CALL` batch.**
11. **NEVER use removed `ja.agent.store.*` properties, removed `ja.agent.blob.s3.*` / `ja-blob-s3`, or old `ja-agent-*` artifact coordinates.** Use unified `ja.storage.*` (`mode: auto | jdbc | local | ephemeral`, priority `JDBC > LOCAL > EPHEMERAL`) and the `0.3.7` short coordinates (`ja-core`, `ja-store-jdbc`, `ja-store-local`, `ja-sandbox-*`, `ja-skills`, `ja-mcp`, `ja-protocol`, `ja-observability`, `ja-redis`, `ja-starter-common`, `ja-spring-boot-starter`, `ja-solon-starter`, `ja-testkit`).

### ALWAYS

1. Compile with `--release 21` and `-parameters` (no `--enable-preview`).
2. Import `io.github.kongweiguang:ja-bom:0.3.7` and supply an SLF4J binding (such as `logback-classic`) in the application.
3. Pass `RunRequest.builder().operationKey(...)` on user-facing write endpoints.
4. Split `POST /runs` (idempotent create, returns `runId`) from `GET /runs/{runId}/events` (reconnectable SSE with `Last-Event-ID`).
5. Treat `AccessScope` as fail-closed (`AccessScope.only(Set.of())` normalizes to `AccessScope.none()`).
6. Prefer **Java `Record`** for `@JaTool` object parameters and `OutputContracts.forRecord(id, MyRecord.class)` for structured output.
7. Use `ModelRef.mock(...)` or `ja-testkit` (`ScriptedModelScenario`) for deterministic, credential-free tests.

### API Pitfall Anti-Hallucination Checklist

| Wrong / Hallucinated / Legacy | Correct Ja 0.3.7 API |
| --- | --- |
| `ja-agent-core`, `ja-agent-store-jdbc`, `ja-agent-spring-boot-starter`, etc. | **`ja-core`**, **`ja-store-jdbc`**, **`ja-store-local`**, **`ja-sandbox-core`**, **`ja-sandbox-docker`**, **`ja-sandbox-k8s`**, **`ja-skills`**, **`ja-mcp`**, **`ja-protocol`**, **`ja-observability`**, **`ja-redis`**, **`ja-starter-common`**, **`ja-spring-boot-starter`**, **`ja-solon-starter`**, **`ja-testkit`** |
| `ja.agent.store.type=jdbc` / `ja.agent.store.*` | **`ja.storage.mode: jdbc`** (`auto` \| `jdbc` \| `local` \| `ephemeral`), **`ja.storage.local.dir`**, **`ja.storage.jdbc.auto-install-schema`** |
| `WorkspaceExtension` / `LocalWorkspaceProvider` / `DockerWorkspaceProvider` / `WorkspacePolicy` | **`SandboxExtension`**, **`LocalSandboxProvider`**, **`DockerSandboxProvider`**, **`KubernetesSandboxProvider`**, **`SandboxPolicy`** (`io.github.kongweiguang.ja.sandbox.*`) |
| `JaAgentHealthIndicator` / `JaAgentSolonPlugin` | **`io.github.kongweiguang.ja.spring.actuator.JaHealthIndicator`** / **`io.github.kongweiguang.ja.solon.JaSolonPlugin`** |
| `io.github.kongweiguang.ja.agent.store.jdbc.*` / `.store.local.*` / `.skills.*` / `.mcp.*` / `.protocol.*` / `.observability.*` / `.spring.*` / `.solon.*` / `.testkit.*` | Drop `.agent`: **`io.github.kongweiguang.ja.store.jdbc.*`**, **`.store.local.*`**, **`.sandbox.*`**, **`.skills.*`**, **`.mcp.*`**, **`.protocol.*`**, **`.observability.*`**, **`.redis.*`**, **`.starter.common.*`**, **`.spring.*`**, **`.solon.*`**, **`.testkit.*`** |
| `new McpServerConfig(id, uri)` (removed 2-arg ctor) | **`McpServerConfig.http(id, uri)`** or **`McpServerConfig.builder(id, uri)...build()`** (supports `.deferTools(boolean)` & `.trustReadOnlyAnnotations(boolean)`) |
| `AccessScope.fromLegacyAllowlist(...)` | **Removed.** Use **`AccessScope.all()`**, **`AccessScope.none()`**, **`AccessScope.only(ids)`** (empty set → `NONE`) |
| `.sessionStore(store)` | **`.store(store)`** on `AgentRuntime.Builder` |
| `new FileSystemSkillSource(Path.of("skills"))` | **`new FileSystemSkillSource("fs", Path.of("skills"))`** |
| `new PromptSection(name, content, order)` | **`new PromptSection(name, order, content)`** |
| `@JaParam(name = "city", description = "...")` | **`@JaParam(description = "...")`** (use `@JsonProperty("...")` to override name) |
| `updates.emitText("...")` | **`updates.onUpdate(ToolResult.text("..."))`** |
| `child.result().join().summary()` | **`child.result().toCompletableFuture().join().summaryText()`** |
| `OutputStrategyMode.NATIVE_SCHEMA` | **`OutputStrategyMode.NATIVE_JSON_SCHEMA`** |
| Overriding 2-arg `ModelProvider.stream(req, cancel)` | Override 3-arg **`stream(req, cancel, ModelEventSink)`** |
| `JdbcSkillSchema.ddlScript(JdbcDialect)` | `JdbcAgentSchema.ddlScript(JdbcDialect)` vs **`JdbcSkillSchema.ddlScript(Dialect)`** |
| `ja-blob-s3` / `JaS3BlobAutoConfiguration` / `JaBlobProperties` / `JaS3BlobProperties` / `ja.agent.blob.s3.*` | **Removed.** JDBC mode stores attachments inline in `ja_session_attachment.payload_bytes` and tool outputs in `ja_tool_output` (`JdbcToolOutputStore`). Supply a custom `AttachmentBlobStore` bean (e.g. OSS/MinIO/S3) if external blob storage is needed. |
| `ja_session` / `ja_run` / `ja_run_command` / `ja_run.first_entry_id` legacy schema / `reconcileOpenChildWaits()` startup scan | **Removed.** Self-contained 5-table ACID WAL v2 JDBC schema (`ja_session_wal` / `ja_session_index`); async `RunRecoveryScanner` handles recovery |
| Wiring only `.middleware(obs)` for live gauges | Wire **both** `.middleware(obs)` **and** `.operationalMetrics(obs.metrics())` |
| Keyless Ollama/vLLM leaving `credentialId` null | Call **`.withoutCredential()`** in Java or set **`ja.agent.model.anonymous: true`** in YAML |
| `ja.agent.redis.enabled=true` without `ja-redis` | **Fails fast at startup**; add `io.github.kongweiguang:ja-redis` to classpath |

---

## Maven Coordinates (v0.3.7)

Group ID for all modules: `io.github.kongweiguang`. Reactor: **18 Maven projects / 17 child modules** (including `ja-bom`) across 4 layers.

| Layer | Artifact ID | Root Package | Purpose |
| --- | --- | --- | --- |
| Core | `ja-bom` | — | BOM aligning all Ja modules |
| Core | `ja-ai` | `io.github.kongweiguang.ja.ai` | `ModelRef`, `Message`, `ImageContent` (inline base64 + HTTP(S) URL via `ImageUrlValidator`), `AttachmentLimits`, `OkHttpTransportOptions`, `ModelEventSink`, `JsonCodec`, 5 streaming adapters |
| Core | `ja-core` | `io.github.kongweiguang.ja.agent` | `Ja`, `AgentRuntime`, `AgentSession`, `RunEngine`, `@JaTool`, Deferred Tool Search (`ToolSearchOptions`, `Bm25ToolSearchStrategy`), `WireEventTranslator`, `TurnContext.latestUserText()`, `InputGuardrail`/`OutputGuardrail`/`ToolGuardrail`, `RunState.PAUSED`, `EXTERNAL_CALL`, `AccessScope`, `OffloadingToolOutputProjector`, minimal `AttachmentBlobStore` SPI (`InMemoryAttachmentBlobStore`), optional `BlobToolOutputStore`, `ReadToolOutputTool`, `InMemoryToolOutputStore`, `InMemoryAgentStore` |
| Core | `ja-testkit` | `io.github.kongweiguang.ja.testkit` | `ScriptedModelScenario`, `RecordingTool`, `ApprovalScenario`, `ManualClock`, `FaultInjectingStore`, `StoreContract`, `RunCommandStoreContract`, `ExternalSuspensionStoreContract` |
| Storage | `ja-store-local` | `io.github.kongweiguang.ja.store.local` | `LocalStorageBundle` (`sessions/`, `blobs/`, `tool-outputs/`), `LocalFileAttachmentBlobStore`, `LocalFileToolOutputStore`, single-hash 64-char SHA-256 dirs |
| Storage | `ja-store-jdbc` | `io.github.kongweiguang.ja.store.jdbc` | Self-contained 5-table ACID WAL v2 JDBC store (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment` inline `payload_bytes`, `ja_tool_output`) + standalone-capable `JdbcToolOutputStore` |
| Sandbox | `ja-sandbox-core` | `io.github.kongweiguang.ja.sandbox` | `SandboxProvider`, `SandboxExtension`, `LocalSandboxProvider`, `ManagedSandboxProvider` (`destroyOnClose`), atomic `SandboxStateStore` |
| Sandbox | `ja-sandbox-docker` | `io.github.kongweiguang.ja.sandbox.docker` | Docker CLI `DockerSandboxProvider`, `DockerSandboxBackend`, `DockerSecurityPolicy` |
| Sandbox | `ja-sandbox-k8s` | `io.github.kongweiguang.ja.sandbox.k8s` | Fabric8 `6.13.4` `KubernetesSandboxProvider`, `KubernetesSandboxBackend` |
| Capabilities | `ja-skills` | `io.github.kongweiguang.ja.skills` | `SkillsExtension`, `SkillCatalog`, `SkillScope`, `FileSystemSkillSource`, `ClasspathSkillSource`, optional built-in JDBC skill support (`io.github.kongweiguang.ja.skills.jdbc.*`) |
| Capabilities | `ja-mcp` | `io.github.kongweiguang.ja.mcp` | Streamable HTTP & stdio `McpExtension`, `McpServerConfig.withDeferTools(...)`, `McpEndpointPolicy`, `DispatchState`, `StdioMcpClient` |
| Capabilities | `ja-protocol` | `io.github.kongweiguang.ja.protocol` | Zero-framework `ProtocolAdapter`, `ProtocolAdapters`, `ProtocolAdapterRegistry`, `ProtocolMediaPolicy` (OpenAI Chat, Anthropic Messages, Gemini, AG-UI 1.0, Vercel AI SDK v1) |
| Capabilities | `ja-observability` | `io.github.kongweiguang.ja.observability` | `JaObservability` (37 Micrometer metrics + 7 `Observation` spans + optional `OtelExecutionTraceBridge`) |
| Capabilities | `ja-redis` | `io.github.kongweiguang.ja.redis` | Jedis `5.2.0` `RedisOptions`, `RedisLiveEventChannel`, `RedisExecutionAdmission` (server `TIME` Lua + `EVALSHA`) |
| Starters | `ja-starter-common` | `io.github.kongweiguang.ja.starter.common` | Shared `Ja*Properties` (23 classes), storage routing, and builder assembly |
| Starters | `ja-spring-boot-starter` | `io.github.kongweiguang.ja.spring` | Spring Boot `3.5.14` auto-config, `ja.storage.*`, `ja.agent.tool-search.*` / `protocol.*` / `context.contributor-timeout`, `JaHealthIndicator`, `AgentSseBridge` / `ProtocolSseBridge` |
| Starters | `ja-solon-starter` | `io.github.kongweiguang.ja.solon` | Solon `4.1.1` `JaSolonPlugin` mirroring Spring Boot 1:1, `solon-web-sse` `AgentSseBridge` / `ProtocolSseBridge` |

---

## Verified Quick Recipes

### 1. Standalone Runtime + `LocalStorageBundle`

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.Ja;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;

ModelRef model = ModelRef.openAi("deepseek-chat", "https://api.deepseek.com/v1", "DEEPSEEK_API_KEY")
        .withProvider("deepseek");

try (LocalStorageBundle local = LocalStorageBundle.open(Path.of("./ja-data"));
     AgentRuntime runtime = Ja.agent()
             .model(model)
             .store(local.agentStore())
             .toolOutputStore(local.toolOutputStore())
             .build()) {
    SessionKey key = new SessionKey("tenant-acme", "user-42", "session-001");
    AgentRun<String> run = runtime.openSession(key).start(RunRequest.<String>builder()
            .text("Summarize recent release changes.")
            .operationKey("req-2026-001")
            .build());
    AgentResult<String> result = run.result().toCompletableFuture().join();
    if (result.isSuccess() && result.finalMessage() != null) {
        System.out.println(result.finalMessage().text());
    }
}
```

### 2. Unified Starter YAML (`ja.storage.*` + Guardrails + Offload + Redis)

```yaml
ja:
  storage:
    mode: auto # auto | jdbc | local | ephemeral (JDBC > LOCAL > EPHEMERAL)
    local:
      dir: ./ja-data
    jdbc:
      auto-install-schema: false
  agent:
    model:
      api: openai-completions
      name: gpt-4.1-mini
      temperature: 0.2
    guardrail:
      enabled: false
      prompt-injection-enabled: true
      prompt-injection-mode: BLOCK
      pii-redaction-enabled: true
    tool-output:
      offload:
        enabled: false # gates auto-wiring of InMemory / LocalFile / JdbcToolOutputStore and offloading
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
      enabled: false # fails fast if true without ja-redis
      host: localhost
      port: 6379
      key-prefix: ja
      live-events-enabled: true
      admission-enabled: true
```

### 3. Durable Commands (`pause` / `resume`), `EXTERNAL_CALL` & JDBC

```java
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.store.jdbc.JdbcDialect;

JdbcAgentSchema.install(dataSource);
String ddl = JdbcAgentSchema.ddlScript(JdbcDialect.POSTGRESQL);
JdbcAgentStore store = new JdbcAgentStore(dataSource);

var pauseAck = session.pause(runId, "operator-alice", "manual check");
var resumeAck = session.resume(runId, "operator-alice", "continue");
```

Tools marked `ToolExecutionTarget.EXTERNAL` suspend with `SuspensionKind.EXTERNAL_CALL` so external clients or workers execute and return results through `session.submitSuspension(...)`.

### 4. Sandboxes, Skills, MCP, Observability & Redis

```java
import io.github.kongweiguang.ja.mcp.McpExtension;
import io.github.kongweiguang.ja.mcp.McpServerConfig;
import io.github.kongweiguang.ja.observability.JaObservability;
import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import io.github.kongweiguang.ja.observability.ObservabilityMiddleware;
import io.github.kongweiguang.ja.redis.RedisExecutionAdmission;
import io.github.kongweiguang.ja.redis.RedisLiveEventChannel;
import io.github.kongweiguang.ja.redis.RedisOptions;
import io.github.kongweiguang.ja.sandbox.SandboxExtension;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.local.LocalSandboxProvider;
import io.github.kongweiguang.ja.skills.SkillsExtension;
import io.github.kongweiguang.ja.skills.source.FileSystemSkillSource;

var sandbox = LocalSandboxProvider.sandboxed(Path.of(".ja-sandboxes"), SandboxPolicy.defaults());
var obs = JaObservability.create(meterRegistry, observationRegistry, JaObservabilityOptions.defaults());
// On AgentRuntime.Builder:
//   .extension(new SandboxExtension(sandbox))
//   .extension(new SkillsExtension(new FileSystemSkillSource("fs", Path.of("skills"))))
//   .extension(new McpExtension(McpServerConfig.http("docs", URI.create("https://mcp.example.com/mcp"))))
//   .middleware(obs)
//   .operationalMetrics(obs.metrics())
//   .liveEventChannel(new RedisLiveEventChannel(RedisOptions.defaults()))
//   .executionAdmission(new RedisExecutionAdmission(RedisOptions.defaults(), admissionPolicy))
```

### 5. Deferred Tool Search, `TurnContext.latestUserText()` & `ja-protocol`

```java
import io.github.kongweiguang.ja.agent.middleware.ContextContribution;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

// 1. Long-term memory / retrieval via TurnContext.latestUserText() + contributorTimeout
ContextContributor memory = (turnCtx, cancel) -> {
    String q = turnCtx.latestUserText().orElse("");
    return CompletableFuture.completedFuture(q.isEmpty() ? List.of()
            : List.of(new ContextContribution("memory", "Query: " + q, 50, 512, "mem")));
};

// 2. Enable Deferred Tool Search on AgentRuntime.Builder (pair with @JaTool(deferred = true, tags = ...) or McpServerConfig.withDeferTools(true))
//    .toolSearch(ToolSearchOptions.defaults())
//    .contributorTimeout(Duration.ofSeconds(3))

// 3. Wire ProtocolAdapter (openai-chat | anthropic-messages | google-gemini | ag-ui | vercel-ai-sdk)
ProtocolAdapterRegistry adapters = ProtocolAdapters.defaults();
ProtocolAdapter openAi = adapters.require("openai-chat");
// Stream via EventDelivery.open(runKey, cursor, sink, timeout, openAi.streamTranslator(ProtocolStreamOptions.defaults()))
// or via starter ProtocolSseBridge (sets x-vercel-ai-ui-message-stream: v1 for vercel-ai-sdk automatically).
```
