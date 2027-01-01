---
name: ja-agent
description: >
  Builds, reviews, and debugs Java 21 backend AI agents using the Ja framework (`io.github.kongweiguang:ja-*`, v0.3.7).
  Use when working with `Ja`, `AgentRuntime`, `AgentSession`, `AgentRun`, `@JaTool`, Deferred Tool Search (`ToolSearchOptions`, `Bm25ToolSearchStrategy`), `TurnContext.latestUserText()`, `WireEventTranslator`, `InputGuardrail`/`OutputGuardrail`/`ToolGuardrail`,
  `AgentMiddleware`, `ToolOrigin`, `RunState.PAUSED`, `EXTERNAL_CALL` and HITL `SuspensionBatch`, `OutputContract`,
  multimodal attachments, sub-runs, WAL v2 durable commands (`ja_session_wal` / `ja_session_index`), `LocalStorageBundle`, 5-table ACID WAL v2 JDBC, MCP, `ja-protocol` (`ProtocolAdapter`, `ProtocolAdapters`, `ProtocolSseBridge`), `SKILL.md`,
  Local/Docker/Kubernetes Sandboxes, Micrometer/OTel observability, `ja-redis`, `ja-starter-common`, `ja-spring-boot-starter`, or `ja-solon-starter`.
license: Apache-2.0
compatibility: Requires Java 21+ with the -parameters compiler flag. Works with Claude Code, Codex, Cursor, Antigravity, Windsurf, and Cline.
metadata:
  framework: Ja
  language: Java 21+
  version: "0.3.7"
  docs: https://open-ja.github.io/ja-docs/
---

<!-- @author kongweiguang -->

# Ja Agent Framework Skill (v0.3.7)

Follow these rules whenever generating, refactoring, or reviewing Java 21 code built on **Ja** (`io.github.kongweiguang:ja-*`). For full documentation, consult <https://open-ja.github.io/ja-docs/>.

## Critical Rules

### NEVER
1. **NEVER create a new `AgentRuntime` per request.** Build one shared `AgentRuntime` at startup, call `drain(Duration)` then `close()` on shutdown, and open sessions per request via `runtime.openSession(sessionKey)`.
2. **NEVER hardcode API keys in `ModelRef` or source code.** Pass a `credentialId` (e.g. `"OPENAI_API_KEY"`, `"DEEPSEEK_API_KEY"`) resolved via `CredentialResolver`.
3. **NEVER add vendor AI SDKs or Jackson 3.** Maven Enforcer bans `com.openai:*`, `com.anthropic:*`, and `tools.jackson.core:*` transitively. Ja pins **Jackson 2.19.4** behind `JsonCodec` and pure-JDK `Map<String, Object>` / `List<Object>` + `JsonMaps`.
4. **NEVER store session or tenant state in `ThreadLocal`.** Core execution runs on JDK 21 virtual threads; pass `SessionKey`, `ToolCallContext`, and `CancellationToken` explicitly.
5. **NEVER abort `AgentRun` on SSE disconnect or timeout.** Closing an SSE emitter only releases that subscriber.
6. **NEVER trust a client-supplied `tenantId` or `sessionId` alone.** Authorize ownership server-side first, then construct `new SessionKey(tenantId, userId, sessionId)`.
7. **NEVER omit `-parameters` when compiling `@JaTool` classes.** Without it, `parameter.getName()` erases to `arg0`, `arg1` (Spring Boot 3.x parent enables it automatically; standalone Maven, Solon, Gradle, and manual IDEA modules must enable it or annotate `@JsonProperty("...")`).
8. **NEVER switch `operationKey` after `C0409` (`RUN_ADMISSION_OUTCOME_UNKNOWN`).** Reconcile by querying the original `operationKey`.
9. **NEVER assume `store.requestCancel(...)` means terminal `CANCELLED`.** Check `CancelResult(runKey, state, newlyRequested, terminal)`.
10. **NEVER block on `run.result().join()` before answering a suspended HITL or `EXTERNAL_CALL` batch.**
11. **NEVER use removed `ja.agent.store.*` properties, removed `ja.agent.blob.s3.*` / `ja-blob-s3`, or legacy `ja-agent-*` artifact coordinates.** Use unified `ja.storage.*` (`auto | jdbc | local | ephemeral`, priority `JDBC > LOCAL > EPHEMERAL`) and the `0.3.7` short coordinates.

### ALWAYS
1. Compile with `--release 21` and `-parameters` (no `--enable-preview`).
2. Import `io.github.kongweiguang:ja-bom:0.3.7` for aligned module versions (and include an SLF4J binding such as `logback-classic` in the application).
3. Pass `RunRequest.builder().operationKey(...)` on user-facing write endpoints.
4. Split `POST /runs` (idempotent create, returns `runId`) from `GET /runs/{runId}/events` (reconnectable SSE with `Last-Event-ID`).
5. Treat `AccessScope` as fail-closed (`AccessScope.only(Set.of())` normalizes to `AccessScope.none()`).
6. Prefer **Java `Record`** for `@JaTool` object parameters and `OutputContracts.forRecord(id, MyRecord.class)` for structured output.
7. Use `ModelRef.mock(...)` or `ja-testkit` (`ScriptedModelScenario`) for deterministic, credential-free tests.

## API Pitfall Anti-Hallucination Checklist

| Wrong / Hallucinated / Legacy | Correct Ja 0.3.7 API |
| --- | --- |
| `ja-agent-core`, `ja-agent-store-jdbc`, `ja-agent-spring-boot-starter`, etc. | **`ja-core`**, **`ja-store-jdbc`**, **`ja-store-local`**, **`ja-sandbox-core`**, **`ja-sandbox-docker`**, **`ja-sandbox-k8s`**, **`ja-skills`**, **`ja-mcp`**, **`ja-protocol`**, **`ja-observability`**, **`ja-redis`**, **`ja-starter-common`**, **`ja-spring-boot-starter`**, **`ja-solon-starter`**, **`ja-testkit`** |
| `ja.agent.store.type=jdbc` / `ja.agent.store.*` | **`ja.storage.mode: jdbc`** (`auto` \| `jdbc` \| `local` \| `ephemeral`), **`ja.storage.local.dir`**, **`ja.storage.jdbc.auto-install-schema`** |
| `WorkspaceExtension` / `LocalWorkspaceProvider` / `DockerWorkspaceProvider` / `WorkspacePolicy` | **`SandboxExtension`**, **`LocalSandboxProvider`**, **`DockerSandboxProvider`**, **`KubernetesSandboxProvider`**, **`SandboxPolicy`** |
| `JaAgentHealthIndicator` / `JaAgentSolonPlugin` | **`io.github.kongweiguang.ja.spring.actuator.JaHealthIndicator`** / **`io.github.kongweiguang.ja.solon.JaSolonPlugin`** |
| `io.github.kongweiguang.ja.agent.store.jdbc.*` / `.skills.*` / `.mcp.*` / `.protocol.*` / `.observability.*` / `.spring.*` / `.solon.*` / `.testkit.*` | Drop `.agent`: **`.store.jdbc.*`**, **`.store.local.*`**, **`.sandbox.*`**, **`.skills.*`**, **`.mcp.*`**, **`.protocol.*`**, **`.observability.*`**, **`.redis.*`**, **`.starter.common.*`**, **`.spring.*`**, **`.solon.*`**, **`.testkit.*`** |
| `new McpServerConfig(id, uri)` (removed 2-arg ctor) | **`McpServerConfig.http(id, uri)`** or **`McpServerConfig.builder(id, uri)...build()`** (supports `.deferTools(boolean)` & `.trustReadOnlyAnnotations(boolean)`) |
| `AccessScope.fromLegacyAllowlist(...)` | **Removed.** Use **`AccessScope.all()`**, **`AccessScope.none()`**, **`AccessScope.only(ids)`** |
| `.sessionStore(store)` | **`.store(store)`** on `AgentRuntime.Builder` |
| `session.prompt(text, operationKey)` | **`session.start(RunRequest.builder().text(text).operationKey(opKey).build())`** |
| `StructuredAgentRun<T>` / `.structuredResult()` | **`AgentRun<T>`** / **`.result()`** (`CompletionStage<AgentResult<T>>`) |
| `agent.approval.*` / `pendingApprovals()` / `session.resume(...)` | **`agent.suspension.*`** / **`session.openSuspension(runId)`** / **`session.submitSuspension(...)`** (note `session.resume(runId, ...)` resumes a `PAUSED` run via 5-table ACID WAL v2 `ja_session_wal` / `ja_session_index`!) |
| `GuardrailDecision.Deny(reason, terminate)` / `.Ask(reason)` | **`Allow()`** / **`Deny(reason)`** / **`Transform(args)`** / **`AskApproval(reason, summary)`** / **`AskInput(title, desc, schema)`** |
| `sseBridge.bridge(run, 0, timeout)` / legacy numeric-cursor 4-arg `bridge(...)` | **`sseBridge.bridge(runKey, lastEventId, timeout)`** (3 args; nullable `String`) or 4-arg **`bridge(runKey, lastEventId, timeout, WireEventTranslator)`** for custom wire protocols |
| `new FileSystemSkillSource(Path.of("skills"))` | **`new FileSystemSkillSource("fs", Path.of("skills"))`** |
| `new PromptSection(name, content, order)` | **`new PromptSection(name, order, content)`** |
| `@JaParam(name = "city", description = "...")` | **`@JaParam(description = "...")`** (use `@JsonProperty("...")` to override name) |
| `updates.emitText("...")` | **`updates.onUpdate(ToolResult.text("..."))`** |
| `child.result().join().summary()` | **`child.result().toCompletableFuture().join().summaryText()`** |
| `OutputStrategyMode.NATIVE_SCHEMA` | **`OutputStrategyMode.NATIVE_JSON_SCHEMA`** |
| Overriding 2-arg `ModelProvider.stream(req, cancel)` | Override 3-arg **`stream(req, cancel, ModelEventSink)`** |
| `JdbcSkillSchema.ddlScript(JdbcDialect)` | `JdbcAgentSchema.ddlScript(JdbcDialect)` vs **`JdbcSkillSchema.ddlScript(Dialect)`** |
| `ja-blob-s3` / `JaS3BlobAutoConfiguration` / `JaBlobProperties` / `JaS3BlobProperties` / `ja.agent.blob.s3.*` | **Removed.** JDBC mode stores attachments inline in `ja_session_attachment.payload_bytes` and tool outputs in `ja_tool_output` (`JdbcToolOutputStore`). Supply a custom `AttachmentBlobStore` bean (e.g. OSS/MinIO/S3) if external blob storage is needed. |
| `ja_session` / `ja_run` / `ja_run_command` / `ja_run.first_entry_id` legacy schema / `reconcileOpenChildWaits()` startup scan | **Removed.** Self-contained 5-table ACID WAL v2 JDBC schema (`ja_session_wal` / `ja_session_index`); async `RunRecoveryScanner` |
| Wiring only `.middleware(obs)` for live gauges | Wire **both** `.middleware(obs)` **and** `.operationalMetrics(obs.metrics())` |
| Keyless local Ollama/vLLM leaving `credentialId` null | Call **`.withoutCredential()`** in Java or set **`ja.agent.model.anonymous: true`** in YAML |
| `ja.agent.redis.enabled=true` without `ja-redis` | **Fails fast at startup**; add `io.github.kongweiguang:ja-redis` |

## Maven Coordinates (v0.3.7)

Group ID: `io.github.kongweiguang`. Reactor: **18 Maven projects / 17 child modules** (including `ja-bom`) across 4 orthogonal layers.

| Layer | Artifact ID | Root Package | Purpose |
| --- | --- | --- | --- |
| Core | `ja-bom` | — | Bill of Materials aligning all Ja modules |
| Core | `ja-ai` | `io.github.kongweiguang.ja.ai` | `ModelRef`, `Message`, `ImageContent` (inline base64 + HTTP(S) URL via `ImageUrlValidator`), `AttachmentLimits`, `OkHttpTransportOptions`, `ModelEventSink`, `JsonCodec`, 5 adapters |
| Core | `ja-core` | `io.github.kongweiguang.ja.agent` | `Ja`, `AgentRuntime`, `AgentSession`, `RunEngine`, `@JaTool`, Deferred Tool Search (`tool_search`), `WireEventTranslator`, `TurnContext.latestUserText()`, guardrails, `PAUSED`, `EXTERNAL_CALL`, `AccessScope`, tool offload, minimal `AttachmentBlobStore` SPI (`InMemoryAttachmentBlobStore`), optional `BlobToolOutputStore`, `InMemoryToolOutputStore`, `InMemoryAgentStore` |
| Core | `ja-testkit` | `io.github.kongweiguang.ja.testkit` | `ScriptedModelScenario`, `RecordingTool`, `ApprovalScenario`, `ManualClock`, `FaultInjectingStore`, `StoreContract`, `RunCommandStoreContract`, `ExternalSuspensionStoreContract` |
| Storage | `ja-store-local` | `io.github.kongweiguang.ja.store.local` | `LocalStorageBundle` (`sessions/`, `blobs/`, `tool-outputs/`), `LocalFileAttachmentBlobStore`, `LocalFileToolOutputStore`, single 64-char SHA-256 dirs |
| Storage | `ja-store-jdbc` | `io.github.kongweiguang.ja.store.jdbc` | Self-contained 5-table ACID WAL v2 JDBC store (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment` inline `payload_bytes`, `ja_tool_output`) + standalone-capable `JdbcToolOutputStore` |
| Sandbox | `ja-sandbox-core` | `io.github.kongweiguang.ja.sandbox` | `SandboxProvider`, `SandboxExtension`, `LocalSandboxProvider`, `ManagedSandboxProvider` (`destroyOnClose`), atomic `SandboxStateStore` |
| Sandbox | `ja-sandbox-docker` | `io.github.kongweiguang.ja.sandbox.docker` | Docker CLI `DockerSandboxProvider`, `DockerSandboxBackend`, `DockerSecurityPolicy` |
| Sandbox | `ja-sandbox-k8s` | `io.github.kongweiguang.ja.sandbox.k8s` | Fabric8 `6.13.4` `KubernetesSandboxProvider`, `KubernetesSandboxBackend` |
| Capabilities | `ja-skills` | `io.github.kongweiguang.ja.skills` | Lazy `SKILL.md` catalog (`SkillsExtension`, `SkillScope`, `scoped(...)`, optional built-in JDBC skill support in `io.github.kongweiguang.ja.skills.jdbc.*`) |
| Capabilities | `ja-mcp` | `io.github.kongweiguang.ja.mcp` | Streamable HTTP / stdio MCP (`McpExtension`, `McpServerConfig.withDeferTools(...)`, `McpEndpointPolicy`, `DispatchState`, `StdioMcpClient`) |
| Capabilities | `ja-protocol` | `io.github.kongweiguang.ja.protocol` | Zero-framework `ProtocolAdapter`, `ProtocolAdapters`, `ProtocolMediaPolicy` (OpenAI Chat, Anthropic, Gemini, AG-UI 1.0, Vercel AI SDK v1) |
| Capabilities | `ja-observability` | `io.github.kongweiguang.ja.observability` | `JaObservability` (37 Micrometer metrics + 7 `Observation` spans + optional `OtelExecutionTraceBridge`) |
| Capabilities | `ja-redis` | `io.github.kongweiguang.ja.redis` | Jedis `5.2.0` `RedisOptions`, `RedisLiveEventChannel`, `RedisExecutionAdmission` (server `TIME` Lua + `EVALSHA`) |
| Starters | `ja-starter-common` | `io.github.kongweiguang.ja.starter.common` | Shared `Ja*Properties` (23 classes), storage routing, and builder assembly |
| Starters | `ja-spring-boot-starter` | `io.github.kongweiguang.ja.spring` | Spring Boot `3.5.14` auto-config, `ja.storage.*`, `ja.agent.tool-search.*` / `protocol.*` / `context.contributor-timeout`, `JaHealthIndicator`, `AgentSseBridge` / `ProtocolSseBridge` |
| Starters | `ja-solon-starter` | `io.github.kongweiguang.ja.solon` | Solon `4.1.1` `JaSolonPlugin` mirroring Spring Boot 1:1, `solon-web-sse` `AgentSseBridge` / `ProtocolSseBridge` |

## Mental Model

```text
AgentRuntime  (1 per app · shared · drainable: RUNNING -> DRAINING -> CLOSING -> CLOSED)
  └── AgentSession  (1 per SessionKey(tenantId, userId, sessionId) · serializes runs)
        └── AgentRun<T>  (state(), events(), result(), abort())
              └── EventStream<AgentEvent, AgentResult<T>>  (bounded replay + isolated subscribers)
```

## Reference Routing (Read On Demand)

| When you need... | Read this file |
| --- | --- |
| `-parameters` setup, `@JaTool` object params (`Record` vs POJO), Deferred Tool Search (`tool_search` / `Bm25ToolSearchStrategy`), `TurnContext.latestUserText()`, `ToolOrigin`, `InputGuardrail`/`OutputGuardrail`/`ToolGuardrail`, `OffloadingToolOutputProjector`/`BlobToolOutputStore`/`ReadToolOutputTool`, `OutputContracts`, `ModelRef`, `AccessScope`, `Tree Session`, multimodal, sub-runs | [`references/core-recipes.md`](references/core-recipes.md) |
| Unified `SuspensionBatch` (`APPROVAL`, `USER_INPUT`, `CHILD_WAIT`, `EXTERNAL_CALL`), `RunState.PAUSED`, WAL v2 durable commands (`ja_session_wal` / `ja_session_index`: `STEER`/`FOLLOW_UP`/`PAUSE`/`RESUME`), `CancelResult`, `RenewResult`, `RunRecoveryScanner`, `SegmentLease`, `C0409`, `drain()` | [`references/hitl-and-durability.md`](references/hitl-and-durability.md) |
| Spring Boot 3.5 / Solon 4.1 YAML (`ja.storage.*`, `ja.agent.tool-search.*`, `ja.agent.protocol.*`, `ja.agent.context.contributor-timeout`, `ja.agent.redis.*`, `ja.agent.guardrail.*`, `ja.agent.tool-output.offload.*`), split `POST /runs` + `GET /runs/{runId}/events` controllers, `ProtocolSseBridge`, `Last-Event-ID`, `JaHealthIndicator`, `JaSolonPlugin` | [`references/starters-and-sse.md`](references/starters-and-sse.md) |
| `LocalStorageBundle`, 5-table ACID WAL v2 JDBC, `JdbcToolOutputStore`, custom `AttachmentBlobStore` SPI, `SKILL.md` spec, `McpExtension`, `ja-protocol` (`ProtocolAdapter`, `ProtocolAdapters`, `WireEventTranslator`, `ProtocolMediaPolicy`), `LocalSandboxProvider`/`DockerSandboxProvider`/`KubernetesSandboxProvider`, `JaObservability`, `ja-redis`, `ja-testkit` | [`references/extensions-and-testing.md`](references/extensions-and-testing.md) |
| Complete `JaErrorCode` (`A0100`..`C0409`) HTTP status, retryability, and recovery table | [`references/error-codes.md`](references/error-codes.md) |
