<!-- @author kongweiguang -->

# Ja 0.3.7 Storage, Sandboxes, Capabilities & Testing

## 1. Storage Modules (`storage/`)

- **`ja-store-local`** (`io.github.kongweiguang.ja.store.local`):
  - `LocalStorageBundle.open(Path dataDir)` wires `sessions/` (`JsonlAgentStore`), `blobs/` (`LocalFileAttachmentBlobStore`), and `tool-outputs/` (`LocalFileToolOutputStore`).
  - `LocalPathHasher` uses single length-prefixed 64-char SHA-256 directories (`{sha256(len:tenant|len:user|len:session)}/`) to stay safe under Windows `MAX_PATH`.
- **`ja-store-jdbc`** (`io.github.kongweiguang.ja.store.jdbc`):
  - Self-contained **5-table ACID WAL v2** schema (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment`, `ja_tool_output`).
  - Attachments default to ACID inline `ja_session_attachment.payload_bytes` with no hidden local `blobs/` directory in JDBC mode.
  - Oversized tool outputs persist to `ja_tool_output` via standalone-capable `JdbcToolOutputStore` (starter auto-wiring requires `ja.agent.tool-output.offload.enabled=true`, default `false`), atomically cleaned up on `delete`/`purge`/`purgeArchivedSessionsBefore`.
  - MySQL dialect targets **MySQL 8+** (`ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`, no MariaDB support).
- **Custom external blob store SPI** (`ja-blob-s3` has been removed):
  - `ja-core`'s minimal `AttachmentBlobStore` SPI (plus `InMemoryAttachmentBlobStore`, `BlobToolOutputStore`, and `ja-store-local`'s `LocalFileAttachmentBlobStore`) remains available for hosts that explicitly supply a custom `AttachmentBlobStore` bean (e.g. OSS/MinIO/S3).

## 2. Sandbox Modules (`sandbox/`)

- **`ja-sandbox-core`** (`io.github.kongweiguang.ja.sandbox`): `SandboxProvider`, `SandboxExtension(provider)`, `LocalSandboxProvider.sandboxed(...)` / `.rooted(...)`, `ManagedSandboxProvider` (`destroyOnClose(boolean)`), and atomic `SandboxStateStore.putIfAbsent(...)` / `deleteIfMatches(...)`.
- **`ja-sandbox-docker`** (`io.github.kongweiguang.ja.sandbox.docker`): `DockerSandboxProvider`, `DockerSandboxBackend`, `DockerSecurityPolicy` (`--cap-drop=ALL`, `no-new-privileges`, `--pids-limit=256`, `network=none` default).
- **`ja-sandbox-k8s`** (`io.github.kongweiguang.ja.sandbox.k8s`): Fabric8 `6.13.4` `KubernetesSandboxProvider.create(...)` and `KubernetesSandboxBackend` (no `docker.sock` exposure).

## 3. Capability Modules (`capabilities/`)

- **`ja-skills`** (`io.github.kongweiguang.ja.skills`): Lazy `SKILL.md` catalog (`<= 16,384` chars injected), `read_skill` tool (`prunable = false`), `SkillScope`, `SkillsExtension.scoped(...)`, strict YAML frontmatter (`name`, `description`, optional `tags`, kebab-case `disable-model-invocation`), plus optional built-in JDBC skill support (`io.github.kongweiguang.ja.skills.jdbc.*`).
- **`ja-mcp`** (`io.github.kongweiguang.ja.mcp`): Streamable HTTP & stdio `McpExtension`, `StdioMcpClient`, `StreamableHttpMcpClient`, `McpServerConfig.http(id, uri)` / `McpServerConfig.builder(id, uri)...build()` (no 2-arg `new McpServerConfig(id, uri)` constructor; supports `.deferTools(true)` & `.trustReadOnlyAnnotations(false)` fail-closed), `McpToolAnnotations`, `McpEndpointPolicy`, `DispatchState` / `OUTCOME_UNKNOWN`, `onSnapshotChanged`.
- **`ja-protocol`** (`io.github.kongweiguang.ja.protocol`): Zero-framework pluggable wire adapters (`ProtocolAdapter`, `ProtocolAdapters.defaults()`, `ProtocolAdapterRegistry`, `ProtocolMediaPolicy.defaults()` with `allowRemoteMediaUrls = false` & 20 MiB inline cap, `ProtocolErrorPayload`) built on `WireEventTranslator`. All 5 adapters expose unified **`requestConverter()`** (`parse(String)` and `toRunRequest(Req)`):
  - `openai-chat` (`OpenAiChatProtocolAdapter`): `requestConverter()`, unnamed `DATA` + `[DONE]`, non-streaming supported.
  - `anthropic-messages` (`AnthropicMessagesProtocolAdapter`): `requestConverter()`, `NAMED_EVENT` (`event:`), no `[DONE]`, non-streaming supported.
  - `google-gemini` (`GeminiProtocolAdapter`): `requestConverter()`, unnamed `DATA`, no `[DONE]`, terminal-only `finishReason`, non-streaming supported.
  - `ag-ui` (`AgUiProtocolAdapter`): `requestConverter()`, unnamed `DATA`, no `[DONE]`, `COMMENT` heartbeat, streaming-only (`supportsNonStreaming() == false`).
  - `vercel-ai-sdk` (`AiSdkProtocolAdapter`): `requestConverter()`, mandatory `x-vercel-ai-ui-message-stream: v1` header, unnamed `DATA` + `[DONE]`, non-streaming supported.
- **`ja-observability`** (`io.github.kongweiguang.ja.observability`): `JaObservability.create(meterRegistry, observationRegistry, options)` (**37** low-cardinality Micrometer metrics + **7** `Observation` spans + optional `OtelExecutionTraceBridge`). Wire **both** `.middleware(obs)` and `.operationalMetrics(obs.metrics())`.
- **`ja-redis`** (`io.github.kongweiguang.ja.redis`): Jedis `5.2.0` cluster module:
  - `RedisOptions`: URI or host/port/TLS/password/prefix/pool/permitTTL config with redacted `toString()`.
  - `RedisLiveEventChannel`: Pub/Sub fan-out with `JedisPubSubBridge` (`disconnect()` + `onUnsubscribe` reconciliation + PING watchdog).
  - `RedisExecutionAdmission`: Redis server `TIME` Lua + `EVALSHA` distributed semaphore with O(1) `activeLocalRuns()` / `activeLocalTools()`.

## 4. Deterministic Testing (`ja-testkit`)

`io.github.kongweiguang:ja-testkit:0.3.7` (`<scope>test</scope>`, package `io.github.kongweiguang.ja.testkit`) provides:
- `ScriptedModelScenario` (multi-turn tool-call scripts)
- `RecordingTool`, `ApprovalScenario`, `ManualClock`, `FaultInjectingStore`, `AgentEventAssertions`
- `StoreContract`, `RunCommandStoreContract`, `ExternalSuspensionStoreContract`
