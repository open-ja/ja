<!-- @author kongweiguang -->

# Ja 0.3.6 Storage, Sandboxes, Capabilities & Testing

## 1. Storage Modules (`storage/`)

- **`ja-store-local`** (`io.github.kongweiguang.ja.store.local`):
  - `LocalStorageBundle.open(Path dataDir)` wires `sessions/` (`JsonlAgentStore`), `blobs/` (`LocalFileAttachmentBlobStore`), and `tool-outputs/` (`LocalFileToolOutputStore`).
  - `LocalPathHasher` uses single length-prefixed 64-char SHA-256 directories (`{sha256(len:tenant|len:user|len:session)}/`) to stay safe under Windows `MAX_PATH`.
- **`ja-store-jdbc`** (`io.github.kongweiguang.ja.store.jdbc`):
  - Clean-slate **12-table** schema (`ja_schema_version` + 11 store tables: `ja_session`, `ja_entry`, `ja_attachment`, `ja_operation`, `ja_run`, `ja_checkpoint`, `ja_tool_intent`, `ja_suspension`, `ja_suspension_item`, `ja_run_event`, `ja_run_command`).
  - Zero DB BLOB columns (`ja_attachment.storage_key VARCHAR(512) NOT NULL` only).
  - `ja_tool_intent` includes dedicated nullable `projected_result_json` and `NOT NULL tool_origin_json`; `ja_checkpoint` stores `(tenant_id, user_id, session_id, run_id, revision, payload_json, updated_at_ms)`.
  - Scalar `estimated_cost_currency` / `estimated_cost_amount` + `idx_ja_run_cost` on `ja_run`.
  - MySQL dialect targets **MySQL 8+** (`ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`, no MariaDB support); `FOR UPDATE SKIP LOCKED` on both `ja_session` and `ja_run` for PostgreSQL and MySQL.
  - Zero legacy `first_entry_id` migrations.
- **`ja-blob-s3`** (`io.github.kongweiguang.ja.blob.s3`):
  - `S3AttachmentBlobStore` (AWS SDK v2 `2.28.22` + `url-connection-client`) implementing `resolveStorageKey`, `deleteByPrefix`, SHA-256 integrity, and `maxObjectBytes` verification.

## 2. Sandbox Modules (`sandbox/`)

- **`ja-sandbox-core`** (`io.github.kongweiguang.ja.sandbox`): `SandboxProvider`, `SandboxExtension(provider)`, `LocalSandboxProvider.sandboxed(...)` / `.rooted(...)`, `ManagedSandboxProvider` (`destroyOnClose(boolean)`), and atomic `SandboxStateStore.putIfAbsent(...)` / `deleteIfMatches(...)`.
- **`ja-sandbox-docker`** (`io.github.kongweiguang.ja.sandbox.docker`): `DockerSandboxProvider`, `DockerSandboxBackend`, `DockerSecurityPolicy` (`--cap-drop=ALL`, `no-new-privileges`, `--pids-limit=256`, `network=none` default).
- **`ja-sandbox-k8s`** (`io.github.kongweiguang.ja.sandbox.k8s`): Fabric8 `6.13.4` `KubernetesSandboxProvider.create(...)` and `KubernetesSandboxBackend` (no `docker.sock` exposure).

## 3. Capability Modules (`capabilities/`)

- **`ja-skills`** (`io.github.kongweiguang.ja.skills`): Lazy `SKILL.md` catalog (`<= 16,384` chars injected), `read_skill` tool (`prunable = false`), `SkillScope`, `SkillsExtension.scoped(...)`, strict YAML frontmatter (`name`, `description`, optional `tags`, kebab-case `disable-model-invocation`).
- **`ja-skills-jdbc`** (`io.github.kongweiguang.ja.skills.jdbc`): Single-table `ja_skill` (`updated_at_ms BIGINT NOT NULL`), `JdbcSkillSchema.install(ds)` / `ddlScript(Dialect)`, `JdbcSkillSource`, separate `JdbcSkillWriter`.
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

`io.github.kongweiguang:ja-testkit:0.3.6` (`<scope>test</scope>`, package `io.github.kongweiguang.ja.testkit`) provides:
- `ScriptedModelScenario` (multi-turn tool-call scripts)
- `RecordingTool`, `ApprovalScenario`, `ManualClock`, `FaultInjectingStore`, `AgentEventAssertions`
- `StoreContract`, `RunCommandStoreContract`, `ExternalSuspensionStoreContract`
