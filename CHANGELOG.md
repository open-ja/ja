# Changelog

All notable changes to Ja are documented here. This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and uses semantic versioning.

<!-- @author kongweiguang -->

## [0.3.7] - 2027-01-01

Consolidates Ja into a pure-JDK JSON, 5-table ACID WAL v2 architecture (**18 Maven projects / 17 child modules, 66 signed artifacts**), unifies `ja_schema_meta` across `ja-store-jdbc` and `ja-skills`, adds SQL-pushed-down session index queries and automatic physical WAL compaction, introduces multimodal `ImageContent.url(...)`, consolidates **23** shared `Ja*Properties` via `ja-starter-common` with Spring configuration metadata and graceful drain lifecycle, and hardens security, SSRF, virtual-thread locking, and hot-path performance.

### Added

- **Unified schema metadata & physical WAL compaction (`ja-core`, `ja-store-jdbc`, `ja-skills`)**:
  - Replaced per-component schema tables with unified `ja_schema_meta (component VARCHAR(64) PK, schema_version INT, updated_at BIGINT)` shared across `agent-store` (v2) and `agent-skills`.
  - Expanded `ja_session_index` with `version`, `tip_entry_id`, `active_run_id`, and `metadata_json` columns plus five secondary indexes enabling SQL-pushed-down `listSessionSnapshots`, `listPendingWorkSessionIndex`, `listOpenSuspensionSessionIndex`, `listArchivedSessionIndexBefore`, and `listChildCandidateSessionIndex`.
  - Added automatic physical WAL compaction (`state-checkpoint`) in `StateMachineAgentStore`, single-pass WAL replay, PostgreSQL transaction-local `idle_in_transaction_session_timeout` + DB clock alignment, and `FOR UPDATE SKIP LOCKED` claim handling via `tryWithSessionLock`.
- **Self-contained 5-table ACID WAL v2 JDBC store & `JdbcToolOutputStore` (`ja-store-jdbc`)**:
  - Consolidated persistence onto 5 tables (`ja_schema_meta`, `ja_session_index`, `ja_session_wal`, `ja_session_attachment` with inline `payload_bytes`, `ja_tool_output`), removing external blob dependencies in JDBC mode while keeping custom `AttachmentBlobStore` beans supported.
- **Multimodal `ImageContent.url(...)` (`ja-ai`, `ja-protocol`)**:
  - Added external HTTP(S) image URL support across OpenAI Chat Completions, OpenAI Responses, Anthropic Messages, and `ja-protocol` with DNS-free syntactic SSRF validation (`ImageUrlValidator` / `ProtocolMediaGuard`) and query-string redaction in logs/SSE.
- **Starter metadata & operational lifecycle (`ja-starter-common`, `ja-spring-boot-starter`, `ja-solon-starter`)**:
  - Consolidated **23** shared `Ja*Properties` classes 1:1 across Spring Boot and Solon in `ja-starter-common`.
  - Added `META-INF/additional-spring-configuration-metadata.json` covering all 23 `Ja*Properties` classes (28 groups, 152 properties) with `SpringConfigurationMetadataContractTest`.
  - Extracted sanitized `JaHealthProbe` filtering `ja_schema_meta WHERE component = 'agent-store'` and emitting only ANSI `sqlState`/`errorCode` on errors.
  - Added graceful `AgentRuntime.drain(...)` lifecycle hooks (`JaRuntimeDrainLifecycle` in Spring Boot, `preStop()` in Solon) before SSE/store teardown.
  - Exposed `AgentSseBridge.activeConnectionCount()` and bound active SSE subscriptions and `ManagedSandboxProvider` / `DockerSandboxProvider` gauges automatically.
  - Added optional `ja.agent.redis.permit-renew-interval` (`JaRedisProperties`, `JaRedisSupport`, Solon `JaPropertiesBinder`).

### Changed

- **Pure-JDK JSON & architectural slimming (all 18 modules)**: Removed the custom `JsonValue` AST in favor of standard `Map<String, Object>` / `List<Object>` / `JsonMaps` backed by Jackson Databind; removed standalone `ja-blob-s3` and `ja-skills-jdbc` modules (folding optional JDBC skills support into `ja-skills`); removed redundant `ServiceLoader` SPIs (`ProviderRegistryFactory` / `DefaultProviderRegistryFactory` and `ToolObjectScanner`); updated Maven Central signature verification to **66** signed artifacts (`132` files).
- **Virtual-thread lock hardening & hot-path tuning (`ja-ai`, `ja-core`, `ja-mcp`, `ja-redis`, `ja-skills`)**: Replaced `synchronized` monitors with `ReentrantLock` / `Condition` in `DefaultAgentRun`, `AssistantMessageAccumulator`, `ExtensionRegistry`, `RedisLiveEventChannel`, `JedisPubSubBridge`, `SkillsExtension`, `FileSystemSkillSource`, `ClasspathSkillSource`, `McpExtension`, `StdioMcpTransport`, and `SegmentLease.renewNow()`; optimized hot paths (e.g., `AgentEventWireCodec` >2M ops/s, `JacksonJsonCodec` >250k ops/s).
- **JDBC InnoDB lock reduction & CI zero-skip split (`ja-store-jdbc`, CI)**: Lowered InnoDB writable transactions from `REPEATABLE READ` to `READ COMMITTED` inside `JdbcTransactions.execute(...)` and restored in `finally`; extracted PostgreSQL-only test into `ExternalPostgresDatabaseIT` so MySQL 8.4 and PostgreSQL 16 CI runs execute with zero skips.

### Fixed

- **Security, SSRF & schema validation (`ja-ai`, `ja-core`, `ja-mcp`, `ja-protocol`)**: Cleared default NetworkNT `SchemaLoaders` with fail-closed external denial and added a 256-entry LRU cache; rejected `$ref`/`$dynamicRef`/`$recursiveRef`/`$id`/`$schema` recursively in `AskUserTool`; blocked `.local`/`.internal`/dotless hostnames in `ImageUrlValidator`; unified `ProtocolMediaGuard` onto `ImageUrlValidator`; stripped sensitive headers on cross-origin redirects for caller-owned `OkHttpClient` instances; wired DNS-time SSRF validation into `OkHttpStreamableTransport`; expanded `SensitiveDataSanitizer` with `signature` keys, URL query secrets, and balanced JSON container redaction.
- **Local durability & cascade deletes (`ja-store-local`)**: `LocalStorageBundle` cascades session delete/purge to blobs and tool outputs; added symmetric 50 MiB attachment limit, SHA-256 read verification, Windows racy-clean cache hardening, and recursive temp-file orphan cleanup.
- **Core, AI, protocol, sandbox & observability fixes**: Fixed `PrepareToolsPhase` non-`ask_user` `InputSubmission` overlay + schema re-validation; enforced monotonic `leaseUntil` in `RunTransitionRules.evaluateRenew`; capped `ReadToolOutputTool` slices at 64 KiB UTF-8; avoided triple `split("\\R", -1)` in `OffloadingToolOutputProjector`; hashed `stableToolPrefixCount` & `forwardChildLiveEvents` in `RunFingerprints`; made `GoogleGeminiProvider.sanitizeSchema` context-aware with nullable union conversion; skipped bridge/synthetic methods in `ReflectiveToolRegistrar`; rejected `@JaParam(required=false)` on primitives; fixed `OpenAiCompletionsProvider` tool call `id` extraction; dispatched `turn.started`/`turn.end` and replayed `tool.execution_end` in `ja-protocol` stream sessions; wired `onTaint` into `DockerSandboxFiles`; offloaded blocking sandbox tool calls to virtual threads; cached `DistributionSummary` in `MicrometerAgentMetrics` and aligned `user_input`/`mixed` observation tags.

## [0.3.6] - 2026-12-30

Adds the zero-framework `ja-protocol` multi-protocol adapter module (expanding the reactor to 19 Maven projects / 18 child modules and 70 signed Maven Central artifacts), adds Deferred Tool Search (`tool_search` / BM25), pluggable `WireEventTranslator` delivery, `TurnContext.latestUserText()` / `contributorTimeout`, 25 mirrored `Ja*Properties` classes across Spring Boot & Solon, and hardens JDBC storage, event delivery, Redis admission, and MCP tool annotations.

### Added

- **Pluggable multi-protocol wire adapter module (`capabilities/ja-protocol`)**:
  - Added `io.github.kongweiguang:ja-protocol` (`io.github.kongweiguang.ja.protocol`) with zero web-framework dependencies, bringing the reactor to **19 Maven projects / 18 child modules**.
  - Provides `ProtocolAdapter`, `ProtocolAdapterRegistry`, `ProtocolAdapters`, `ProtocolMediaPolicy`, `ProtocolMediaGuard`, and `ProtocolErrorPayload` supporting **OpenAI Chat Completions** (`openai-chat`), **Anthropic Messages** (`anthropic-messages`), **Google Gemini** (`google-gemini`), **AG-UI 1.0** (`ag-ui`), and **Vercel AI SDK UI Message Stream v1** (`vercel-ai-sdk`), with unified `requestConverter()` (`parse(String)` / `toRunRequest(...)`) across all 5 adapters.
- **Deferred Tool Search, pluggable wire delivery & external memory hooks (`ja-core`, `ja-ai`, `ja-mcp`)**:
  - Added `@JaTool(deferred = true, tags = ...)`, `ToolFlags.deferred` / `tags`, `ToolSearchOptions`, `ToolSearchStrategy`, pure-JDK field-weighted `Bm25ToolSearchStrategy` (camelCase/snake_case + CJK unigram/bigram tokenization and DAG-memoized schema indexing), built-in `ToolSearchTool` (`tool_search`), zero-DDL `RunCheckpoint.discoveredTools` persistence, fail-closed `AccessScope` intersection, and Prompt Cache prefix anchoring (`stableToolPrefixCount` in `AnthropicMessagesProvider`).
  - Added `WireEventTranslator`, `WireTranslationSession`, `WireSessionContext` (with `WireHistoryLookup`), `WireCompletionContext`, `WireFrame.Kind` (`NAMED_EVENT`, `DATA`, `RAW_DATA`, `COMMENT`), and 5-arg `EventDelivery.open(..., WireEventTranslator)`.
  - Added `TurnContext.turnInputMessages()` / `latestUserText()` and configurable `AgentRuntime.Builder.contributorTimeout(Duration)` (`ja.agent.context.contributor-timeout`).
  - Upgraded `McpServerConfig` to `McpServerConfig.http(id, uri)` / `McpServerConfig.builder(id, uri)` (with `.deferTools(boolean)` and `.trustReadOnlyAnnotations(boolean)`), plus `McpToolAnnotations` parsing in `ja-mcp`.
- **Starter auto-configuration & `ProtocolSseBridge` (`ja-spring-boot-starter`, `ja-solon-starter`)**:
  - Added `ja.agent.tool-search.*` (`JaToolSearchAutoConfiguration`), `ja.agent.context.contributor-timeout` (`JaContextProperties`), and `ja.agent.protocol.*` (`JaProtocolAutoConfiguration`, `ProtocolSseBridge` without forcing default HTTP routes), bringing both Spring Boot and Solon starters to **25** `Ja*Properties` classes mirrored 1:1.

### Changed

- **Clean-slate JDBC schema & index hardening (`ja-store-jdbc`)**: MySQL dialect targets **MySQL 8+** (`ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`, no MariaDB support); `ja_tool_intent` includes dedicated nullable `projected_result_json` and `NOT NULL tool_origin_json`; `ja_checkpoint` stores `(tenant_id, user_id, session_id, run_id, revision, payload_json, updated_at_ms)`.
- **Removed legacy MCP constructor (`ja-mcp`)**: Removed legacy 2-arg `McpServerConfig(id, uri)` in favor of `McpServerConfig.http(id, uri)` and `McpServerConfig.builder(id, uri)`.
- **Release CI (`publish.yml`)**: Updated Maven Central signature verification to **70** signed artifacts (`70` `.jar`/`.pom` + `70` `.asc` = `140` files) and restored the `mysql-it` job key after `redis-it`.

### Fixed

- **Event delivery, cursor tracking & extension collision hardening (`ja-core`, `ja-redis`, starters)**: Fixed `EventDelivery` settled-state TOCTOU race and continuous mid-stream sequence gap detection (`DeliverySequenceTracker`), tracked all 31 `AgentEvent` milestones in `DefaultAgentRun`, prevented external-attachment decoding failure in `PrepareTurnPhase` via `MessageCodec.fromJsonWithoutAttachments`, rejected dynamic MCP collisions against base tools/prompt sections in `ExtensionRegistry`, fixed `RedisExecutionAdmission.acquireLease` cold-start timeout false positive, aligned Spring & Solon `AgentSseBridge` header ordering / `WireFrame.Kind` / timeout completion, and eliminated empty streams when fast models finish before SSE attach via `WireHistoryLookup`.
- **Async event stream drain test stability (`ja-core`)**: Awaited async event stream drain before closing test subscribers.

## [0.3.5] - 2026-12-29

Reorganizes Ja into a 4-layer, 18-project (17 child module) Maven architecture with clean short coordinates, adds local/S3 storage, Kubernetes sandbox, and Redis cluster modules, completes built-in guardrails, tool-output offloading, `PAUSED`/`EXTERNAL_CALL`, and hardens distributed execution and persistence.

### Added

- **4-layer module architecture & new companion modules**:
  - `storage/ja-store-local` (`io.github.kongweiguang.ja.store.local`): `LocalStorageBundle` unifying `JsonlAgentStore` (`sessions/`), `LocalFileAttachmentBlobStore` (`blobs/`), and `LocalFileToolOutputStore` (`tool-outputs/`) with single-hash 64-char SHA-256 partition directories (`LocalPathHasher`, Windows `MAX_PATH`-safe).
  - `storage/ja-blob-s3` (`io.github.kongweiguang.ja.blob.s3`): S3-compatible `S3AttachmentBlobStore` (AWS SDK v2 `2.28.22` + `url-connection-client`) with `resolveStorageKey`, `deleteByPrefix`, SHA-256 integrity, and `maxObjectBytes` verification.
  - `sandbox/ja-sandbox-k8s` (`io.github.kongweiguang.ja.sandbox.k8s`): Fabric8 `6.13.4` `KubernetesSandboxProvider` and `KubernetesSandboxBackend` for isolated Pod sandboxes without `docker.sock` exposure.
  - `capabilities/ja-redis` (`io.github.kongweiguang.ja.redis`): Optional Jedis `5.2.0` cluster module providing `RedisOptions`, `RedisLiveEventChannel` (`JedisPubSubBridge` with `disconnect()`, `onUnsubscribe` reconciliation, and PING watchdog), and `RedisExecutionAdmission` (Redis server `TIME` Lua + `EVALSHA` distributed semaphore with O(1) `activeLocalRuns()` / `activeLocalTools()`).
- **Durable active-run control commands, `PAUSED` & `EXTERNAL_CALL` (`ja-core`, `ja-store-jdbc`, `ja-testkit`)**:
  - Added `ja_run_command` table and `RunCommand` / `RunCommandKind` (`STEER`, `FOLLOW_UP`, `PAUSE`, `RESUME`) / `RunCommandAck`, `RunState.PAUSED`, `SuspensionKind.EXTERNAL_CALL` (`ToolExecutionTarget.EXTERNAL`), and `AgentSession.pause(...)` / `resume(...)`.
  - Pre-run queues drain into `initialCheckpoint.queues()` at start; `enqueueCommand` rejects invalid `STEER`/`FOLLOW_UP` transactionally with zero orphan rows; `AdvancePhase` consumes command IDs atomically; `FinishRun(COMPLETED)` guards against newly arrived pending `STEER`/`FOLLOW_UP`.
  - Added `RunCommandStoreContract` and `ExternalSuspensionStoreContract` in `ja-testkit`.
- **Built-in guardrails & stateless tool-output offloading (`ja-core`, starters)**:
  - Added `InputGuardrail` / `OutputGuardrail` with `PromptInjectionGuardrail`, `PiiRedactionGuardrail`, and `ContentLengthGuardrail` (`ja.agent.guardrail.*`).
  - Added `OffloadingToolOutputProjector`, `ReadToolOutputTool`, and 100% stateless `BlobToolOutputStore` backed by `AttachmentBlobStore.resolveStorageKey` and `deleteByPrefix` (`ja.agent.tool-output.offload.*`).
- **Complete stdio MCP client & dynamic versioned `RunProfile` (`ja-mcp`, `ja-core`)**:
  - Added `StdioMcpClient`, `McpServerConfig.stdio(...)`, `McpExtension.stdio(...)`, `McpProtocolOperations` / `McpExchange`, `environmentFingerprint()`, generation-bound `StdioSession` handshakes, and restart tool-schema drift checks.
  - Added `RunProfileResolver`, `InMemoryRunProfileRegistry`, `ProfileCeiling`, three-state fail-closed `AccessScope` (`ALL` / `NONE` / `ONLY`), and `ApprovalConstraints`.
- **Unified starter properties & Redis auto-configuration (`ja-spring-boot-starter`, `ja-solon-starter`)**:
  - Added unified `ja.storage.*` (`mode: auto | jdbc | local | ephemeral`, priority `JDBC > LOCAL > EPHEMERAL`, `local.dir`, `jdbc.auto-install-schema`), `ja.agent.redis.*` (fails fast when `enabled=true` and `ja-redis` is absent), `ja.agent.guardrail.*`, `ja.agent.tool-output.offload.*`, and `ja.agent.blob.s3.*` mirrored 1:1 across Spring Boot (22 `Ja*Properties` classes) and Solon (`JaSolonPlugin`).

### Changed

- **Clean-slate short coordinates & orthogonal root packages**: Renamed modules from `ja-agent-*` to `ja-core`, `ja-store-local`, `ja-store-jdbc`, `ja-blob-s3`, `ja-sandbox-core`, `ja-sandbox-docker`, `ja-sandbox-k8s`, `ja-skills`, `ja-skills-jdbc`, `ja-mcp`, `ja-observability`, `ja-redis`, `ja-spring-boot-starter`, `ja-solon-starter`, and `ja-testkit` with exclusive root packages (`io.github.kongweiguang.ja.*`) and zero split-packages.
- **Clean-slate 12-table zero-BLOB JDBC schema (`ja-store-jdbc`)**: `ja_attachment` stores `storage_key VARCHAR(512) NOT NULL` only (zero DB BLOBs); `ja_run` uses scalar `estimated_cost_currency` / `estimated_cost_amount` + `idx_ja_run_cost`; `FOR UPDATE SKIP LOCKED` enabled on both `ja_session` and `ja_run` for PostgreSQL and MySQL; removed legacy `first_entry_id` migrations.
- **JDBC skills schema (`ja-skills-jdbc`)**: Added `updated_at_ms BIGINT NOT NULL` to `ja_skill`.
- **Removed legacy configuration & APIs**: Removed `ja.agent.store.*`, `OBSOLETE_ROUTING_PROPERTIES`, `AccessScope.fromLegacyAllowlist`, and synchronous startup session scans (`reconcileOpenChildWaits()` on boot).
- **Distributed sandbox hardening (`ja-sandbox-core`)**: Added `ManagedSandboxProvider.Builder.destroyOnClose(boolean)` and atomic `SandboxStateStore.putIfAbsent(...)` / `deleteIfMatches(...)`.
- **Release CI (`publish.yml`)**: Added **Redis 7** `ExternalRedisIT` gate (`>= 1`, `skipped == 0`) and updated Maven Central signature verification to **66** signed artifacts (`66` `.jar`/`.pom` + `66` `.asc` = `132` files).

### Fixed

- **Distributed recovery & lease heartbeat scaling (`ja-core`)**: `RunRecoveryScanner` adds startup jitter, unshuffled cursor pagination with per-page shuffle, and `SKIP LOCKED` claim safety. `SegmentLease` shares a timer scheduler dispatching virtual-thread renewals with a single-flight guard.
- **Abstract O(1) local admission counts (`ja-core`, `ja-redis`)**: Made `ExecutionAdmission.activeLocalRuns()` and `activeLocalTools()` abstract so `drain()` and health checks never block on remote brokers.
- **MCP JSON-RPC envelope & stdio generation safety (`ja-mcp`)**: Unified validation via `McpResponseDecoder.decodeEnvelope(...)`, eliminated subprocess generation-swap races, and dispatched `tools/list_changed` off the stdout reader thread.
- **Fail-closed authorization & sub-run event relay (`ja-core`)**: Normalized empty `AccessScope.only(Set.of())` to `NONE`, routed relayed sub-run events through `observeRun`, and enforced runtime `ApprovalArgumentProjector` redaction floors.
- **Cross-node `ja_run_command` consistency (`ja-core`, `ja-store-jdbc`, `ja-store-local`)**: Prevented orphan command rows on invalid state, guarded `FinishRun(COMPLETED)` against racing `STEER`/`FOLLOW_UP`, and kept `BlobToolOutputStore` 100% stateless.

## [0.3.4] - 2026-12-24

Closes the stdio MCP client lifecycle and decouples shared `AgentRuntime` infrastructure from dynamic, versioned `RunProfile` definitions with strict authorization ceilings.

### Added

- **Complete stdio MCP client & shared protocol layer (`ja-agent-mcp`)**: Added `StdioMcpClient` (`McpClient`, `McpResourceClient`, `McpPromptClient`) with OWNED/BORROWED transport constructors, `McpServerConfig.stdio(...)` generating safe percent-encoded opaque `stdio:<id>` URIs, `McpExtension.stdio(...)` (`ResourceOwnership.OWNED`), `McpClient.environmentFingerprint()`, `StdioMcpTransport.environmentFingerprint()` (deterministic length-prefixed SHA-256 over transport type, argv, normalized workdir, env keys + hashed values, and optional `environmentRevision`), shared composition helpers `McpProtocolOperations` / `McpExchange`, and generation-bound `StdioSession` with single-flight per-generation handshakes and restart tool-schema drift checks.
- **Dynamic versioned `RunProfile` & strict ceilings (`ja-agent-core`)**: Added `RunProfileResolver` SPI, `InMemoryRunProfileRegistry` (atomic immutable snapshots, per-`(scope, profileId, version)` immutability, historical recovery retention, and tenant revocation tombstones), `ProfileCeiling` (AND-composed model policy, explicit tool/MCP scopes, budget, `maxTurns`, and approval constraints), three-state `AccessScope` (`ALL` / `NONE` / `ONLY`), declarative `ApprovalConstraints` with `ApprovalPolicy.tighten(ApprovalConstraints)`, pure-dynamic `AgentRuntime` mode (no static model/profile required when `profileResolver` is supplied), and scoped `AgentRuntime.validateProfile(SessionKey, String)` / `describeProfile(SessionKey, String)`.

### Changed

- Extended `RunProfile`, `RunProfileSnapshot`, `RunFingerprints`, and `StoreRecordCodec` (zero JDBC DDL changes; backward-compatible v2/v3 JSON decoding and fingerprint matching) with `version`, `toolScope`, `mcpServerScope`, `contextPolicy`, `approvalConstraints`, `maxTurns`, and `fingerprintVersion`.
- `RecoveryValidator` now independently validates pinned historical profile definitions and active authorization/ceilings (failing closed when revoked or deleted) and returns non-terminal `PROFILE_RESOLVER_UNAVAILABLE` on transient retryable resolver failures.
- `DefaultSubRunExecutor` resolves child profiles through `RunProfileResolver` with `SessionKey`, preserves real profile versions, and inherits/tightens parent `AccessScope`, `ApprovalConstraints`, `ContextPolicy`, `maxTurns`, `RunBudget`, and `ProfileCeiling`.
- `StreamableHttpMcpClient`, `McpEndpointPolicy`, and HTTP-default `McpExtension` constructors now fail fast with clear `INVALID_ARGUMENT` diagnostics when given opaque `stdio:` URIs.

### Fixed

- Unified JSON-RPC envelope validation and canonical ID matching across HTTP and stdio MCP transports via `McpResponseDecoder.decodeEnvelope(...)` (preventing padded ids like `"01"` from colliding with `1`), mapping pre-execution protocol rejections (`-32700`, `-32600`, `-32601`, `-32602`) to `definitiveRejection = true` and server/internal/unknown codes (`-32603`, `-32000..-32099`) to `OUTCOME_UNKNOWN`.
- Eliminated the generation-swap race in `StdioMcpTransport` by restricting subprocess spawning exclusively to `acquireSession()`, isolating single-flight handshake cancellation from peer waiters, keeping pagination pinned to one generation, verifying tool schema digests before post-restart `tools/call`, and dispatching `tools/list_changed` notifications asynchronously off the stdout reader thread.
- Eliminated empty-set allowlist privilege escalation via three-state `AccessScope`, removed silent `resolveProfileOrDefault` recovery fallbacks in `AgentSession`, enforced the runtime `ApprovalArgumentProjector` redaction floor in `ToolBatchPreflight` (guardrail `AskApproval` supplies only reason), propagated per-run `effectiveApprovalPolicy` / `effectiveContextPolicy` / `effectiveMaxTurns` across `RequestPlanner`, `RunEngine` (including budget reservation), `ToolBatchPreflight`, `ToolBatchExecutor`, and durable abort, and decoupled caller-request fingerprints so `operationKey` retries survive profile hot-updates.

## [0.3.3] - 2026-12-24

Unified architecture and production-hardening release across runtime lifecycle, durable storage, protocol-first model routing, authoritative event delivery, extensions, starters, and release CI.

### Added

- **Runtime lifecycle & governance**: Added `RuntimeState` (`RUNNING`, `DRAINING`, `CLOSING`, `CLOSED`), two-phase graceful `AgentRuntime.drain(Duration)` returning `DrainResult`, internal `RunDispatcher` / `ExecutionSegment` / `RunReconciler` / `StoredRunResultResolver`, `ExecutionAdmissionController.tryAcquireRun(String)` with wait-aware reference-counted tenant cleanup, bounded `PendingQueuePolicy` (default `64` items / `2 MiB`), `CostPolicy` (`TRACK_IF_AVAILABLE`, `REQUIRE_PRICING`) with reservation-phase `BudgetTracker.reserveModel` / `reserveTools`, `RunFingerprints`, `AgentSession.startWithProfileDefaults(ProfileRunRequest)`, and `JaErrorCode.RUN_ADMISSION_OUTCOME_UNKNOWN` (`C0409`).
- **Durable cancellation, cursors & schema versioning**: Added `CancellationIntent`, `CancelRequest`, `CancelResult`, `LeaseStatus` (`RENEWED`, `CANCEL_REQUESTED`, `FENCE_LOST`), `RenewResult`, `RunStatus`, `RecoveryCursor`, `DueSuspensionCursor`, and `RetentionBatchResult`; extended `RunExecutionStore` (`renew -> RenewResult`, `requestCancel`, `findRunStatuses`, `findRecoverable(..., RecoveryCursor)`), `SuspensionStore` (`findDue(..., DueSuspensionCursor)`), `SessionMaintenanceStore` (`purgeArchivedSessionsBefore(Instant, int)`), `CommitResult.appendedEvents`, and `SubRunExecutor.cancelChild -> CancelResult`. Added `ja_schema_version` (`component='agent-store'` / `'agent-skills'`, `schema_version=1`), `JdbcAgentSchema.ddlScript(JdbcDialect)`, `JdbcSkillSchema.ddlScript(Dialect)`, and unified `StoreContract` in `ja-agent-testkit`.
- **AI transport, streaming & retry contracts**: Added `ModelEventSink` with 3-arg `ModelProvider.stream(CompletionRequest, CancellationToken, ModelEventSink)` (2-arg default delegates to `ModelEventSink.noop()`), `OkHttpTransportOptions` (defaults `10s / 120s / 30s / null / 128 / 64 / 16 / 5m`), `RetryPolicy.evaluate(RetryContext) -> RetryDecision` (honoring `maxRetryAfterWait`, injected jitter, and remaining deadline), and nullable `ToolCall.thoughtSignature` for protocol replay without leaking to user SSE.
- **Authoritative event delivery**: Added `DeliveryMode` (`REPLAY`, `LIVE`), `LiveRunEvent(runKey, streamEpoch, liveSequence, journalCursor, event)`, `JournalCatchUpCoordinator`, and `EventDeliveryOptions(subscriberBufferSize, replayPageSize, journalPollInterval, heartbeatInterval, maxSubscriptionLifetime)`.
- **Security, isolation & observability**: Added sealed `ToolOrigin` (`Local`, `Extension`, `Mcp`) via `AgentTool.origin()`, MCP `DispatchState` (`NOT_SENT`, `MAY_HAVE_BEEN_SENT`, `RESPONSE_RECEIVED`), `McpTransportException`, `McpEndpointPolicy`, `McpExtension.onSnapshotChanged(Runnable)`, `WorkspacePolicy.maxScannedEntries` (`DEFAULT_MAX_SCANNED_ENTRIES = 10_000`), `DockerSecurityPolicy` (`--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--pids-limit=256`, bounded tmpfs for `readOnlyRootfs`, `ja.namespace` / `ja.owner` labels), `SkillsExtension.onSnapshotChanged(Runnable)`, `OtelExecutionTraceBridge` auto-configuration across virtual threads, and 7 low-cardinality Micrometer operational metrics (`ja.agent.lease.renew.failures`, `ja.agent.recovery.scan.duration`, `ja.agent.recovery.backlog`, `ja.agent.admission.wait`, `ja.agent.sse.subscriptions.active`, `ja.agent.mcp.sessions.active`, `ja.agent.sandbox.containers.active`).
- **Starter & release hardening**: Added `ModelRouteResolver` (protocol + canonical official origin), `ja.agent.model.anonymous` and `ja.agent.compaction.summary.model-anonymous` (Spring Boot & Solon keyless local-endpoint flags, rejecting contradictory inline keys or explicit `credential-id`), `ja.agent.store.type=jdbc` with `auto-install-schema=false` default, tri-state `Boolean autoRecovery` (defaults to `true` for `StoreType.JDBC`, `false` otherwise), `model.temperature`, `http.*`, `sse.max-timeout`, `pending-queue.*`, `budget.cost-policy`, and Spring Actuator `JaAgentHealthIndicator` (with `Supplier<AgentRuntime>` constructors for hot-swapped runtimes, reporting `DOWN` / `UNAVAILABLE` when the supplier returns `null`). Split `ExternalMysqlSkillCollationIT` for MySQL-only CI checks with `skipped == 0` gates (`ExternalJdbcDatabaseIT >= 8`, `ExternalJdbcSkillIT >= 3`, `ExternalMysqlSkillCollationIT >= 1`), and upgraded `publish.yml` to stage and sign once via `clean verify` + `maven-deploy-plugin:3.1.2:deploy` (`-Possrh`), run real `gpg --batch --no-tty --verify` and deterministic SHA-256 manifest checks across all `50` `.jar`/`.pom` artifacts and `50` `.asc` signatures (`100` files total), verify every `.jar`/`.pom`/`.asc` entry in `central-bundle.zip` against that manifest, and upload that exact verified bundle to the Sonatype Central Portal API (polling until `PUBLISHED`).
- **Operational ergonomics & provider contracts**: Added `AgentExtension.borrowed(AgentExtension)` (returning a `ResourceOwnership.BORROWED` view with no-op `close()` while preserving `name()`, `snapshot()`, and `onSnapshotChanged(Runnable)`), `AgentRuntime.Builder.eventDelivery(EventDelivery)` (inheriting `streamEpoch()`, validating shared store/channel identity, and binding SSE metrics without closing the borrowed engine), `EventDelivery.publishLive(RunKey, Long, AgentEvent)` (atomic delivery-owned per-run stripe sequence allocation and publication across overlapping runtime generations), `AgentSession.cancel(String runId, CancelRequest)` (sanitizing reason once before durable persistence) and `AgentSession.cancelChild(String parentRunId, String childRunId, CancelRequest)`, `StoredRun.effectiveState()` (surfacing `CANCEL_REQUESTED` for non-terminal runs carrying durable cancellation intents), `AgentStore.summarizeRunStates()` returning multi-currency `RunStateSummary(activeRuns, waitingRuns, unknownOutcomeRuns, estimatedCostByCurrency)` (with `JdbcAgentStore` reading both aggregates inside one `REPEATABLE READ` read-only snapshot transaction), `ModelProvider.requiresCredential(ModelRef)` and `ModelProvider.hasCredential(ModelRef)` (returning concrete provider-owned credential availability in `AbstractStreamingProvider` so standalone summary provider validation matches dispatch), and `RuntimeSettings` `provider` / `credentialId` / `anonymous` fields (rejecting contradictory `anonymous` with inline `apiKey` or explicit `credentialId`).

### Changed

- **Unified protocol-first model routing**: Standardized on 4 built-in wire protocols (`openai-completions`, `openai-responses`, `anthropic-messages`, `google-gemini`) plus `mock`. Removed `ModelRef.openAiCompatible(...)` overloads in favor of symmetric `ModelRef.openAi(model, baseUrl[, credentialId])` (and matching `openAiResponses` / `anthropic` / `gemini` factories) with `.withProvider(...)`, `.withCapabilities(...)`, and `.withCompatibility(...)`. Removed starter keys `ja.agent.model.endpoint`, `ja.agent.compaction.summary.model-endpoint`, and `ja.agent.compaction.summary.modelEndpoint` (now failing fast at startup) in favor of `ja.agent.model.base-url` and `ja.agent.compaction.summary.model-base-url`. `ModelRef.withEndpoint(URI)` now rejects embedded userinfo and clears `credentialId` while recomputing compatibility/capabilities when the normalized origin changes. Keyless local endpoints (Ollama/vLLM) opt into anonymous mode explicitly via `ModelRef.withoutCredential()` (`ModelRef.ANONYMOUS_CREDENTIAL_ID = "ja:anonymous"`).
- `RunProfileSnapshot` now persists effective `maxTokens` and `temperature` across suspend/resume and recovery.
- `RunBudget` automatically promotes `effectiveCostPolicy()` to `REQUIRE_PRICING` whenever `maxCost` is configured, failing fast if pricing is unavailable.
- Starter `ModelProperties.credentialId` now defaults to `null`; summary models no longer silently inherit primary credentials across differing protocols or origins.
- `OkHttpStreamableTransport` disables HTTP redirects by default and applies `McpEndpointPolicy`; `McpServerConfig.toString()` redacts header values.
- `StreamableHttpMcpClient` manages sessions with a reference-counted bounded LRU + TTL cache, `StdioMcpTransport` enforces write timeouts/cancellation and single-frame byte limits, and `DockerWorkspaceProvider` manages reusable containers with per-session locking, reference counting, TTL, and tainted-container eviction.

### Fixed

- Decoupled `DefaultEventStream` terminal signaling from the 256-event history buffer so late subscribers do not falsely trigger `SlowSubscriberException`.
- Required an explicit terminal `finishReason` in `GoogleGeminiProvider`, reporting premature EOF as `C0200` (`PROTOCOL_ERROR`) instead of executing truncated tool calls.
- Kept execution leases renewed during `CANCEL_REQUESTED`, allowed confirmed non-`SAFE` tool results to commit before closing, kept parallel batches in `OUTCOME_UNKNOWN` until all unknown intents are resolved, and prevented silent replay when cancellation and `OUTCOME_UNKNOWN` coexist.
- Continued `EventDelivery` replay past historically recovered `run.suspended` and `tool.outcome_unknown` events until reaching current authoritative DB state.
- Registered Jackson `Jdk8Module` in both `ReflectiveToolRegistrar` and `JacksonStructuredOutputDecoder` so `Optional<T>` binds and decodes cleanly, and tightened `ProviderSchemaSubsetValidator` to require all declared object properties in `required` (so OpenAI strict `AUTO` selects `TOOL_FALLBACK` cleanly when optional properties are omitted from `required`).
- Fixed `RunRecoveryScanner` scan-boundary stability, refreshed `clock.instant()` per `claim`, and decoupled lightweight due-suspension scheduling from full recovery scans (with exact future-identity post-arm revalidation cancelling stale HITL timers without affecting newer batches).
- Made `ExtensionRegistry.register` clean up failing `OWNED` extensions across all registration stages while skipping identity-equal already-registered instances to prevent premature closure or double-close.
- Enforced unconditional startup rejection of removed routing properties (including empty/blank values and literal Solon `keySet()` keys) in both Spring Boot and Solon starters, aligned `ProviderRequestSupport` anonymous-route header/query validation with `SensitiveDataSanitizer.isSensitiveKeyName`, validated `ModelRef` endpoints inside its canonical constructor, and included `extraHeaders` values in `RunFingerprints`.
- Moved `QueueDrainMode` to `io.github.kongweiguang.ja.agent.run`, bundled `META-INF/LICENSE` and `NOTICE` in binary/source JARs, scoped `steer` / `followUp` per run, and fixed atomic tool-call accounting, cancellation, and workspace path handling.
- Enforced `RunBudget.deadline` / `maxActiveDuration` cancellation timers during `CALL_MODEL` and `ModelSummaryGenerator` calls, and clamped command timeouts in both `LocalCommandExecutor` and `DockerCommandExecutor`.

## [0.3.2] - 2026-12-22

### Added

- Added progressive 3-tier context compaction: `ObservationPruner` for deterministic Tier-1 request-local tool-output masking, `CompactionPlanner` for token-driven atomic-group cutting with Split-Turn support across single-turn tool loops, upgraded `SummaryTranscriptRenderer`, structured incremental & bounded chunked `ModelSummaryGenerator` (with `ja.cacheRetention=none`, strict response validation, usage reporting, and immediate cancellation propagation), and proportional tail-preserving `DeterministicSummaryGenerator`.
- Added unified `ContextManager` with normalized provider `UsageAnchor` (`Usage.promptTokensForApi`) and bounded self-calibration, plus `ContextPolicy`, `ContextUsage`, `CompactionRequest`, `CompactionResult`, `SummaryInput`, and `SummaryOutput` domain contracts.
- Added `ContextOverflowClassifier` and `JaErrorCode.CONTEXT_LENGTH_EXCEEDED` (`C0212`), `REQUEST_TOO_LARGE` (`A0413`), and `CONTEXT_BUDGET_EXCEEDED` (`A0703`) across HTTP and SSE error paths for OpenAI Completions, OpenAI Responses, and Anthropic Messages, enabling single bounded reactive overflow compaction retry in `AgentLoop`.
- Added zero-migration optional `CompactionDetails` on `CompactionPayload`, non-privileged `<previous-context-summary>` `UserMessage` projection in `ContextProjection`, and `ContextUsageUpdated`, `ContextCompactionStarted`, and `ContextCompactionFailed` events.
- Added Micrometer compaction metrics (`ja.agent.compactions.total`, `tokens.saved`, `duration`, `summary.tokens`, `context.utilization`) and spans in `ja-agent-observability`, plus full `ja.agent.compaction.*` configuration, `SummaryMode` (`DETERMINISTIC`/`MODEL`/`AUTO`), optional bean injection, and SSE serialization parity in both `ja-agent-spring-boot-starter` and `ja-agent-solon-starter`.

### Fixed

- Decoupled `outputReserveTokens` from `CompletionRequest.maxTokens` (forwarding only explicit `model.maxTokens`), fixing Anthropic `MEDIUM`/`HIGH` thinking-budget rejections.
- Scoped `preflightHistoricalAttachments` to `ContextProjection.effectiveHistory(tree)`, preventing compacted-away attachments from blocking later turns or model switches.
- Fixed repeated-compaction turn blindness and cross-boundary tool-pair safety by planning over `effectiveHistory` rather than scanning only after the physical `COMPACTION` entry.
- Moved manual compaction summarization outside session locks with cooperative cancellation on `session.close()` and strict original-snapshot CAS commit fencing.
- Eliminated unconditional `COMPACTING` state flicker and the `abort()` transition race via atomic `DefaultAgentRun.compareAndSetState`.
- Fixed attachment metadata token estimation during compaction without loading binary payloads.

## [0.3.1] - 2026-12-22

### Added

- Added the Solon Starter (`ja-agent-solon-starter`) for Solon `4.1.1`: SPI plugin auto-configuration, explicit `ja.agent.*` `Props` binding, `@JaTool` bean scanning with singleton proxy fallback, optional Micrometer observability wiring, and an optional reconnectable `solon-web-sse` `AgentSseBridge`, bringing the published Maven Central library count to eight modules.
- Added `SKILL.md` for AI coding agents (`ja-agent` skill) covering Ja runtime, tool, session, approval, structured output, multimodal, sub-run, Spring Boot, and Solon APIs.

### Fixed

- Fixed the HITL README snippet to use `batch.approvals()` instead of the non-existent `batch.requests()`.
- Scoped Checkstyle `RegexpHeader` to Java files (`fileExtensions="java"`) so `.properties` SPI descriptor files are not checked for Java block comments, and updated the Maven Central release workflow signature gate to `33` signed artifacts.

## [0.3.0] - 2026-12-22

### Added

- Released as a pure Java 21, Apache-2.0 backend Agent runtime with seven initial Maven Central library modules: `ja-ai`, `ja-agent-core`, `ja-agent-mcp`, `ja-agent-store-jdbc`, `ja-agent-skills`, `ja-agent-observability`, and `ja-agent-spring-boot-starter`.
- Added a Pi-style dual-loop runtime with durable Tree Sessions, optimistic CAS updates, isolated sub-run delegation, and resumable human-in-the-loop approval batches.
- Added streaming adapters for OpenAI Completions, OpenAI Responses, and Anthropic Messages, plus typed structured output using `AUTO`, `NATIVE_JSON_SCHEMA`, and `TOOL_FALLBACK` strategies.
- Added native multimodal attachment persistence with byte budgets, Micrometer metrics and observations, Streamable HTTP MCP, and lazy `SKILL.md` catalogs.
- Added the Spring Boot Starter (`ja-agent-spring-boot-starter`) with `@JaTool` scanning, optional observability wiring, and a reconnectable `AgentSseBridge`.
- Added Checkstyle and SpotBugs quality gates, plus real PostgreSQL 16 and MySQL 8.4 integration-test CI for JDBC schema, sessions, approvals, runs, attachments, and CAS contention.

