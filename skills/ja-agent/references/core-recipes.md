<!-- @author kongweiguang -->

# Ja 0.3.7 Core Recipes

## 1. Compiler Flag `-parameters` Setup (Required for `@JaTool`)

`-parameters` instructs `javac` to keep method parameter names in `.class` bytecode (otherwise `parameter.getName()` returns `arg0`, `arg1`).

- **Spring Boot 3.x (`spring-boot-starter-parent`)**: already enabled automatically.
- **Standalone Maven / Solon**: add `<maven.compiler.parameters>true</maven.compiler.parameters>` and `<parameters>true</parameters>` inside `maven-compiler-plugin`.
- **Gradle (Kotlin DSL)**: `options.compilerArgs.add("-parameters")`.
- **Gradle (Groovy DSL)**: `options.compilerArgs << '-parameters'`.
- **Fallback without `-parameters`**: annotate each parameter with `@JsonProperty("orderId")`.

## 2. Streaming Events (`SequencedEvent<AgentEvent>`)

```java
AgentRun<String> run = session.prompt("Check Shanghai weather and give 3 tips.");
try (AutoCloseable sub = run.events().onEvent(sequenced -> {
    switch (sequenced.event()) {
        case AgentEvent.MessageDelta delta -> {
            if (delta.delta() instanceof AssistantMessageEvent.TextDelta text) {
                System.out.print(text.delta());
            } else if (delta.delta() instanceof AssistantMessageEvent.ThinkingDelta thinking) {
                System.out.print(thinking.delta());
            }
        }
        case AgentEvent.ToolExecutionStart start -> System.out.println("\n[start] " + start.toolName());
        case AgentEvent.ToolExecutionEnd end -> System.out.println("[end] " + end.toolName() + " err=" + end.result().isError());
        case AgentEvent.RunFailed failed -> System.err.println("\n[failed] " + failed.error().getMessage());
        default -> {}
    }
})) {
    run.result().toCompletableFuture().join();
}
```

## 3. Tools (`@JaTool`, `ToolExecutionTarget.EXTERNAL`, `Tools.define` & `ToolOrigin`)

- `@JaParam` has **no `name` attribute** — only `description()` and `required()` (default `true`).
- Single-object `@JaTool` parameters are **nested under the parameter name** (`{"request":{...}}`). Prefer Java `Record` over private-field POJOs.
- Auto-injected (excluded from Schema): `ToolCallContext`, `CancellationToken`, `ToolUpdateSink` (call **`updates.onUpdate(ToolResult.text("..."))`**).
- Tools targeting `ToolExecutionTarget.EXTERNAL` never execute inside the JVM; they suspend with `SuspensionKind.EXTERNAL_CALL` so clients/remote workers return results via `submitSuspension(...)`.
- Check tool source with sealed **`ToolOrigin`** (`Local` / `Extension` / `Mcp`) via **`AgentTool.origin()`**.

```java
public record RefundRequest(
        @JaParam(description = "Order ID") String orderId,
        @JaParam(description = "Refund amount") BigDecimal amount,
        Optional<String> remark) {}

public class OrderTools {
    @JaTool(name = "query_order", description = "Look up order status", readOnly = true, replayPolicy = ReplayPolicy.SAFE)
    public String queryOrder(@JaParam(description = "Order ID") String orderId, ToolCallContext ctx, ToolUpdateSink updates) {
        updates.onUpdate(ToolResult.text("Querying " + orderId + "..."));
        return "tenant=" + ctx.sessionKey().tenantId() + ", order=" + orderId + ", status=PAID";
    }

    @JaTool(name = "refund_order", description = "Refund an order", requiresApproval = true, replayPolicy = ReplayPolicy.NEVER)
    public String refundOrder(@JaParam(description = "Refund request") RefundRequest request) {
        return "refunded " + request.orderId() + " amount=" + request.amount();
    }
}
```

## 4. Built-in Content Guardrails & `ToolGuardrail`

Ja ships built-in `InputGuardrail` and `OutputGuardrail` implementations under `io.github.kongweiguang.ja.agent.governance.guardrail`:
- `PromptInjectionGuardrail` (modes include `BLOCK`)
- `PiiRedactionGuardrail` (bidirectional redaction)
- `ContentLengthGuardrail` (UTF-16 character cap)

Register via `AgentRuntime.Builder.inputGuardrail(...)`, `.outputGuardrail(...)`, `.maxOutputGuardRetries(...)`, and `.guardrail(ToolGuardrail)` (or `ja.agent.guardrail.*` in starters). `ToolGuardrail` runs in a single non-short-circuiting pass during `PREPARE_TOOLS`: `Allow()`, `Deny(reason)`, `Transform(args)`, `AskApproval(reason, argumentSummary)`, `AskInput(title, description, schema)`.

## 5. Large Tool Output Offloading (`OffloadingToolOutputProjector`)

Wire `OffloadingToolOutputProjector` + `ToolOutputStore` (`InMemoryToolOutputStore`, `LocalFileToolOutputStore`, `JdbcToolOutputStore`, or optional `BlobToolOutputStore` adapting a custom `AttachmentBlobStore`) + `ReadToolOutputTool` (`read_tool_output`). In JDBC mode, `JdbcToolOutputStore` persists oversized outputs into `ja_tool_output` and cleans them up atomically on `delete`/`purge`/`purgeArchivedSessionsBefore`.

```java
// In JDBC mode use JdbcToolOutputStore; or adapt a custom AttachmentBlobStore with BlobToolOutputStore.
AgentRuntime runtime = Ja.agent()
        .model(model)
        .toolOutputStore(new BlobToolOutputStore(customBlobStore))
        .toolOutputOffloadEnabled(true)
        .build();
```

## 6. Fail-Closed `AccessScope` & Dynamic `RunProfile`

`io.github.kongweiguang.ja.agent.profile.AccessScope` separates three explicit modes:
- `AccessScope.all()` — allow all identifiers (`Mode.ALL`)
- `AccessScope.none()` — deny all identifiers (`Mode.NONE`)
- `AccessScope.only(Set<String> ids)` — allowlist (`Mode.ONLY`); **empty set normalizes to `Mode.NONE`** (`fromLegacyAllowlist` was removed).

Use `RunProfileResolver`, `InMemoryRunProfileRegistry`, and `ProfileCeiling` for dynamic versioned profiles and strict authorization ceilings.

## 7. Typed Structured Output (`OutputContracts`)

```java
public record IncidentReport(String severity, String summary, Optional<String> component) {}

OutputContract<IncidentReport> contract =
        OutputContracts.forRecord("incident_report_v1", IncidentReport.class)
                .withStrategy(OutputStrategyMode.AUTO)
                .withMaxCorrectionAttempts(2);

AgentRun<IncidentReport> run = session.promptStructured(
        UserMessage.text("Analyze the timeout incident."), contract);
IncidentReport report = run.result().toCompletableFuture().join().value();
```

Register `contract` on `AgentRuntime.Builder.outputContract(contract)` for cross-process recovery.

## 8. `ModelRef`, `Tree Session`, Multimodal & Sub-Runs

- **4 wire protocols + `mock`**: `ModelRef.openAi(...)`, `ModelRef.openAiResponses(...)`, `ModelRef.anthropic(...)`, `ModelRef.gemini(...)`, `ModelRef.mock(...)`. Keyless local endpoints call `.withoutCredential()`.
- **Custom `ModelProvider`**: override 3-arg `stream(CompletionRequest, CancellationToken, ModelEventSink)`.
- **Tree Session**: `new SessionKey(tenantId, userId, sessionId)`, zero-copy `session.branch(entryId)`, `new PromptSection(name, order, content)`.
- **Multimodal `ImageContent`**: supports both inline base64 (`new ImageContent(base64, mime)` / `ImageContent.base64(...)`) and external HTTP(S) URLs (`ImageContent.url(url)` / `ImageContent.url(url, mime)`). URL images bypass `AttachmentBlobStore`, pass syntactic validation via `ImageUrlValidator` (blocking non-HTTP(S) schemes, userinfo, and private/loopback/metadata IPs without blocking DNS), and redact query strings in logs/SSE; supported on OpenAI Chat Completions, OpenAI Responses, and Anthropic Messages (Google Gemini fails fast with `UNSUPPORTED_MEDIA` / `A0415` before any HTTP call). Store ordinary/large business files (Excel, logs, long docs, code) in workspace or business OSS with only a path/ID in context read on demand by tools; reserve `ImageContent.url(...)` / inline attachments for direct visual/short-doc multimodal input.
- **Sub-runs**: `session.spawnChild(parentRunId, ChildRunRequest.isolated("..."))` → `child.result().toCompletableFuture().join().summaryText()`.
- **Transport/Queue/Budget**: `OkHttpTransportOptions.defaults()`, `PendingQueuePolicy.defaults()` (64 items, 2 MiB), `RunBudget.builder().costPolicy(CostPolicy.REQUIRE_PRICING).build()`.

## 9. Deferred Tool Search & `TurnContext` Memory Hooks

- Mark deferred tools via `@JaTool(deferred = true, tags = {"crm", "ticket"})` or `McpServerConfig.withDeferTools(true)`.
- Enable on `AgentRuntime.Builder`: `.toolSearch(ToolSearchOptions.defaults())` (default `defaultLimit = 8`, `maxLimit = 20`, pure-JDK `Bm25ToolSearchStrategy` with camelCase/snake_case + CJK unigram/bigram tokenization and schema indexing).
- **Prompt Cache prefix invariant**: visible tools = `[eager tools + tool_search (alphabetical)]` + `[discovered tools (first-discovery append order)]`; `tool_search` hides automatically when zero deferred tools exist; `AnthropicMessagesProvider` anchors `cache_control` on the last eager tool via `stableToolPrefixCount`.
- **Security & recovery**: every turn exposes `RunCheckpoint.discoveredTools ∩ AccessScope` (zero-DDL JSON persistence across HITL pauses, restarts, and compaction); calling an authorized-but-unloaded deferred tool prompts the model to call `tool_search`, while unauthorized tools return standard denial.
- **Long-term memory / retrieval contributors**: `ContextContributor` receives `TurnContext.turnInputMessages()` and `TurnContext.latestUserText()` (joins non-blank text blocks of the latest `UserMessage`); configure per-turn timeout via `AgentRuntime.Builder.contributorTimeout(Duration)` (default `5s`).
- **Pluggable stream wire translation**: `EventDelivery.open(runKey, cursor, sink, timeout, WireEventTranslator)` supports per-connection stateful `WireTranslationSession` emitting `WireFrame.Kind` (`NAMED_EVENT`, `DATA`, `RAW_DATA`, `COMMENT`).
