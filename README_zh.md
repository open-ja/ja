<!-- @author kongweiguang -->

# Ja（驾）

<p align="left">
  <a href="README.md">English</a> | <strong>简体中文</strong> · <a href="https://github.com/open-ja">OpenJa</a> · <a href="https://open-ja.github.io/ja-docs/">📖 在线文档</a> · <a href="https://open-ja.github.io/ja-docs/guide/cookbook/">实战 Cookbook</a> · <a href="https://open-ja.github.io/ja-docs/reference/error-codes/">错误码</a>
</p>

[![OpenJa](https://img.shields.io/badge/Community-OpenJa-06D6E8.svg)](https://github.com/open-ja)
[![CI](https://github.com/open-ja/ja/actions/workflows/ci.yml/badge.svg)](https://github.com/open-ja/ja/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kongweiguang/ja-core.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/io.github.kongweiguang/ja-core)
[![Docs](https://img.shields.io/badge/Docs-Starlight-111827.svg)](https://open-ja.github.io/ja-docs/)
[![Agent Skill](https://img.shields.io/badge/Skill-npx%20skills%20add-10b981.svg)](#ai-编程-skillskillsja-agent-与-skillmd)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![JDK](https://img.shields.io/badge/JDK-21%2B-blue.svg)](#环境要求)
[![Modules](https://img.shields.io/badge/Modules-18-blue.svg)](#模块总览)
[![Release](https://img.shields.io/github/v/release/open-ja/ja)](https://github.com/open-ja/ja/releases/latest)

**极简、纯 Java 21 的后端 AI Agent 运行时框架，汲取 Pi 双层循环与树形会话设计精髓。**

**Ja** 将 Pi 的极简运行时哲学——双层 Agent 循环、只追加树形会话（Tree Session）、Steering / Follow-up 双队列与 `SKILL.md` 懒加载——带入纯 Java 21 服务端生态：**零 Rust、零 Node.js、零厂商 SDK 绑定**。模型协议、统一持久化存储、内容与工具守卫、人工审批 / 外部工具挂起（HITL / `EXTERNAL_CALL`）、强类型结构化输出、子任务委派、MCP 服务、Skills 目录、本地 / Docker / Kubernetes 沙箱、可观测性与 Redis 集群协同均通过清晰的可替换端口按需组合。

核心库（`ja-ai`、`ja-core`）**不依赖 Spring、Solon、JDBC、YAML、AWS SDK、Kubernetes、Redis 或 Micrometer**；可选扩展模块按四层正交架构组织：`storage/`、`sandbox/`、`capabilities/` 与 `starters/`。

[为什么选择 Ja？](#为什么选择-ja) · [整体架构](#整体架构) · [模块总览](#模块总览) · [安装依赖](#安装依赖) · [快速开始](#快速开始) · [进阶示例](#进阶示例) · [AI 编程 Skill](#ai-编程-skillskillsja-agent-与-skillmd) · [核心不变量](#运行时与并发不变量) · [构建与测试](#构建与测试) · [在线文档](https://open-ja.github.io/ja-docs/)

---

## 为什么选择 Ja？

| 方案 | 适用场景 |
| --- | --- |
| 原始厂商 LLM SDK | 简单单轮对话，不包含持久化会话、工具批处理、审批挂起与恢复能力 |
| Python / Node Agent 框架 | 接受在 Java 后端旁额外部署跨语言进程与 IPC 边界的多语言技术栈 |
| 重型一体化 AI 平台 | 将 Web 框架、向量库与厂商 SDK 强绑定在一起的重量级平台 |
| **`Ja`** | **需要轻量化、可审计、多租户隔离、具备 HITL / `EXTERNAL_CALL` 挂起、暂停恢复命令、强类型结构化输出、子任务协作且零厂商 SDK 绑定的纯 Java 21 后端服务** |

## 整体架构

```mermaid
flowchart TB
    subgraph Starters["4. starters/（框架接入层）"]
        Direct["纯 Java API（Ja.agent() / AgentRuntime）"]
        Boot["ja-spring-boot-starter（Spring Boot 3.5 · @JaTool · JaHealthIndicator · AgentSseBridge · ProtocolSseBridge）"]
        Solon["ja-solon-starter（Solon 4.1 · JaSolonPlugin · @JaTool · AgentSseBridge · ProtocolSseBridge）"]
    end

    subgraph Core["核心层（ja-core + ja-ai）"]
        Agent["ja-core（RunEngine · Tree Session · Tool Search · HITL/EXTERNAL_CALL · PAUSED · Guardrails · Offload）"]
        AI["ja-ai（OpenAI Completions / Responses · Anthropic · Gemini · Mock · EventStream · OkHttp 4.12）"]
    end

    subgraph Storage["1. storage/（持久化与对象存储）"]
        Local["ja-store-local（LocalStorageBundle: sessions/ · blobs/ · tool-outputs/）"]
        JDBC["ja-store-jdbc（12 表 PostgreSQL 16 · MySQL 8.4 · H2，零 BLOB）"]
        S3["ja-blob-s3（AWS SDK v2 S3AttachmentBlobStore）"]
    end

    subgraph Sandbox["2. sandbox/（隔离执行沙箱）"]
        SbCore["ja-sandbox-core（SandboxProvider · LocalSandboxProvider · ManagedSandboxProvider）"]
        SbDocker["ja-sandbox-docker（DockerSandboxProvider CLI 后端）"]
        SbK8s["ja-sandbox-k8s（KubernetesSandboxProvider Fabric8 Pod 后端）"]
    end

    subgraph Cap["3. capabilities/（能力扩展与集群协同）"]
        Skills["ja-skills（懒加载 SKILL.md 目录 + SkillScope）"]
        SkillsJdbc["ja-skills-jdbc（ja_skill Source & Writer）"]
        MCP["ja-mcp（Streamable HTTP & stdio MCP 客户端）"]
        Protocol["ja-protocol（OpenAI · Anthropic · Gemini · AG-UI 1.0 · Vercel AI SDK v1）"]
        Obs["ja-observability（Micrometer 指标 · Observation · OTel Bridge）"]
        Redis["ja-redis（RedisLiveEventChannel · RedisExecutionAdmission）"]
    end

    Direct --> Agent
    Boot --> Agent
    Solon --> Agent
    Agent --> AI
    Agent <--> Local
    Agent <--> JDBC
    Agent <--> S3
    Agent <--> SbCore
    SbCore <--> SbDocker
    SbCore <--> SbK8s
    Agent <--> Skills
    Skills <--> SkillsJdbc
    Agent <--> MCP
    Agent <--> Protocol
    Agent <--> Obs
    Agent <--> Redis
```

### 核心特性

- **纯 Java 21，零厂商 SDK 锁定**：基于 JDK 21 虚拟线程、Record、Sealed Interface、OkHttp `4.12.0`、Jackson `2.19.4` 与 NetworkNT JSON Schema `1.5.9`；Maven Enforcer 显式禁止混入厂商 AI SDK 与 Jackson 3。
- **主流流式协议原生适配**：内置四种线协议 **OpenAI Chat Completions**（`openai-completions`）、**OpenAI Responses**（`openai-responses`）、**Anthropic Messages**（`anthropic-messages`）与 **Google Gemini**（`google-gemini`）以及本地 `mock` 协议，具备流式工具身份强校验。厂商与网关传入 `baseUrl` 复用对应协议工厂即可。
- **统一持久化运行命令、HITL 与 `EXTERNAL_CALL`**：活动运行控制命令（`STEER`、`FOLLOW_UP`、`PAUSE`、`RESUME`）经 `ja_run_command` 事务持久化与原子消费；`RunState.PAUSED` 与 `SuspensionKind.EXTERNAL_CALL`（`ToolExecutionTarget.EXTERNAL`）安全释放执行租约以支持人工暂停和客户端远程工具委派。
- **默认拒绝权限与内置内容守卫**：三态 `AccessScope`（`ALL` / `NONE` / `ONLY`）将空白名单归一化为 `NONE`；内置 `PromptInjectionGuardrail`、`PiiRedactionGuardrail` 与 `ContentLengthGuardrail` 与 `ToolGuardrail` 协同生效。
- **零 BLOB 关系存储与无状态工具输出卸载**：`ja-store-jdbc` 仅存元数据与 `storage_key`（零数据库 BLOB），使用标量列 `estimated_cost_currency` / `estimated_cost_amount` + `idx_ja_run_cost`，在 PostgreSQL 与 MySQL 启用 `FOR UPDATE SKIP LOCKED`；`BlobToolOutputStore` 经 `AttachmentBlobStore.resolveStorageKey` 与 `deleteByPrefix` 保持 100% 无状态。
- **延迟工具搜索与可插拔多协议转接器**：支持 `@JaTool(deferred = true, tags = ...)` 与 `McpServerConfig.withDeferTools(true)` 按需通过纯 JDK 字段加权 BM25 `tool_search` 加载工具，具备 Prompt Cache 稳定前缀保护、`AccessScope` 交集校验与零 DDL `RunCheckpoint.discoveredTools` 断点恢复；搭配 `ja-core` `WireEventTranslator` 与零 Web 框架依赖的 `capabilities/ja-protocol`，原生对外输出 OpenAI Chat Completions、Anthropic Messages、Google Gemini、AG-UI 1.0 与 Vercel AI SDK v1 协议流。
- **可选 Redis 集群协同**：`ja-redis` 提供 `RedisLiveEventChannel`（`JedisPubSubBridge` 断连对账与 PING 看门狗）与 `RedisExecutionAdmission`（基于 Redis 服务端 `TIME` 的 Lua + `EVALSHA` 分布式信号量，本地计数 O(1)）。

## 模块总览

| 层级 | 模块 | Maven 坐标 | 根包 | 职责定位 |
| --- | --- | --- | --- | --- |
| 核心 | `ja-bom` | `io.github.kongweiguang:ja-bom:0.3.5` | — | 独立 BOM，统一对齐 Ja 全系列模块版本（不覆盖第三方 BOM）。 |
| 核心 | `ja-ai` | `io.github.kongweiguang:ja-ai:0.3.5` | `io.github.kongweiguang.ja.ai` | 厂商中立模型、消息、多模态附件、领域 JSON、`OkHttpTransportOptions`、`ModelEventSink` 与有界背压 `EventStream`；内置 5 种流式适配器。 |
| 核心 | `ja-core` | `io.github.kongweiguang:ja-core:0.3.5` | `io.github.kongweiguang.ja.agent` | 统一 `RunEngine`、Pi 双层循环、Tree Session + CAS、延迟工具搜索（`tool_search` / `Bm25ToolSearchStrategy`）、`WireEventTranslator`、`TurnContext.latestUserText()`、持久化控制命令、`RunState.PAUSED`、`SuspensionKind.EXTERNAL_CALL`、`AccessScope`、`OutputContract<T>`、子任务、内置守卫、`OffloadingToolOutputProjector`、无状态 `BlobToolOutputStore`、`ReadToolOutputTool` 与 `InMemoryAgentStore`。 |
| 核心 | `ja-testkit` | `io.github.kongweiguang:ja-testkit:0.3.5` | `io.github.kongweiguang.ja.testkit` | `test` scope 测试 DSL：`ScriptedModelScenario`、`RecordingTool`、`ApprovalScenario`、`ManualClock`、`FaultInjectingStore`、`StoreContract`、`RunCommandStoreContract`、`ExternalSuspensionStoreContract`。 |
| 存储 | `storage/ja-store-local` | `io.github.kongweiguang:ja-store-local:0.3.5` | `io.github.kongweiguang.ja.store.local` | 单机 `LocalStorageBundle`，统一 `JsonlAgentStore`（`sessions/`）、`LocalFileAttachmentBlobStore`（`blobs/`）与 `LocalFileToolOutputStore`（`tool-outputs/`），采用单层 64 字符 SHA-256 分区目录（兼容 Windows `MAX_PATH`）。 |
| 存储 | `storage/ja-store-jdbc` | `io.github.kongweiguang:ja-store-jdbc:0.3.5` | `io.github.kongweiguang.ja.store.jdbc` | 12 表全新 `AgentStore`（`ja_schema_version` + 11 张存储表，含 `ja_run_command`），零数据库 BLOB、标量成本列 + `idx_ja_run_cost`、`ja_session` 与 `ja_run` 双表 `FOR UPDATE SKIP LOCKED`、`ddlScript(JdbcDialect)`，支持 PostgreSQL 16 / MySQL 8.4 `utf8mb4_0900_bin` / H2。 |
| 存储 | `storage/ja-blob-s3` | `io.github.kongweiguang:ja-blob-s3:0.3.5` | `io.github.kongweiguang.ja.blob.s3` | 兼容 S3 的 `S3AttachmentBlobStore`（AWS SDK v2 `2.28.22` + `url-connection-client`），支持 `resolveStorageKey`、`deleteByPrefix`、SHA-256 校验与 `maxObjectBytes` 限制。 |
| 沙箱 | `sandbox/ja-sandbox-core` | `io.github.kongweiguang:ja-sandbox-core:0.3.5` | `io.github.kongweiguang.ja.sandbox` | 纯 JDK `SandboxProvider`、`SandboxExtension`、`LocalSandboxProvider`（`SANDBOXED` / `ROOTED`）、`ManagedSandboxProvider`（支持 `destroyOnClose(boolean)`）与原子 `SandboxStateStore`（`putIfAbsent` / `deleteIfMatches`）。 |
| 沙箱 | `sandbox/ja-sandbox-docker` | `io.github.kongweiguang:ja-sandbox-docker:0.3.5` | `io.github.kongweiguang.ja.sandbox.docker` | CLI 驱动 `DockerSandboxProvider` 与 `DockerSandboxBackend`，含 `DockerSecurityPolicy`（`--cap-drop=ALL`、`no-new-privileges`、`--pids-limit=256`、默认 `network=none`）、容器复用与 `OUTCOME_UNKNOWN` 映射。 |
| 沙箱 | `sandbox/ja-sandbox-k8s` | `io.github.kongweiguang:ja-sandbox-k8s:0.3.5` | `io.github.kongweiguang.ja.sandbox.k8s` | 基于 Fabric8 `6.13.4` 的 `KubernetesSandboxProvider` 与 `KubernetesSandboxBackend`，提供无 `docker.sock` 暴露的隔离 Pod 沙箱。 |
| 能力 | `capabilities/ja-skills` | `io.github.kongweiguang:ja-skills:0.3.5` | `io.github.kongweiguang.ja.skills` | 可插拔 `SKILL.md` 源（文件系统 / Classpath / 内存），支持 `SkillScope`、`SkillsExtension.scoped(...)`、`onSnapshotChanged`、懒加载目录注入与 `read_skill`。 |
| 能力 | `capabilities/ja-skills-jdbc` | `io.github.kongweiguang:ja-skills-jdbc:0.3.5` | `io.github.kongweiguang.ja.skills.jdbc` | 单表 `ja_skill`（`updated_at_ms BIGINT NOT NULL`）`JdbcSkillSource`、`JdbcSkillSchema`（`ddlScript(Dialect)`）与读写分离的 `JdbcSkillWriter`（H2 / PostgreSQL 16 / MySQL 8.4 `utf8mb4_0900_bin`）。 |
| 能力 | `capabilities/ja-mcp` | `io.github.kongweiguang:ja-mcp:0.3.5` | `io.github.kongweiguang.ja.mcp` | Streamable HTTP 与 stdio MCP 客户端与 `McpExtension`，支持懒发现、`McpServerConfig.http`/`builder`（`deferTools` / `trustReadOnlyAnnotations`）、`McpToolAnnotations`、`DispatchState` / `OUTCOME_UNKNOWN`、SSRF `McpEndpointPolicy`、引用计数会话与 `tools/list_changed` 刷新。 |
| 能力 | `capabilities/ja-protocol` | `io.github.kongweiguang:ja-protocol:0.3.5` | `io.github.kongweiguang.ja.protocol` | 零 Web 框架依赖的可插拔多协议转接器（`ProtocolAdapter`、`ProtocolAdapters`、`ProtocolMediaPolicy`、统一 `requestConverter()`），覆盖 OpenAI Chat Completions、Anthropic Messages、Google Gemini、AG-UI 1.0 与 Vercel AI SDK UI Message Stream v1。 |
| 能力 | `capabilities/ja-observability` | `io.github.kongweiguang:ja-observability:0.3.5` | `io.github.kongweiguang.ja.observability` | 低基数 Micrometer 指标（**37 项**指标名）、**7 项** `Observation` 跨度与可选 OpenTelemetry `OtelExecutionTraceBridge`。 |
| 能力 | `capabilities/ja-redis` | `io.github.kongweiguang:ja-redis:0.3.5` | `io.github.kongweiguang.ja.redis` | 可选 Jedis `5.2.0` 集群模块：`RedisOptions`、`RedisLiveEventChannel`（`JedisPubSubBridge` 断连对账 + PING 看门狗）与 `RedisExecutionAdmission`（Redis 服务端 `TIME` Lua + `EVALSHA`，本地计数 O(1)）。 |
| 启动器 | `starters/ja-spring-boot-starter` | `io.github.kongweiguang:ja-spring-boot-starter:0.3.5` | `io.github.kongweiguang.ja.spring` | Spring Boot `3.5.14` 自动装配（**25** 个 `Ja*Properties` 类）、统一 `ja.storage.*`、可选 `ja.agent.tool-search.*` / `protocol.*` / `context.contributor-timeout` / `redis.*` / 守卫 / 工具输出卸载 / S3、`@JaTool` 扫描、`JaHealthIndicator`、`AgentSseBridge` 与 `ProtocolSseBridge`。 |
| 启动器 | `starters/ja-solon-starter` | `io.github.kongweiguang:ja-solon-starter:0.3.5` | `io.github.kongweiguang.ja.solon` | Solon `4.1.1` SPI 插件（`JaSolonPlugin`），与 Spring Boot 自动装配及 **25** 个 `Ja*Properties` 1:1 镜像，含 `@JaTool` 扫描与 `solon-web-sse` `AgentSseBridge` / `ProtocolSseBridge`。 |

> 连同父 POM `io.github.kongweiguang:ja-parent:0.3.5`，完整构建共 **19 个 Maven 工程 / 18 个子模块**，按需引入即可。

## 安装依赖

### Maven

推荐先导入 `ja-bom` 统一对齐版本：

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.kongweiguang</groupId>
      <artifactId>ja-bom</artifactId>
      <version>0.3.5</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

```xml
<!-- 核心运行时（零 Spring / Solon 依赖） -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-core</artifactId>
</dependency>

<!-- 或接入 Spring Boot 3.5 Starter -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-spring-boot-starter</artifactId>
</dependency>

<!-- 或接入 Solon 4.1 Starter -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>ja-solon-starter</artifactId>
</dependency>

<!-- 按需引入的可选存储 / 沙箱 / 能力模块 -->
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-store-local</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-store-jdbc</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-blob-s3</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-sandbox-core</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-sandbox-docker</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-sandbox-k8s</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-skills</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-skills-jdbc</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-mcp</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-protocol</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-observability</artifactId></dependency>
<dependency><groupId>io.github.kongweiguang</groupId><artifactId>ja-redis</artifactId></dependency>
```

### Gradle（Kotlin DSL）

```kotlin
dependencies {
    implementation(platform("io.github.kongweiguang:ja-bom:0.3.5"))
    implementation("io.github.kongweiguang:ja-core")
    // implementation("io.github.kongweiguang:ja-spring-boot-starter")
    // implementation("io.github.kongweiguang:ja-solon-starter")
    // implementation("io.github.kongweiguang:ja-store-local")
    // implementation("io.github.kongweiguang:ja-store-jdbc")
    // implementation("io.github.kongweiguang:ja-blob-s3")
    // implementation("io.github.kongweiguang:ja-sandbox-core")
    // implementation("io.github.kongweiguang:ja-sandbox-docker")
    // implementation("io.github.kongweiguang:ja-sandbox-k8s")
    // implementation("io.github.kongweiguang:ja-skills")
    // implementation("io.github.kongweiguang:ja-skills-jdbc")
    // implementation("io.github.kongweiguang:ja-mcp")
    // implementation("io.github.kongweiguang:ja-protocol")
    // implementation("io.github.kongweiguang:ja-observability")
    // implementation("io.github.kongweiguang:ja-redis")
}
```

## 环境要求

- **JDK 21+**：使用 `--release 21` 与 `-parameters` 编译，**无需开启 `--enable-preview`**。
- **托管依赖基线**：OkHttp `4.12.0`、Jackson `2.19.4`、NetworkNT JSON Schema `1.5.9`、SLF4J `2.0.17`、Spring Boot `3.5.14`、Solon `4.1.1`、Jedis `5.2.0`（`ja-redis`）、AWS SDK v2 `2.28.22`（`ja-blob-s3`）、Fabric8 `6.13.4`（`ja-sandbox-k8s`）、OpenTelemetry API `1.48.0`（`ja-observability` 可选）。
- **日志绑定**：核心库仅依赖 `slf4j-api`，应用需自行引入日志实现（如 `logback-classic`）。

## 快速开始

### 1. 五行代码快速运行（零凭据 Mock）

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

接入真实大模型时替换为 `ModelRef.openAi(...)`、`ModelRef.openAiResponses(...)`、`ModelRef.anthropic(...)` 或 `ModelRef.gemini(...)`。四类协议工厂均提供 `(model)`、`(model, baseUrl)`、`(model, baseUrl, credentialId)` 对称重载；无密钥本地 Ollama/vLLM 显式调用 `.withoutCredential()`（或 YAML 设置 `anonymous: true`）。

### 2. Spring Boot Starter（`@JaTool` + 创建与 SSE 重连分离）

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

    // 双游标 Last-Event-ID：journalCursor:streamEpoch:liveSequence（deliveryMode: REPLAY | LIVE）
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

统一存储配置使用 `ja.storage.*`（优先级 `JDBC > LOCAL > EPHEMERAL`），旧 `ja.agent.store.*` 已移除：

```yaml
ja:
  storage:
    mode: auto # auto | jdbc | local | ephemeral
    local:
      dir: ./ja-data
    jdbc:
      auto-install-schema: false # 生产默认仅校验 Schema，DDL 显式安装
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
      enabled: false # 为 true 且缺少 ja-redis 时启动快速失败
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

### 3. Solon Starter（`JaSolonPlugin` + `@JaTool` + 重连 SSE）

引入 `ja-solon-starter`（如需 SSE 再引入可选 `org.noear:solon-web-sse`）。`JaSolonPlugin` 通过 `META-INF/solon/` 自动加载，与 Spring Boot 的 `Ja*AutoConfiguration` 及 `Ja*Properties` 1:1 镜像，绑定 `ja.storage.*` 与 `ja.agent.*`，扫描 `@Component` `@JaTool` 方法并注册 `io.github.kongweiguang.ja.solon.web.AgentSseBridge`。

## 进阶示例

<details>
<summary><strong>多租户 JDBC 持久化（12 表零 BLOB Schema）</strong></summary>

```java
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.Ja;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import javax.sql.DataSource;

JdbcAgentSchema.install(dataSource); // 12 表：ja_schema_version + 11 张存储表（含 ja_run_command）
JdbcAgentStore store = new JdbcAgentStore(dataSource);

try (AgentRuntime runtime = Ja.agent()
        .model(ModelRef.openAi("gpt-4.1-mini"))
        .store(store)
        .build()) {
    SessionKey key = new SessionKey("tenant-acme", "user-42", "session-001");
    var result = runtime.openSession(key).prompt("总结最新发布变更。")
            .result().toCompletableFuture().join();
    if (result.isSuccess() && result.finalMessage() != null) {
        System.out.println(result.finalMessage().text());
    }
}
```

`ja-store-jdbc` 采用全新 12 表结构（`ja_schema_version`、`ja_session`、`ja_entry`、仅存 `storage_key VARCHAR(512) NOT NULL` 且零 BLOB 的 `ja_attachment`、`ja_operation`、含标量 `estimated_cost_currency`/`estimated_cost_amount` 与 `idx_ja_run_cost` 的 `ja_run`、`ja_checkpoint`、`ja_tool_intent`、`ja_suspension`、`ja_suspension_item`、`ja_run_event`、`ja_run_command`），无任何历史 `first_entry_id` 迁移，且 `AgentRuntime` 启动时**不执行同步全表会话扫描**。

</details>

<details>
<summary><strong>单机本地存储包（<code>LocalStorageBundle</code>）</strong></summary>

```java
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;

try (LocalStorageBundle local = LocalStorageBundle.open(Path.of("./ja-data"))) {
    // {dataDir}/sessions/（JsonlAgentStore）
    // {dataDir}/blobs/（LocalFileAttachmentBlobStore，单层 64 字符 SHA-256 分区目录）
    // {dataDir}/tool-outputs/（LocalFileToolOutputStore）
    try (AgentRuntime runtime = Ja.agent()
            .model(ModelRef.openAi("gpt-4.1-mini"))
            .store(local.agentStore())
            .toolOutputStore(local.toolOutputStore())
            .build()) {
        // 单机重启持久化，兼容 Windows MAX_PATH 路径长度限制。
    }
}
```

</details>

<details>
<summary><strong>HITL 审批、<code>EXTERNAL_CALL</code> 与持久化 <code>pause/resume</code></strong></summary>

```java
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;

// 经 ja_run_command 持久化的跨节点安全暂停与恢复：
var pauseAck = session.pause(runId, "operator-alice", "manual inspection");
var resumeAck = session.resume(runId, "operator-alice", "continue");

// 有界审批恢复（切勿在审批提交前阻塞 run.result().join()）：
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

标记 `ToolExecutionTarget.EXTERNAL` 的工具绝不在 JVM 内执行，而是以 `SuspensionKind.EXTERNAL_CALL` 挂起，等待客户端或远端 Worker 通过 `submitSuspension(...)` 回填结果。

</details>

<details>
<summary><strong>MCP、懒加载 <code>SKILL.md</code>、沙箱与可观测性</strong></summary>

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
    // 同样支持 DockerSandboxProvider、KubernetesSandboxProvider.create(...)、
    // S3AttachmentBlobStore、RedisLiveEventChannel 与 RedisExecutionAdmission。
}
```

</details>

## AI 编程 Skill（`skills/ja-agent/` 与 `SKILL.md`）

一键安装官方 `0.3.5` 渐进披露 Skill：

```bash
npx skills add open-ja/ja
```

如需单文件版，复制根目录 [`SKILL.md`](SKILL.md) 到 `.agents/skills/ja-agent/SKILL.md`。

## 运行时与并发不变量

1. **单 Session 串行、跨 Session 并行**：核心无 `ThreadLocal` 隐式状态，上下文在 JDK 21 虚拟线程间显式传递。
2. **统一 `RunEngine` 与持久化控制命令**：`STEER`、`FOLLOW_UP`、`PAUSE`、`RESUME` 持久化至 `ja_run_command`；启动前队列排入 `initialCheckpoint.queues()`，`enqueueCommand` 事务校验避免孤儿行，`FinishRun(COMPLETED)` 保护新到达的待处理命令。
3. **默认拒绝权限**：三态 `AccessScope`（`ALL` / `NONE` / `ONLY`），空白名单归一化为 `NONE`。
4. **持久化工具批与原序落盘**：执行前原子提交 `RunCommit.PrepareToolBatch`；`StopReason.LENGTH` 绝不执行截断调用。
5. **分布式恢复与共享租约心跳**：`RunRecoveryScanner` 采用启动抖动、未洗牌游标分页 + 页内打乱，并在 PostgreSQL / MySQL 启用 `FOR UPDATE SKIP LOCKED`；`SegmentLease` 通过共享调度器向虚拟线程派发续租并做单飞保护。
6. **零 BLOB 与无状态输出卸载**：`ja_attachment` 仅存 `storage_key`；`BlobToolOutputStore` 基于 `AttachmentBlobStore.resolveStorageKey` 与 `deleteByPrefix` 保持 100% 无状态。
7. **Tree Session + CAS 乐观锁**：节点只追加，过期 Fence 与版本冲突抛出 `SessionConflictException`（`A0409`）。
8. **有界背压与脱敏**：订阅者拥有独立有界队列；SSE 断线不取消后台运行；对外事件递归脱敏。

## 构建与测试

```bash
./mvnw --batch-mode clean verify
```

```powershell
.\mvnw.cmd --batch-mode clean verify
```

`verify` 编译全部 **19 个 Maven 工程 / 18 个子模块**，执行单元测试、Checkstyle、SpotBugs 与 Maven Enforcer 检查。

### 外部 PostgreSQL / MySQL / Redis 集成测试

> **警告**：JDBC 集成测试会在每条测试前删除并重建 `ja_schema_version` 及全部 11 张存储表（以及 `ja_skill` 表），仅用于**可销毁测试库**并需显式传入 `-Dja.jdbc.it.allowReset=true`。

```bash
# PostgreSQL 16（MySQL 8.4 将 dialect 改为 MYSQL）
./mvnw --batch-mode -pl storage/ja-store-jdbc,capabilities/ja-skills-jdbc -am verify \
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

## CI 与发版

- **CI**（[`.github/workflows/ci.yml`](.github/workflows/ci.yml)）：在 **Ubuntu、Windows、macOS** 三系统运行 Temurin JDK 21 `verify`，并在 **PostgreSQL 16** 与 **MySQL 8.4** 容器上运行 `ExternalJdbcDatabaseIT >= 8`、`ExternalJdbcSkillIT >= 3` 与 `ExternalMysqlSkillCollationIT >= 1`（`skipped == 0`）。
- **发版**（[`.github/workflows/publish.yml`](.github/workflows/publish.yml)）：先通过 PostgreSQL 16、MySQL 8.4 与 **Redis 7**（`ExternalRedisIT >= 1`，`skipped == 0`）门禁，通过 `-Possrh` 签名并核验全部 **70 个** `.asc` 签名（`70` `.jar`/`.pom` + `70` `.asc` = `140` 个文件），校验 `central-bundle.zip` 清单后发布至 Sonatype Central Portal 并创建 GitHub Release。

## 参考应用与社区生态

- **官方文档站点**：[https://open-ja.github.io/ja-docs/](https://open-ja.github.io/ja-docs/)（源码：[`open-ja/ja-docs`](https://github.com/open-ja/ja-docs)）
- **参考应用**：[`open-ja/ja-agent-demo`](https://github.com/open-ja/ja-agent-demo)（Spring Boot 3.5 + React 19 + SSE）
- **OpenJa 社区**：**[OpenJa](https://github.com/open-ja)** 核心运行时，同生态项目包括 [`livekit-agents-java`](https://github.com/open-ja/livekit-agents-java)、[`livekit-java`](https://github.com/open-ja/livekit-java) 与 [`llm-protocol-bridge`](https://github.com/open-ja/llm-protocol-bridge)。
- **历史桌面/CLI 分支**：保留在 [`old`](https://github.com/open-ja/ja/tree/old) 分支。

## 开源协议

Copyright 2026 kongweiguang / Ja Contributors. 基于 [Apache License, Version 2.0](LICENSE) 开源。详见 [NOTICE](NOTICE) 与 [CHANGELOG](CHANGELOG.md)。
