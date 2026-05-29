# Pipeline-Stream 智能问答方案系统

## 方案目标
这套方案的核心不是单纯“问文档”，而是让 Agent 按仓库规则完成：

- 识别问题属于哪个业务域
- 按指定文档顺序检索上下文
- 必要时读取代码、配置、脚本和只读数据结果
- 输出带证据、带边界、带验证路径的工程答案
- 在发现知识缺口时反向沉淀文档

## 方案概览

`pipeline-stream` 智能问答系统可以定位为：

```text
面向 pipeline-stream 的工程知识问答与操作决策助手
```

它以 `docs/` 作为结构化知识底座，以 `AGENTS.md` 作为 Agent 执行规约，以仓库代码、配置、脚本和 Data Suite 只读查询作为证据源，面向接入、标准化、回放、排障、HBase/Hive 查询等高频场景提供智能问答能力。

汇报口径：

| 维度 | 说明 |
| --- | --- |
| 目标 | 降低 pipeline-stream 的理解、接入、排障和数据分析门槛 |
| 形态 | 文档知识库 + Agent 规则引擎 + 工具执行能力 + 安全边界 |
| 核心资产 | `docs/`、`AGENTS.md`、`access_tools/`、Java 主链路代码、Data Suite 只读分析 |
| 主要用户 | 新人、oncall、接入同学、标准化链路维护者、数据分析同学 |
| 交付结果 | 可解释答案、接入方案、SQL、排障路径、代码/文档变更建议 |

## 建设背景

当前 `pipeline-stream` 的知识分散在多类资产中：

- 模块知识在 `docs/modules/*`
- 操作手册在 `docs/runbooks/*`
- 公共 schema 和 HBase/Hive 映射在 `docs/shared/*`
- 真实逻辑在 `src/main/java/*`
- 上游脚本在 `access_tools/*`
- Agent 行为规则在 `AGENTS.md`

单靠人工查找会遇到几个问题：

| 痛点 | 影响 |
| --- | --- |
| 文档、代码、脚本分散 | 新人很难判断先看哪里 |
| access 与 standardization 规则复杂 | 容易混淆 source、region、messageType、routing 分支 |
| 操作有生产风险 | 误跑 Spark、Kafka、HDFS、HBase 会影响线上状态 |
| 数据分析依赖 Data Suite | 需要知道哪些 SQL 只读、哪些操作不能做 |
| 知识会漂移 | 文档不随脚本和代码更新会降低可信度 |

智能问答系统的价值是把这些隐性路径固化成机器可执行的问答流程。

## 系统定位

### 能做什么

这是一套仓库内生的工程问答系统：

- `docs/` 是知识底座
- `AGENTS.md` 是行为控制层
- 代码和配置是最终事实源
- Data Suite 只读查询是数据证据源
- Agent 输出是面向人的答案、方案、SQL 或文档变更

### 不做什么

- 不是无约束的通用聊天机器人
- 不是绕过权限的自动运维系统
- 不是可直接执行生产写操作的机器人
- 不是脱离代码和文档凭经验回答的问答库

## 总体架构

配色约定：橙色代表用户输入，蓝色代表 Agent 编排，红色代表安全规约，青色代表文档知识，绿色代表运行证据，紫色代表交付和反馈。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"background": "#ffffff", "primaryColor": "#f8fafc", "primaryBorderColor": "#94a3b8", "primaryTextColor": "#0f172a", "lineColor": "#64748b", "fontFamily": "Inter, Arial, sans-serif", "clusterBkg": "#ffffff", "clusterBorder": "#cbd5e1"}} }%%
flowchart TB
    subgraph L1["01 用户入口"]
        U["自然语言问题<br/>表名、trace_id、SQL 结果<br/>截图、运行日志"]
    end

    subgraph L2["02 Agent 编排"]
        A["意图识别<br/>领域路由<br/>证据计划<br/>综合生成"]
    end

    subgraph L3["03 安全规约"]
        P["AGENTS.md<br/>阅读顺序<br/>只读边界和生产保护<br/>输出契约"]
    end

    subgraph L4["04 知识与证据"]
        direction LR
        H["证据中心<br/>按问题选择证据源"]
        K["结构化文档<br/>docs/modules<br/>docs/shared<br/>docs/runbooks<br/>docs/cases"]
        E["运行证据<br/>Java Code / Config<br/>access_tools<br/>Data Suite SELECT<br/>Git Diff / Tests"]
    end

    subgraph L5["05 交付与反馈"]
        O["解释答案<br/>接入方案 / SQL<br/>排障路径 / 验证步骤<br/>Patch / Docs Update"]
    end

    U --> A --> P --> H
    H --> K
    H --> E
    K --> O
    E --> O

    classDef user fill:#ffedd5,stroke:#f97316,stroke-width:2px,color:#7c2d12
    classDef agent fill:#e0e7ff,stroke:#4f46e5,stroke-width:2px,color:#312e81
    classDef guard fill:#fee2e2,stroke:#dc2626,stroke-width:2px,color:#7f1d1d
    classDef docs fill:#cffafe,stroke:#0891b2,stroke-width:2px,color:#164e63
    classDef evidence fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    classDef output fill:#fae8ff,stroke:#c026d3,stroke-width:2px,color:#701a75

    class U user
    class A,H agent
    class P guard
    class K docs
    class E evidence
    class O output

    style L1 fill:#fff7ed,stroke:#fdba74,stroke-width:2px
    style L2 fill:#eef2ff,stroke:#818cf8,stroke-width:2px
    style L3 fill:#fef2f2,stroke:#f87171,stroke-width:2px
    style L4 fill:#f8fafc,stroke:#94a3b8,stroke-width:2px
    style L5 fill:#fdf4ff,stroke:#e879f9,stroke-width:2px
    style K fill:#ecfeff,stroke:#22d3ee,stroke-width:1.5px
    style E fill:#f0fdf4,stroke:#4ade80,stroke-width:1.5px
```

### 能力分层

```mermaid
%%{init: {"theme": "base", "themeVariables": {"background": "#ffffff", "primaryColor": "#f8fafc", "primaryBorderColor": "#94a3b8", "primaryTextColor": "#0f172a", "lineColor": "#64748b", "fontFamily": "Inter, Arial, sans-serif", "clusterBkg": "#ffffff", "clusterBorder": "#cbd5e1"}} }%%
flowchart TB
    B["业务问题层<br/>新源接入、标准化路由、Trace 排障<br/>HBase/Hive 查询、回放补数"]
    C["智能问答能力层<br/>意图识别、领域路由、证据检索<br/>规则校验、答案生成"]
    D["知识资产层<br/>docs/modules、docs/shared、docs/runbooks<br/>AGENTS.md、docs/cases"]
    F["事实校验层<br/>Java 主链路、配置文件、access_tools<br/>Data Suite 只读 SQL、测试 / diff"]
    R["交付结果层<br/>接入方案、SQL 模板、路由解释<br/>排障步骤、文档回流"]

    B --> C --> D --> F --> R

    classDef biz fill:#ffedd5,stroke:#f97316,stroke-width:1.5px,color:#7c2d12
    classDef qa fill:#e0e7ff,stroke:#4f46e5,stroke-width:1.5px,color:#312e81
    classDef know fill:#cffafe,stroke:#0891b2,stroke-width:1.5px,color:#164e63
    classDef fact fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#14532d
    classDef result fill:#fae8ff,stroke:#c026d3,stroke-width:1.5px,color:#701a75

    class B biz
    class C qa
    class D know
    class F fact
    class R result
```

## 知识底座

`docs/` 是系统的结构化知识底座。

| 领域 | 文档来源 | 作用 |
| --- | --- | --- |
| 系统总览 | `docs/README.md`、`docs/architecture/*` | 解释模块边界和全链路 |
| access 知识 | `docs/modules/access/*` | 新源接入、preprocess、producer、Kafka、字段契约 |
| standardization 知识 | `docs/modules/standardization/*` | 标准化 routing、国家逻辑、PPSchema、hot-fix/operation/risk |
| 下游模块知识 | `docs/modules/aggregate|control|fusion|distribute/*` | 聚合、控制、融合、分发链路 |
| 公共结构 | `docs/shared/schemas/*` | ODS、PP、Trace、HBase/Hive 查询视角 |
| 操作手册 | `docs/runbooks/*` | 回放、补数、Data Suite、Kafka、Kibana、插件安装 |
| 专题案例 | `docs/cases/*` | 历史问题和真实分析结论 |
| 决策记录 | `docs/adr/*` | 文档结构和关键架构决策背景 |

## Agent 规则层

`AGENTS.md` 是问答系统的“执行规约”，把自然语言问题转成可控的工程流程。

| 能力 | AGENTS.md 规则 |
| --- | --- |
| 自动识别领域 | access / standardization 请求不需要用户显式说“按 AGENTS.md” |
| 模块路由 | access 问题先读 `docs/modules/access/README.md` 与 `agent-usage.md`；standardization 问题先读对应入口 |
| 强制阅读顺序 | access onboarding 需要按 README、agent-usage、upstream、preprocess、producer、contract 等顺序读 |
| 数据源检查 | Hive 原表接入前必须做 Data Suite 只读分析 |
| 工具安全 | Data Suite 只允许通过 Chrome Codex extension 执行只读 SQL |
| 生产保护 | 未经明确授权不跑 `spark-submit`、不发 Kafka、不写 HDFS/HBase |
| Java 注册检查 | 新 source 必须检查 `AccessUtil`、`Core`、schema 是否支持 |
| 输出标准 | 接入方案需包含 evidence、file plan、field contract、risk、validation |
| 知识维护 | 修改 access 脚本/catalog 后必须生成和校验 manifest / coverage matrix |

## 能力矩阵

| 场景 | 用户问题示例 | 系统能力 | 输出结果 |
| --- | --- | --- | --- |
| 新数据源接入 | `我要接入 dev_map_poi.xxx` | 查表结构、样本、分区、字段契约、现有 source 覆盖、Java routing | 完整接入方案、风险、文件改动计划 |
| Hive 表分析 | `分析某表最近两个月增量` | 生成只读 SQL、优化大表计算、解释口径差异 | SQL、结果解读、性能建议 |
| 标准化路由解释 | `VN/user/messageType 会走哪条链路` | 读取 standardization docs 与代码分支 | route、branch reason、special cases、validation |
| Trace 排障 | `这个 trace 为什么没出 PP` | 使用 trace schema、Kibana runbook、代码事件 | 排查路径、关键事件、疑似原因 |
| HBase/Hive 查询 | `PP 和 index 关系表怎么查` | 使用 HBase-Hive 映射、JSON 路径、关系表模板 | Hive 表名、SQL 模板、字段解释 |
| 回放/补数 | `按 pp_id 重跑一批` | 匹配 replay/backfill runbook 与 producer 工具 | 安全流程、测试路径、确认点 |
| 文档维护 | `整理当前 doc 结构` | 扫描 `docs/`，更新总入口 | 文档结构说明和入口链接 |

## 问答流程

```mermaid
%%{init: {"theme": "base", "themeVariables": {"background": "#ffffff", "fontFamily": "Inter, Arial, sans-serif", "actorBkg": "#eef2ff", "actorBorder": "#6366f1", "actorTextColor": "#111827", "signalColor": "#475569", "signalTextColor": "#0f172a", "noteBkgColor": "#fff7ed", "noteBorderColor": "#fb923c", "activationBkgColor": "#e0f2fe", "activationBorderColor": "#0284c7"}} }%%
sequenceDiagram
    autonumber
    participant User as User
    participant Agent as Agent
    participant Docs as docs/
    participant Code as Code/Config
    participant DS as Data Suite
    participant Guard as AGENTS.md

    rect rgb(255, 247, 237)
    User->>Agent: 提问，例如“我要接入某 Hive 表”
    Agent->>Guard: 判断触发规则和安全边界
    Guard-->>Agent: access onboarding 流程
    end
    rect rgb(239, 246, 255)
    Agent->>Docs: 读取 access README / agent-usage / contracts
    Agent->>Code: 检查现有脚本、Java source routing、配置
    end
    alt 需要表结构或样本
        rect rgb(240, 253, 244)
        Agent->>DS: Chrome extension 执行只读 SQL
        DS-->>Agent: schema / partition / sample / count
        end
    end
    rect rgb(254, 242, 242)
    Agent->>Guard: 检查是否涉及生产写操作
    Guard-->>Agent: 禁止未授权写操作，要求确认或给测试路径
    end
    Agent-->>User: 输出方案、证据、风险和验证步骤
```

### 1. 问题识别

Agent 先判断问题属于：

- access onboarding / producer / preprocess
- standardization routing / trace / PPSchema
- HBase/Hive 查询
- runbook 操作
- 文档维护
- 代码修改或测试

### 2. 知识检索

按 `AGENTS.md` 和 `docs/README.md` 路由到对应文档，不直接凭印象回答。

```text
question
  -> module
  -> README / agent-usage
  -> task-specific docs
  -> code/config as final truth
```

### 3. 证据收集

证据来源按优先级使用：

1. 仓库文档
2. 当前代码和配置
3. 现有脚本和工具
4. Data Suite 只读 SQL 结果
5. 用户提供的截图、表格或输出

### 4. 安全校验

回答或执行前检查：

- 是否涉及生产写操作
- 是否需要用户确认 source、region、routine/one-off
- 是否需要 Java routing/schema 改造
- 是否会触发 Kafka、HDFS、HBase、Spark 状态改变
- 是否只是 SQL/文档/分析，不会改变状态

### 5. 结果输出

按场景输出：

- 解释型：结论 + 证据 + 验证方法
- 方案型：decision + evidence + file plan + risk + validation
- SQL 型：可执行 SQL + 口径说明 + 性能注意
- 操作型：步骤 + 前置检查 + 回滚/验证
- 文档型：改动位置 + 内容摘要

## 落地运行机制

| 环节 | 落地机制 |
| --- | --- |
| 问题入口 | 用户用自然语言提出接入、排障、SQL、路由解释、回放补数等问题 |
| 领域路由 | Agent 根据 `AGENTS.md` 自动进入 access、standardization、shared schema 或 runbook 路径 |
| 证据获取 | 优先读取 `docs/`，必要时读取代码、脚本、配置和 Data Suite 只读 SQL 结果 |
| 安全控制 | 所有涉及 Spark、Kafka、HDFS、HBase、生产任务的动作都要求显式授权 |
| 答案交付 | 输出结论、证据、风险、SQL、文件改动计划或验证步骤 |
| 知识回流 | 新接入、排障结论、HBase/Hive 映射和高频 SQL 反向沉淀到 `docs/` |
| 持续维护 | 通过 checklist、catalog 校验、case 沉淀和 AGENTS.md 对齐保持知识可用 |

## 安全治理

```mermaid
%%{init: {"theme": "base", "themeVariables": {"background": "#ffffff", "primaryColor": "#f8fafc", "primaryBorderColor": "#94a3b8", "primaryTextColor": "#0f172a", "lineColor": "#64748b", "fontFamily": "Inter, Arial, sans-serif"}} }%%
flowchart TB
    Q["请求识别<br/>判断问题类型、影响范围、是否需要执行"]
    C["风险判断<br/>是否改变状态<br/>是否触达 Kafka / HDFS / HBase / Spark"]
    R["只读路径<br/>读取 docs / code<br/>执行 SELECT / DESCRIBE / explain"]
    T["测试路径<br/>dry-run、测试 topic、局部验证"]
    B["授权拦截<br/>生产写操作必须显式确认"]
    V["交付输出<br/>结论、证据、风险、验证步骤"]

    Q --> C
    C --> R --> V
    C --> T --> V
    C --> B --> V

    classDef intake fill:#ffedd5,stroke:#f97316,stroke-width:2px,color:#7c2d12
    classDef decision fill:#f8fafc,stroke:#64748b,stroke-width:2px,color:#0f172a
    classDef allow fill:#dcfce7,stroke:#22c55e,stroke-width:2px,color:#14532d
    classDef test fill:#dbeafe,stroke:#3b82f6,stroke-width:2px,color:#1e3a8a
    classDef block fill:#fee2e2,stroke:#ef4444,stroke-width:2px,color:#7f1d1d
    classDef output fill:#fae8ff,stroke:#c026d3,stroke-width:2px,color:#701a75

    class Q intake
    class C decision
    class R allow
    class T test
    class B block
    class V output
```

| 风险 | 控制措施 |
| --- | --- |
| 误触发生产写操作 | `AGENTS.md` 明确禁止未授权 Spark submit、Kafka、HDFS、HBase 写入 |
| 错误使用 Data Suite | 仅允许 Chrome Codex extension 执行只读 SQL，不使用 DevTools 或内置浏览器操作 Data Suite |
| source 不被 Java 支持 | 强制检查 `AccessUtil`、`Core`、schema |
| 文档与代码漂移 | 回答依赖代码/配置复核，access catalog 修改后生成和校验 |
| 口径混淆 | 输出中显式说明 region/source/messageType、数据日期、T+N 偏移和 diff 口径 |

## 汇报价值

### 面向工程团队

- 新人可以从一个问题进入正确模块
- 常见接入和排障流程被标准化
- 减少重复问答和口口相传
- 把隐性经验变成可执行规则

### 面向运维与稳定性

- 降低误操作生产系统风险
- Data Suite 查询限定为只读
- 回放、补数、hot-fix 有统一确认点
- 复杂链路排查更可复现

### 面向知识管理

- `docs/` 成为持续更新的知识资产
- `AGENTS.md` 把文档变成 Agent 可执行流程
- 新案例可以沉淀回 `cases/` 或模块文档
- HBase/Hive、trace、PPSchema 等查询口径统一

## 成功指标

| 指标 | 含义 |
| --- | --- |
| 首答可用率 | 第一次回答是否能直接指导下一步 |
| 文档命中率 | 回答是否能引用到正确文档入口 |
| 证据完整度 | 是否包含代码、配置、SQL 或样本依据 |
| 安全拦截数 | 多少潜在写操作被要求确认或转测试路径 |
| 接入方案复用率 | 新 source 接入是否复用既有模板 |
| 文档回流数 | 问答后新增或修正的 docs 数量 |

## 当前状态

当前已经具备的基础：

| 层级 | 状态 |
| --- | --- |
| 文档总入口 | `docs/README.md` 已维护当前结构与阅读路径 |
| 领域文档 | `access` 和 `standardization` 已有较完整 README / agent-usage / routing / contract 文档 |
| Agent 规则 | `AGENTS.md` 已定义路由、阅读顺序、安全规则和输出期望 |
| 工具链 | Chrome Codex extension、Data Suite 只读 SQL、access catalog generator 已纳入流程 |
| 公共知识 | HBase-Hive、Trace、ODS、PP 等共享 schema 已开始沉淀 |

## 演进路线

```mermaid
%%{init: {"theme": "base", "themeVariables": {"background": "#ffffff", "primaryColor": "#f8fafc", "primaryBorderColor": "#94a3b8", "primaryTextColor": "#0f172a", "lineColor": "#64748b", "fontFamily": "Inter, Arial, sans-serif"}} }%%
flowchart LR
    P1["阶段一<br/>知识底座稳定化<br/>补齐模块 docs<br/>完善 shared configs / schemas<br/>沉淀高频 SQL"]
    P2["阶段二<br/>问答 Playbook 标准化<br/>固定 access onboarding 模板<br/>固定 routing / trace 模板<br/>Data Suite 只读 SQL 模板化"]
    P3["阶段三<br/>知识闭环维护<br/>问答后回流 docs/cases<br/>docs lint / checklist<br/>AGENTS.md 与 docs 定期对齐"]

    P1 --> P2 --> P3

    classDef phase1 fill:#ecfeff,stroke:#06b6d4,stroke-width:2px,color:#155e75
    classDef phase2 fill:#eef2ff,stroke:#6366f1,stroke-width:2px,color:#312e81
    classDef phase3 fill:#fdf4ff,stroke:#c026d3,stroke-width:2px,color:#701a75

    class P1 phase1
    class P2 phase2
    class P3 phase3
```

### 阶段一：知识底座稳定化

- 补齐 `aggregate/control/fusion/distribute` 的 detailed docs
- 为 `shared/configs/config-map.md` 和 `env-diff.md` 补真实配置表
- 将高频 SQL 模板沉淀到 `runbooks/` 或 `shared/schemas/`

### 阶段二：问答 Playbook 标准化

- 为 access onboarding、standardization routing、trace 排查建立固定问答模板
- 将 Data Suite 只读检查 SQL 模板化
- 为 HBase/Hive 关系表补全全 region 映射和字段解析模板

### 阶段三：知识闭环维护

- 每次接入、排障、补数后要求生成 case 或更新模块文档
- 对 `docs/` 增加 lint/checklist，检查必要章节和链接
- 将 `AGENTS.md` 与 docs 的触发规则定期对齐

## 汇报话术

可以在汇报中用下面这段话概括：

```text
我们把 pipeline-stream 的文档、代码、脚本和操作规约统一包装成一套智能问答系统。
docs/ 负责沉淀知识，AGENTS.md 负责把知识变成可执行的 Agent 流程。
用户只需要用自然语言提问，系统会自动识别 access、standardization、HBase/Hive、回放补数等场景，
按指定文档和代码路径收集证据，在安全边界内给出可验证的工程答案。
这套方案既能提升新人学习和日常排障效率，也能降低生产误操作风险，并把每次问答反向沉淀为可维护知识资产。
```
