# pipeline-stream Docs

## Purpose
这套文档库用于沉淀 `pipeline-stream` 的系统设计、模块职责、上游数据进入方式、运行手册和专题案例。

## How To Read
- 新人先看 [architecture/system-overview.md](/Users/wei.hehw/cursor/pipeline-stream/docs/architecture/system-overview.md)
- 关注入口链路先看 [modules/access/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/README.md)
- 按模块查实现看 `modules/*`
- 查公共数据结构和配置看 `shared/*`
  - HBase 同步到 Hive 后怎么分析，先看 [shared/schemas/hbase-hive.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/hbase-hive.md)
- 查排障和操作手册看 `runbooks/*`
- 查专题分析和真实案例看 `cases/*`
- Hermes/Codex 交接 Data Suite 只读检查看 [runbooks/agent-handoff-orchestrator.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/agent-handoff-orchestrator.md)

## Topology
```text
offline source
  -> access upstream preprocess / producer
  -> access flink
  -> standardization
  -> aggregate
  -> control
  -> fusion / distribute
```

## Directory Map

| Directory | Role | When To Use |
| --- | --- | --- |
| `architecture/` | 系统级说明、全链路视图、术语表 | 新人了解整体链路、模块边界、端到端数据流时先看这里 |
| `modules/` | 按业务模块拆分的实现说明 | 查某个 Flink 模块、上游脚本、输入输出、配置、排障时看这里 |
| `shared/` | 跨模块复用的 schema、配置、公共组件说明 | 查 ODS/PP/Trace/HBase-Hive、公共 config、公共工具类时看这里 |
| `runbooks/` | 跨模块操作手册 | 执行回放、补数、Data Suite 查询、HBase-Hive 备份链路监控、Kafka 调试、Kibana 排查、插件安装时看这里 |
| `cases/` | 专题分析和真实案例 | 查历史问题、国家专项分析、一次性调研结论时看这里 |
| `adr/` | 文档或架构决策记录 | 查“为什么文档这样组织”或后续重要决策背景时看这里 |
| `design/` | 方案设计目录 | 新增较大的方案设计、改造设计时使用；当前智能问答方案见 [design/intelligent-qa-solution.md](/Users/wei.hehw/cursor/pipeline-stream/docs/design/intelligent-qa-solution.md) |

## Current Structure

### `architecture/`

| File | Role |
| --- | --- |
| `system-overview.md` | 项目在地图数据处理链路里的位置，以及 `access -> standardization -> aggregate -> control -> fusion/distribute` 的职责边界 |
| `end-to-end-flow.md` | 按数据流顺序描述从上游原始数据到下游分发的阶段边界 |
| `glossary.md` | 统一 ODS、PP、RGC、NER、Local Mock、Runbook 等项目术语 |

### `modules/`

| Module | Role | Main Entry |
| --- | --- | --- |
| `access/` | 入口模块，覆盖上游离线预处理、Kafka producer、access Flink、接入契约和新源 onboarding | [modules/access/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/README.md) |
| `standardization/` | 标准化模块，覆盖 ODS 内容提取、国家处理、RGC/NER、PPSchema 组装、hot-fix/operation/risk 分支 | [modules/standardization/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/README.md) |
| `aggregate/` | 聚合模块，记录聚合阶段的 overview、Flink pipeline、输入输出、配置和排障 | [modules/aggregate/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/aggregate/README.md) |
| `control/` | 控制模块，记录 control pipeline、HBase join、hot-fix、local mock、配置和排障 | [modules/control/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/control/README.md) |
| `fusion/` | 融合模块，记录与 ES/HBase/S3 等外部系统协同的融合逻辑、配置和排障 | [modules/fusion/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/fusion/README.md) |
| `distribute/` | 分发模块，记录最终分发、bucket strategy、sink、配置和排障 | [modules/distribute/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/distribute/README.md) |

模块内文件大致按下面口径组织：

| File Pattern | Role |
| --- | --- |
| `README.md` | 模块入口和推荐阅读顺序 |
| `overview.md` | 模块职责、边界和高层流程 |
| `flink-pipeline.md` | Flink 主链路、算子顺序、分支和 side effect |
| `input-output.md` | 输入 MQ/Hive/HDFS 与输出 MQ/HBase/Hive 的结构说明 |
| `config.md` | 模块配置文件、关键配置项和 test/prod 差异 |
| `local-mock.md` | 本地或离线 mock 调试方法 |
| `troubleshooting.md` | 常见问题、排查入口和验证 SQL |
| `maintenance.md` | 文档/脚本/配置维护规则 |
| `country-*.md` | 国家化逻辑，当前主要集中在 `standardization` |
| `hot-fix.md` / `operation.md` / `risk.md` | 特殊业务分支说明，主要集中在 `standardization` 和 `control` |

`access/` 额外承担上游接入维护，因此包含：

| File | Role |
| --- | --- |
| `upstream-overview.md` | 上游 Hive/HDFS source 到 preprocess/producer 的整体视图 |
| `offline-preprocess.md` | Python/Spark 预处理脚本模式和字段生成规则 |
| `kafka-producer.md` | routine/non-routine producer 读取临时层并发送 access Kafka 的规则 |
| `onboarding-spec.md` | 新数据源接入方案模板和检查项 |
| `decision-rules.md` | 判断 routine、non-routine、hot-fix、Java 改造等路径 |
| `field-contracts.md` | `content_str/source/region/grass_date/version` 等契约 |
| `source-contracts.md` | `user/google/spx_driver/foody` 等 source 口径 |
| `coverage-matrix.md` / `access-manifest.yaml` | 由工具生成的接入覆盖矩阵和脚本目录索引 |

`standardization/` 额外承担国家化与 PPSchema 维护，因此包含：

| File | Role |
| --- | --- |
| `flow-diagram.md` | 标准化主链路流程图 |
| `processing-matrix.md` | source、region、messageType 到处理分支的矩阵 |
| `common-operators.md` | 公共算子和通用处理步骤 |
| `source-to-ppschema-mapping.md` | source payload 到 PPSchema 字段的映射 |
| `fmt-pfmt-rules.md` | formatted / partial formatted address 生成规则 |
| `ppschema-*` | PPSchema 结构、速查、示例和 Agent 使用指南 |
| `country-*.md` | 各国家特化逻辑和例外规则 |

### `shared/`

| Directory | Role |
| --- | --- |
| `shared/schemas/` | 跨模块数据结构说明，包括 ODS、PP、Aggregate、Trace、HBase to Hive 分析视角 |
| `shared/configs/` | 配置文件映射和环境差异说明 |
| `shared/components/` | 跨模块公共组件、filter、utils 的说明 |

重点入口：

| File | Role |
| --- | --- |
| `shared/schemas/hbase-hive.md` | HBase 表、Hive 同步表、解析表、关系表、JSON 路径和 SQL 模板 |
| `shared/schemas/trace.md` | 跨模块 trace 字段和排查路径 |
| `shared/configs/config-map.md` | 配置文件与模块用途映射 |
| `shared/configs/env-diff.md` | test/prod 等环境关键差异 |

### `runbooks/`

`runbooks/` 放“怎么做”的操作手册，和模块内“是什么/为什么”分开。

| File | Role |
| --- | --- |
| `access-upstream-operations.md` | access 上游操作、临时层、回灌、producer 相关流程 |
| `agent-handoff-orchestrator.md` | Hermes/Codex Data Suite 只读检查交接协议 |
| `datasuite-studio-workflow.md` | Data Suite Studio 使用流程 |
| `datasuite-sql-runner.md` | Data Suite SQL 执行和结果读取方式 |
| `hbase-hive-backup-orchestrator-runbook.md` | HBase2Hive 备份编排器和执行流程 |
| `hbase-hive-backup-chain-catalog.md` | HBase2Hive 备份链路索引，具体任务以 YAML manifest 为准 |
| `sg-llm-hbase-backup-automation.md` | SG_LLM 备份边界、任务层级和操作说明 |
| `sg-hbase-hive-backup-monitor.md` | SG HBase2Hive、解析与下游 ETL 备份链路监控手册 |
| `hot-fix-operations.md` | hot-fix 操作手册 |
| `kafka-debug.md` | Kafka 调试方法 |
| `kibana-trace-analysis.md` | Kibana trace 分析方法 |
| `local-mock-howto.md` | 本地 mock 操作手册 |
| `pipeline3-operation-split-merge-offline-label.md` | Pipeline3.0 分拆、合并、下线、打标操作口径 |
| `merge-operation-template.md` | Merge操作通用方案模板（两两合并/多合并） |
| `ID_multi_merge_10indexes.md` | ID region 10个index合并示例 |
| `replay-backfill.md` | replay/backfill 补数流程 |
| `chrome-codex-extension-offline-install.md` | 团队通用 Chrome Codex 插件离线安装流程 |

### `cases/`

`cases/` 放一次性或专题性质的结论，避免塞进模块长期说明里。

| File | Role |
| --- | --- |
| `sg-llm-case.md` | SG LLM 相关案例 |
| `th-ad3-process-flow.md` | TH AD3 处理流程案例 |

### `adr/`

| File | Role |
| --- | --- |
| `001-doc-structure.md` | 记录文档统一收敛到 `docs/`，并采用“模块为主、公共内容和 runbook 为辅”的结构决策 |

## Writing Rules
- 一个文件只回答一个核心问题
- 文件名保持稳定英文，正文可以中文
- 每篇文档至少包含 `Purpose`、`Scope`、`Related Code`、`Related Config`
- 模块说明、runbook、case 分开放，避免混写

## Priority
建议优先补齐这些文档：
- `modules/access/upstream-overview.md`
- `modules/access/offline-preprocess.md`
- `modules/access/kafka-producer.md`
- `modules/access/flink-pipeline.md`
- `modules/standardization/flink-pipeline.md`
- `modules/control/local-mock.md`
