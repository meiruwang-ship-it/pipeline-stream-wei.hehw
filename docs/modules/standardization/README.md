# Standardization Module

## Purpose

`standardization` 负责把 access / extent / hot-fix / operation 等上游消息转成统一的 `PPSchema` 与 `StdMQSchema`，并在落 HBase 前完成：

- ODS 内容提取
- 坐标补 admin 的 RGC
- 地址/名称解析
- 国家级字段标准化
- `PPSchema` 组装
- 过滤、消息类型改写、ODS->PP 映射维护

## Scope

覆盖：

- 标准化主 Flink 作业
- 热修 / operation / risk 标准化
- 国家化处理链路
- 标准化阶段的 HBase 读写与 Kafka 输出

不覆盖：

- `access` 如何写入上游 Kafka
- `aggregate / control / fusion / distribute` 的下游决策

## Read Order

- [agent-usage.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/agent-usage.md)
- [overview.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/overview.md)
- [flink-pipeline.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/flink-pipeline.md)
- [flow-diagram.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/flow-diagram.md)
- [processing-matrix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/processing-matrix.md)
- [playbooks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/playbooks.md)
- [agent-prompt-recipes.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/agent-prompt-recipes.md)
- [input-output.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/input-output.md)
- [documentation-standard.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/documentation-standard.md)
- [fmt-pfmt-rules.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/fmt-pfmt-rules.md)
- [source-to-ppschema-mapping.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/source-to-ppschema-mapping.md)
- [ppschema-agent-guide.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-agent-guide.md)
- [ppschema-structure.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-structure.md)
- [ppschema-cheatsheet.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-cheatsheet.md)
- [ppschema-examples.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-examples.md)
- [config.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/config.md)
- [common-operators.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/common-operators.md)
- [hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/hot-fix.md)
- [operation.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/operation.md)
- [risk.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/risk.md)
- [country-id.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-id.md)
- [country-th.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-th.md)
- [country-vn.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-vn.md)
- [country-ph.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-ph.md)
- [country-my.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-my.md)
- [country-br.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-br.md)
- [country-tw.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-tw.md)
- [country-sg.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/country-sg.md)
- [aformatt-address-compare.md](aformatt-address-compare.md)
- [kibana-index-address.md](kibana-index-address.md)
- [local-mock.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/local-mock.md)
- [maintenance.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/maintenance.md)
- [troubleshooting.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/troubleshooting.md)

## Related Code

- `src/main/java/com/shopee/map/standardization`
- `src/main/resources/standardizationConfig.json`
- `src/main/resources/standardizationConfigTestEnv.json`

## Entry Classes

- `StandardizationFlinkMain`
  老入口，直接走 `Core.processPP`
- `StandardizationFlinkMainTH`
  当前更完整的主作业入口，包含 hot-fix / operation / extent / country split
- `RiskStandardization`
  风控专用标准化入口
