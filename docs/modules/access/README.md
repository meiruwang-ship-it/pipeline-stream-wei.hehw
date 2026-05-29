# Access Module

## Purpose
`access` 是 pipeline 的入口模块，职责不只包含 Flink 主逻辑，还包含进入 Flink 之前的上游预处理与 Kafka 投递链路。

## Scope
覆盖：
- 离线原始数据如何预处理
- 预处理结果如何发送到 `access` Kafka
- `access` Flink 如何消费并产出下游可用结构

不覆盖：
- `standardization` 内部国家逻辑
- `aggregate`、`control`、`fusion`、`distribute` 的详细实现

## Flow
```text
raw source
  -> offline preprocess
  -> kafka producer
  -> access flink
  -> downstream modules
```

## Read Order
- [agent-usage.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/agent-usage.md)
- [overview.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/overview.md)
- [upstream-overview.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/upstream-overview.md)
- [offline-preprocess.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/offline-preprocess.md)
- [kafka-producer.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/kafka-producer.md)
- [coverage-matrix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/coverage-matrix.md)
- [onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/onboarding-spec.md)
- [decision-rules.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/decision-rules.md)
- [field-contracts.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/field-contracts.md)
- [source-contracts.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/source-contracts.md)
- [hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix.md)
- [hot-fix-onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix-onboarding-spec.md)
- [examples.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/examples.md)
- [templates/access_analysis_template.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/templates/access_analysis_template.md)
- [templates/check_new_source_access.sql](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/templates/check_new_source_access.sql)
- [cases/vincent_streetview_access_analysis.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/cases/vincent_streetview_access_analysis.md)
- [../../runbooks/hot-fix-operations.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/hot-fix-operations.md)
- [maintenance.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/maintenance.md)
- [full-table-snapshot.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/full-table-snapshot.md)
- [access-manifest.yaml](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/access-manifest.yaml)
- [flink-pipeline.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/flink-pipeline.md)
- [input-output.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/input-output.md)
- [config.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/config.md)
- [local-mock.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/local-mock.md)
- [troubleshooting.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/troubleshooting.md)
- [../../runbooks/access-upstream-operations.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/access-upstream-operations.md)

## Maintenance Workflow
每次新增或修改以下内容后：
- preprocess 脚本
- routine / non-routine producer 脚本
- `access` 接入覆盖状态

都应执行：

```bash
python3 access_tools/generate_access_catalog.py
python3 access_tools/validate_access_catalog.py
```

目标是确保：
- `access-manifest.yaml` 与仓库真实文件一致
- `coverage-matrix.md` 与仓库真实覆盖状态一致
- 入口文档和脚本引用没有漂移

## Related Code
- `src/main/java/com/shopee/map/access`
- `access_tools/preprocess`
- `access_tools/producer`
- `examples/standardization-local-mock`
- `scripts`

## Related Config
- `src/main/resources/accessConfig.json`
- `src/main/resources/accessConfigTestEnv.json`
- `src/main/resources/accessConfig_final.json`
