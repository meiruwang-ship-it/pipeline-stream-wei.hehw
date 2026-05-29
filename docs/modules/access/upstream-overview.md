# Access Upstream Overview

## Purpose
描述进入 `access` Flink 之前的完整上游链路。

## Scope
包括原始来源、Python 离线预处理、Kafka 投递，不展开 `access` Flink 内部实现。

## Questions This Doc Should Answer
- 上游数据来自哪些源
- 哪些 Python 脚本负责清洗、转换、补字段
- 预处理产物是什么格式
- 谁把数据发送到 `access` Kafka
- Kafka topic、key、分区策略是什么

## Actual Flow
```text
Hive / HDFS upstream source
  -> access_tools/preprocess/* 按国家和 source 做离线清洗
  -> 写入 HDFS 临时层 stream_pipeline_ods_tmp_3
  -> access_tools/producer/* 从临时层读取并补 version
  -> 发送到 access Kafka
  -> AccessFlinkMain 消费 high / mid / low priority topic
```

## Historical Source Categories

旧架构文档按“静态数据源 / 流式数据源”描述 access 上游来源。当前工程中这个分类仍可作为理解入口，但实际实现已经落到更具体的脚本和 source 分支：

- 离线或批量数据通常先经 `access_tools/preprocess` 清洗，再由 producer 投递 Kafka。
- 实时或近实时数据最终也要满足同一个 Kafka 外层契约。
- Java access 层不会根据“静态 / 流式”这个概念自动路由，而是根据 `source`、`region` 和 ODS schema 分支处理。
- 旧文档中提到的“抽取、diff、发送 ODS MQ”在当前链路里分别对应预处理/producer、`ODSSource` HBase 内容比对、`ODSOutputKafkaProcessFunction` 输出。

## Preprocess Organization
当前预处理脚本位于 `access_tools/preprocess/src/access_preprocess/`，按国家目录拆分：
- `br/`
- `id/`
- `my/`
- `ph/`
- `th/`
- `vn/`

每个国家目录下通常再按 source 拆脚本，例如：
- `*_google_preprocess_insert.py`
- `*_user_preprocess_insert.py`
- `*_spx_preprocess_insert.py`
- `*_foody_preprocess_insert.py`

这说明当前的组织方式是“国家 + source 一脚本”，而不是统一框架驱动。

## Producer Organization
当前投递脚本位于 `access_tools/producer/src/access_producer/`，主要分两类：
- `routine/`: 例行任务使用的投递脚本
- `non_routine/`: 一次性补数、专题重投或非常规投递脚本

例行脚本已经明确标注“workflow 会使用，不要随意改动”，说明它们属于正式调度链路的一部分。

## Intermediate Storage
预处理后的数据统一写入 HDFS 临时层：
- `hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3`

常见分区形式：
- `region=<REGION>/source=<SOURCE>/grass_date=<YYYY-MM-DD>`

## Output To Access Kafka
- `test` 环境写入 `map_poi_access_test`
- `prod` 环境写入 `map_poi_access`

随后由 Flink `access` 入口继续路由到 high / mid / low priority 下游处理 topic。

## Related Code
- `access_tools/preprocess`
- `access_tools/producer`
- `scripts`
- `examples/standardization-local-mock`
