# System Overview

## Purpose
说明 `pipeline-stream` 在整体地图数据处理链路中的位置，以及各主模块的职责边界。

## Scope
覆盖 `access`、`standardization`、`aggregate`、`control`、`fusion`、`distribute` 的高层关系。
同时补充说明在线 HBase 状态如何进入 Hive 分析层。

## Main Modules
- `access`: 接入入口，包含上游离线预处理、Kafka 投递、Flink 消费与标准接入逻辑
- `standardization`: 国家/来源维度的地址与 POI 标准化处理
- `aggregate`: 聚合多来源或多阶段结果
- `control`: 控制链路、Join、写入和控制面流程
- `fusion`: 与 ES/HBase/S3 等外部系统协同的融合逻辑
- `distribute`: 最终分发、落盘、下游消费准备

## End-To-End
```text
offline data / source data
  -> preprocess (python / scripts)
  -> send to access kafka
  -> access flink
  -> standardization
  -> aggregate
  -> control
  -> fusion / distribute
```

## Analysis Layer
主处理链路中的关键状态会沉淀到 HBase，再同步到 Hive，并在 Hive 侧进一步解析成适合 SQL 分析的 schema 表。

相关说明见：
- [hbase-to-hive-analytics-flow.md](/Users/wei.hehw/cursor/pipeline-stream/docs/architecture/hbase-to-hive-analytics-flow.md)
- [shared/schemas/hbase-hive.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/hbase-hive.md)

## Related Code
- `src/main/java/com/shopee/map/access`
- `src/main/java/com/shopee/map/standardization`
- `src/main/java/com/shopee/map/aggregate`
- `src/main/java/com/shopee/map/control`
- `src/main/java/com/shopee/map/fusion`
- `src/main/java/com/shopee/map/distribute`

## Related Config
- `src/main/resources/accessConfig*.json`
- `src/main/resources/standardizationConfig*.json`
- `src/main/resources/aggregateConfig*.json`
- `src/main/resources/controlConfig*.json`
- `src/main/resources/fusionConfig*.properties`
