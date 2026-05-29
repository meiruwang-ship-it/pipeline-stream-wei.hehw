# Fusion Module

## Purpose

聚合完成后的融合模块把“待写入母库的 PP/关系变更”组织成最终的 `IndexSchema`，并同步更新：

- HBase 索引表（`MAP:map_poi__index*`）
- Elasticsearch 索引
- 分发侧/聚合侧的回流消息

本模块与 standardization 类似，属于 **下游聚合后的统一落盘与索引构建层**。

## What this module does

- 把控制流（standardization、aggregate、datamining、运营平台）转成 `IndexSchema` 的最终形态
- 决定是否做真正融合、仅补充别名，或直接黑洞删除
- 写回 HBase 索引并同步 ES
- 维护父子点关系（`parent_id` / `child_ids`）
- 保留并透传 `trace` 到下游，带上融合过程事件与错误码

## Position In Pipeline

- 上游入口：`Control` 中的 `standardtoFusionDataStream / aggregatetoFusionDataStream / dataminingtoFusionStream`
- 核心处理算子：`FusionRichMapFunction`
- 写侧与分发衔接：`HbaseWriteFunction`、`OutputToDistributeTag`、`OutputToAggregateTag`

## Read Order

- [README.md](README.md)
- [overview.md](overview.md)
- [flink-pipeline.md](flink-pipeline.md)
- [config.md](config.md)
- [es-hbase-s3.md](es-hbase-s3.md)
- [troubleshooting.md](troubleshooting.md)

## Core Classes

- `src/main/java/com/shopee/map/fusion/FusionRichMapFunction.java`
- `src/main/java/com/shopee/map/fusion/HbaseUtil.java`
- `src/main/java/com/shopee/map/fusion/ESUtil.java`
- `src/main/java/com/shopee/map/fusion/FusionConfig.java`
- `src/main/java/com/shopee/map/fusion/DynamicConfig.java`
- `src/main/java/com/shopee/map/fusion/LabelCompletenessType.java`
- `src/main/java/com/shopee/map/control/HbaseWriteFunction.java`

## Related Control Stage

- `src/main/java/com/shopee/map/control/Control.java`
- `src/main/java/com/shopee/map/control/OutputToAggregateTag.java`
- `src/main/java/com/shopee/map/control/OutputToDistributeTag.java`

## Related Schema

- `src/main/java/com/shopee/map/schema/IndexSchema.java`
- `src/main/java/com/shopee/map/schema/ControlMessage.java`
- `src/main/java/com/shopee/map/schema/ControlMQSchema.java`
- `src/main/java/com/shopee/map/schema/TraceMsg.java`
