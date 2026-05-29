# Access Overview

## Purpose
介绍 `access` 模块的职责、边界和在全链路中的位置。

## Scope
高层说明 `access` 上游数据进入链路、Flink 入口和与下游的交接方式。

## Responsibilities
- 接住上游离线预处理后的 ODS 增量数据
- 将各国家、各 source 的预处理结果投递到 `access` Kafka
- 消费不同优先级的 `access` topic，并封装成统一 `InputMessage`
- 执行 `Core.processODS`，将结果写入 ODS 下游 Kafka topic
- 将最新 ODS 内容写入 HBase，供标准化阶段按 `ods_id` 回读完整原始内容

## Legacy Architecture Doc Alignment

旧架构文档里把 access 描述为“接入上游数据、做差异判断、产出 ODS 消息”的入口层，这个职责和当前代码一致。

需要按当前代码修正理解的点：

- 当前 source 覆盖远多于旧文档样例，实际名单以 `AccessUtil` 和 `Core.processODS` 为准。
- 新 source 不是只要写入 Kafka 就能接入，必须在 `Core.processODS` 命中 source / region 分支。
- 当前 access 输入外层是 `InputMessage`，关键字段包括 `source / version / region / content_str / trace_id / is_need_distribute`。
- 当前 access 输出对象是 `MsgInfo`，业务消息字段名是 Java 字段 `messageType`，不是标准化输出里的 `message_type`。
- ODS 最新全量内容保存在 HBase，`MsgInfo.ods_id` 是下游标准化回读 ODS 的主键。

## Related Docs
- [upstream-overview.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/upstream-overview.md)
- [flink-pipeline.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/flink-pipeline.md)

## Actual Layout
- Python 上游工具：`access_tools/preprocess`、`access_tools/producer`
- Java/Flink 主链路：`src/main/java/com/shopee/map/access`
- 本地回放样例：`examples/standardization-local-mock`

## Current Upstream Shape
- 预处理脚本当前按 `region/source` 拆分，例如 `my_google_preprocess_insert.py`、`th_user_preprocess_insert.py`
- Producer 当前按 `routine` / `non_routine` 拆分，并继续按国家拆脚本
- 预处理产物统一落到 HDFS 临时层 `stream_pipeline_ods_tmp_3`
- Producer 从该临时层读取分区数据，再发送到 `map_poi_access` 或 `map_poi_access_test`
