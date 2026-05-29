# End-To-End Flow

## Purpose
按数据流顺序描述从上游原始数据到下游分发的完整链路。

## Scope
这里只讲阶段边界和输入输出，不展开每个模块内部实现。
同时补充主处理链路之后的 HBase -> Hive 分析链路入口。

## Stages
1. 上游原始数据准备
2. 离线预处理与格式整理
3. 写入 `access` Kafka
4. `access` Flink 接入与标准输入封装
5. `standardization` 标准化
6. `aggregate` 聚合
7. `control` 控制流处理
8. `fusion` / `distribute` 下游输出

## Analytics Extension
在线主链路之后，关键状态会继续进入分析链路：

9. 写入 HBase
10. `hbase2hive` 同步到 Hive
11. 基于 schema 解析原始列和 JSON
12. 基于解析表做统计分析和专项 SQL

## Related Docs
- [system-overview.md](/Users/wei.hehw/cursor/pipeline-stream/docs/architecture/system-overview.md)
- [hbase-to-hive-analytics-flow.md](/Users/wei.hehw/cursor/pipeline-stream/docs/architecture/hbase-to-hive-analytics-flow.md)
- [modules/access/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/README.md)
