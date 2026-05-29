# Access Snapshot

## Purpose
`snapshot` 用于维护已入库原始数据的全量快照或最新分区，不属于接入预处理或 Kafka 投递阶段。

## Typical Responsibilities
- 将已入库原始数据合并到全量表最新分区
- 构建最新状态快照
- 执行按 key 去重、覆盖、补跑或回灌逻辑

## Layout
- `src/access_snapshot/`: Python 包源码
- `configs/`: 快照任务配置
- `examples/`: 输入输出样例
- `tests/`: 测试与校验

## Relationship To Docs
- 文档入口见 [docs/modules/access/full-table-snapshot.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/full-table-snapshot.md)
