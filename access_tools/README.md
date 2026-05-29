# Access Tools

## Purpose
`access_tools` 用于承载进入 `access` Flink 之前的 Python 工具链，包括离线预处理和向 `access` Kafka 投递数据的逻辑。

## Layout
- `hotfix/`: 构建和校验 `hot_fix` 操作型接入消息
- `preprocess/`: 离线数据预处理
- `producer/`: 预处理后数据投递到 Kafka
- `snapshot/`: 已入库原始数据合并到全量表最新分区

## Relationship To Docs
- 文档入口见 [docs/modules/access/README.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/README.md)
- 预处理说明对应 [docs/modules/access/offline-preprocess.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/offline-preprocess.md)
- 投递说明对应 [docs/modules/access/kafka-producer.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/kafka-producer.md)
