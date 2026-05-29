# Access Full Table Snapshot

## Purpose
说明如何将已经入库的原始数据合并到全量表的最新分区，以及这类代码应该放在哪里。

## Scope
覆盖：
- 已入库原始数据的全量表维护
- 最新分区生成
- merge / dedup / backfill 类任务

不覆盖：
- 上游 preprocess
- Kafka producer
- `access` Flink 实时接入

## Recommended Location
这类代码建议放在：
- `access_tools/snapshot/`

而不是放在：
- `access_tools/preprocess/`
- `access_tools/producer/`

## Why Separate It
职责边界不同：

1. `preprocess/`
- 原始数据 -> 接入中间层

2. `producer/`
- 中间层 -> `access` Kafka

3. `snapshot/`
- 已入库原始数据 -> 全量表最新分区

`snapshot` 已经属于“批式沉淀 / 快照维护”任务，不再是单纯的接入入口任务。

## Suggested Layout
```text
access_tools/snapshot/
  README.md
  pyproject.toml
  requirements.txt
  src/access_snapshot/
    main.py
    merge_latest_partition.py
  configs/
  examples/
  tests/
```

## Typical Questions This Module Should Answer
- 输入表是什么
- 输出全量表是什么
- “最新分区”定义是什么
- merge key 是什么
- 同 key 多版本保留哪条
- 是否按 `mtime` / `grass_date` / 业务时间覆盖
- 回灌和补跑怎么做

## Suggested Job Pattern
常见处理模式：

1. 读取已入库原始数据或历史全量表
2. 读取目标最新分区或历史最新快照
3. 按业务 key 做 merge
4. 按时间、版本或优先级去重
5. 生成新的最新分区
6. 写回目标全量表

## Recommended Next Docs
后续建议再补：
- 最新分区定义
- merge key 规则
- 去重优先级规则
- 回灌与补跑 runbook

## Related Code
- `access_tools/snapshot`
