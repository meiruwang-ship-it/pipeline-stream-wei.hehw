# Standardization Operation

## Purpose

说明标准化阶段如何处理运营类消息：

- `merge`
- `split`
- `split_specified_cluster`
- `split_independent_cluster`
- `split_no_reverse`
- `multi_merge`

## Entry

在 `StandardizationFlinkMainTH` 中，普通输入会先按 `messageType` 分流。

以下消息会进入 `Operation`：

- `merge`
- `split`
- `split_specified_cluster`
- `split_independent_cluster`
- `split_no_reverse`
- `multi_merge`

对应代码：

- `src/main/java/com/shopee/map/standardization/Operation.java`

## What Operation Does

`Operation.flatMap` 的主流程是：

1. 读取 trace 基础信息
2. 从 HBase 读取 ODS
3. 把 ODS 解析为 `OperationOdsSchema`
4. 调 `operationMQ(...)`
5. 组装 `MQSchema`
6. 发往标准化输出 Kafka

和普通国家标准化不同，它不会经过：

- `GetODSContent*`
- `RgcProcess`
- `NerProcess*`
- `FillPPSchema*`

因为 operation 本质不是“把原始地址转 PP”，而是“把运营动作转成下游理解的控制消息”。

## operationMQ Mapping

`operationMQ` 会根据 `fix_type` 映射到不同 `message_type`：

- `merge`
- `split`
- `split_specified_cluster`
- `split_independent_cluster`
- `split_no_reverse`
- `multi_merge`

然后把关键信息填进 `StandardSchema`：

- `pp_id`
- `index_id`
- `other_index_id`
- `other_index_ids`
- `source = operation`
- `message_type`

## Important Branches

### merge

- 主 index 放在 `index_id`
- 被并入的 index 放在 `other_index_id`

### split

- 需要 `ppid`
- 需要 `index`

### split_specified_cluster

- 同时带 `ppid / index / other_index`

### split_independent_cluster

- 以 `ppid + index` 为主

### split_no_reverse

- 以 `ppid + index` 为主

### multi_merge

- 主 index 放在 `index_id`
- 其他 index 放在 `other_index_ids`
- 会对 other index 做去重

## Output Semantics

operation 输出的仍是 `MQSchema`，但语义和普通标准化不同：

- `pp_json` 不是核心
- `standard_info` 里的 index/pp 关系才是核心
- 下游更关心它表达的是哪种运营动作

## Related Code

- `src/main/java/com/shopee/map/standardization/Operation.java`
- `src/main/java/com/shopee/map/utils/AccessUtil.java`
