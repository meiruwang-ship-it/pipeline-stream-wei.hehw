# HBase Integration / HBase 集成

## Purpose / 作用

HBase is used by aggregate to read PP data and to update limited PP processing state. It is not the component that creates or persists final fused indexes in the aggregate main flow.

Aggregate 使用 HBase 读取 PP 数据，并在少数情况下更新 PP 的处理状态。它不是 aggregate 主流程中创建或持久化最终融合 index 的组件。

The main aggregate path reads PP by `pp_id`, recalls candidate indexes from ES, decides an aggregate binding, and sends the result to Kafka for downstream processing.

Aggregate 主流程会按 `pp_id` 读取 PP，从 ES 召回候选 index，做绑定决策，然后把结果写入 Kafka 给下游处理。

## Main Classes / 主要类

- `RecallPPProcessFunction`: reads PP from HBase before ES recall.
- `SimProcessFunction`: updates the PP when aggregate failed state needs to be marked or cleared.
- `com.shopee.map.fusion.HbaseUtil`: HBase utility used by aggregate runtime.
- `com.shopee.map.standardization.PPHbase`: broader static HBase helper used mainly by standardization and tests; it is not the primary helper in `AggregateFlinkMainAsync`.

- `RecallPPProcessFunction`：ES 召回前从 HBase 读取 PP。
- `SimProcessFunction`：在需要标记或清除 aggregate 失败状态时更新 PP。
- `com.shopee.map.fusion.HbaseUtil`：aggregate 运行时使用的 HBase 工具类。
- `com.shopee.map.standardization.PPHbase`：标准化模块和测试中更多使用的静态 HBase 工具；不是 `AggregateFlinkMainAsync` 主流程的主要工具类。

## Read Path / 读取流程

`RecallPPProcessFunction.open()` initializes:

`RecallPPProcessFunction.open()` 初始化：

```java
hbase = new com.shopee.map.fusion.HbaseUtil(config.hbase_security_passwd, isTestEnv);
```

For normal control messages, `flatMap()` reads:

普通 control 消息会在 `flatMap()` 中读取：

```java
hbase.readFromPPTable(aggregateMessage.inputMessage.pp_id, aggregateMessage.region, traceMsg)
```

The value is expected from column family `s`, column `info`, and is deserialized into `PPSchema`.

读取的值来自列族 `s`、列 `info`，并反序列化为 `PPSchema`。

When the PP is missing or invalid, aggregate marks:

当 PP 缺失或无效时，aggregate 会标记：

- event: `pp_not_found`
- error code: `pp_not_found_in_hive`
- error state: `set_error_state`

- event：`pp_not_found`
- error code：`pp_not_found_in_hive`
- error 状态：`set_error_state`

Special input paths can bypass HBase. For `stat` priority or `TestAGGModule`, `RecallPPProcessFunction` reads `pp_json` from the Kafka message itself.

特殊输入会绕过 HBase。对于 `stat` priority 或 `TestAGGModule`，`RecallPPProcessFunction` 会直接从 Kafka 消息中的 `pp_json` 读取 PP。

## Write Path / 写入流程

Aggregate has only limited PP write behavior in the current main path:

当前 aggregate 主流程只有有限的 PP 写入行为：

- If processing ends with `traceMessage.has_error`, `SimProcessFunction` writes `aggregate_failed` into `pp.extra_info` and updates the PP.
- If processing succeeds and the PP previously had `aggregate_failed`, `SimProcessFunction` removes that tag and updates the PP.
- For `stat` priority and `TestAGGModule`, this PP update is skipped.

- 如果处理结束时 `traceMessage.has_error=true`，`SimProcessFunction` 会把 `aggregate_failed` 写入 `pp.extra_info` 并更新 PP。
- 如果处理成功且 PP 之前存在 `aggregate_failed`，`SimProcessFunction` 会移除该 tag 并更新 PP。
- 对于 `stat` priority 和 `TestAGGModule`，会跳过这个 PP 更新。

The update method is:

更新方法是：

```java
hbase.updatePP(pp, pp.getRegion(), traceMsg)
```

Aggregate does not write final index objects to HBase in this main flow. Final index persistence belongs to downstream fusion/storage logic.

Aggregate 主流程不会向 HBase 写最终 index 对象。最终 index 持久化属于下游 fusion/storage 逻辑。

## Table Resolution / 表名解析

`fusion.HbaseUtil` loads table and cluster metadata from `FusionConfig`:

`fusion.HbaseUtil` 通过 `FusionConfig` 加载表名和集群元数据：

- Test mode: `fusionConfig_test.properties`
- Production mode: `fusionConfig.properties`

- 测试环境：`fusionConfig_test.properties`
- 生产环境：`fusionConfig.properties`

Important HBase table config keys in `fusion.HbaseUtil`:

`fusion.HbaseUtil` 中的重要 HBase 表配置 key：

- `pp_table_name`
- `pp_table_name_for_region_json`
- `index_table_name`
- `index_table_name_for_region_json`
- `vector_table_name`
- `vector_table_name_for_region_json`
- `hbase_split_table_enable`
- `hbase.zookeeper.quorum`
- `zookeeper.znode.parent`

When `hbase_split_table_enable` is true, table names are resolved by lower-case region keys. If no region-specific table exists, the utility falls back to the default table and records a trace event such as `not_unique_pp_table_for_region`.

当 `hbase_split_table_enable=true` 时，表名会按小写 region key 解析。如果找不到 region 专属表，工具类会回退到默认表，并记录类似 `not_unique_pp_table_for_region` 的 trace event。

## Connection / 连接方式

`fusion.HbaseUtil` creates an HBase connection with:

`fusion.HbaseUtil` 创建 HBase 连接时会设置：

- `hbase.security.authentication`
- `hbase.zookeeper.quorum`
- `zookeeper.znode.parent`
- HBase token password passed from `AggregateConfig.hbase_security_passwd`

- `hbase.security.authentication`
- `hbase.zookeeper.quorum`
- `zookeeper.znode.parent`
- 从 `AggregateConfig.hbase_security_passwd` 传入的 HBase token password

The table handles are cached in `OpenedHbaseTableMap` to avoid reopening the same table repeatedly.

表对象会缓存在 `OpenedHbaseTableMap` 中，避免重复打开同一张表。

## AggregateConfig Fields / AggregateConfig 字段

`AggregateConfig` contains these HBase-related fields:

`AggregateConfig` 包含以下 HBase 相关字段：

- `hbase_security_authentication`
- `hbase_security_user`
- `hbase_security_passwd`
- `hbase_zookeeper_quorum`
- `hbase_zookeeper_znode_parent`

In the current aggregate main path, only `hbase_security_passwd` is passed directly into `fusion.HbaseUtil`; table names and quorum/znode are resolved by `fusionConfig*.properties`.

在当前 aggregate 主流程中，只有 `hbase_security_passwd` 被直接传给 `fusion.HbaseUtil`；表名、quorum 和 znode 由 `fusionConfig*.properties` 解析。

## Related Vector Cache / 相关向量缓存

Both `fusion.HbaseUtil` and `standardization.PPHbase` contain vector table helper methods. The current `AggregateFlinkMainAsync` vector recall path reads vectors from `pp.extra_info.pp_vector_list_json` and uses Milvus/ES for vector candidates; it does not read vectors from HBase in the active code path.

`fusion.HbaseUtil` 和 `standardization.PPHbase` 都包含 vector table helper 方法。当前 `AggregateFlinkMainAsync` 的向量召回路径从 `pp.extra_info.pp_vector_list_json` 读取向量，并使用 Milvus/ES 处理向量候选；当前活跃代码路径不会从 HBase 读取向量。

## Debug Events / 调试事件

Useful trace events:

常用 trace event：

- `read_pp_table`
- `hbase_table_in_cache`
- `hbase_table_not_in_cache`
- `hbase_table_put_in_cache`
- `pp_found`
- `pp_not_found`
- `has_error_need_update_pp_hbase`
- `update_failed_pp_done`
- `remove_tag_aggregate_failed`

These events show whether PP data came from the expected table, whether table caching worked, and whether aggregate wrote any PP status updates.

这些 event 可以帮助确认 PP 是否来自预期表、表缓存是否命中，以及 aggregate 是否写入了 PP 状态更新。

## Operational Notes / 运行注意事项

- Aggregate reads PP from HBase before ES recall.
- `stat` and test aggregate messages can carry PP JSON directly and skip HBase read.
- HBase table names are owned by fusion config in the active aggregate helper.
- Aggregate should not be treated as the component that writes final index data to HBase.
- Do not document or copy real HBase credentials in this directory.

- Aggregate 在 ES 召回前读取 HBase 中的 PP。
- `stat` 和测试 aggregate 消息可以直接携带 PP JSON，从而跳过 HBase 读取。
- 当前 aggregate helper 使用的 HBase 表名由 fusion config 管理。
- 不应把 aggregate 视为写最终 index 数据到 HBase 的组件。
- 不要在该目录记录或复制真实 HBase 凭证。
