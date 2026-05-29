# Elasticsearch Integration / Elasticsearch 集成

## Purpose / 作用

Elasticsearch is the main candidate recall component for aggregate binding.

Elasticsearch 是 aggregate 绑定判断的主要候选召回组件。

After aggregate reads the PP, it uses region-specific ES queries to recall existing index candidates. The recalled candidates are then converted into UDF input, scored, and used to decide whether the PP should bind to an existing index.

Aggregate 读取 PP 后，会按 region 构造 ES 查询召回已有 index 候选。召回结果随后被转换为 UDF 输入、打分，并用于判断 PP 是否应该绑定到已有 index。

## Main Classes / 主要类

- `RecallESProcessFunctionAsync`: asynchronous Flink operator that calls ES and stores recall results in `AggregateMessage`.
- `RecallAsync`: builds and submits async ES search requests.
- `Recall`: owns region-to-index mapping and region-specific query builders.
- `ESUtil`: creates synchronous and asynchronous Elasticsearch Java clients.
- `RecallProcessFunction`: converts recalled ES candidates into similarity request JSON.

- `RecallESProcessFunctionAsync`：异步 Flink 算子，调用 ES 并把召回结果写入 `AggregateMessage`。
- `RecallAsync`：构造并提交异步 ES search request。
- `Recall`：维护 region 到 ES index 的映射，以及各 region 的 query builder。
- `ESUtil`：创建同步和异步 Elasticsearch Java client。
- `RecallProcessFunction`：把 ES 召回候选转换为相似度请求 JSON。

## Client Initialization / Client 初始化

`RecallESProcessFunctionAsync.open()` creates:

`RecallESProcessFunctionAsync.open()` 会创建：

```java
ESUtil.getAsyncESClient(config.es_user, config.es_passwd, config.es_domain, config.es_port)
```

`ESUtil` builds the Elasticsearch Java API client on top of the low-level `RestClient` and `JacksonJsonpMapper`.

`ESUtil` 基于底层 `RestClient` 和 `JacksonJsonpMapper` 构造 Elasticsearch Java API client。

Protocol behavior:

协议行为：

- Uses HTTP by default.
- Uses HTTPS when `es_port == 443`.

- 默认使用 HTTP。
- 当 `es_port == 443` 时使用 HTTPS。

## Region-to-Index Mapping / Region 到 Index 映射

`Recall.getIndex(region, config)` maps regions to config fields:

`Recall.getIndex(region, config)` 将 region 映射到配置字段：

- `ID` -> `es_index_id`
- `TH` -> `es_index_th`
- `VN` -> `es_index_vn`
- `PH` -> `es_index_ph`
- `PH_Risk` -> `es_index_ph_risk`
- `MY` -> `es_index_my`
- `BR` -> `es_index_br`
- `TW` -> `es_index_tw`
- `SG` -> `es_index_sg`

Unknown regions fall back to `es_index_id`.

未知 region 会回退到 `es_index_id`。

For `stat` priority, ES index and recall size can be overridden from PP extra info:

对于 `stat` priority，ES index 和 recall size 可以从 PP 的 extra info 覆盖：

- `es_index`
- `es_recall_num`

## Request Construction / 请求构造

`RecallAsync.recallByPP()` calls:

`RecallAsync.recallByPP()` 会调用：

```java
Recall.getRegionRequest(region, pp, index, recallSize, traceMsg)
```

The query builder is region-specific:

query builder 按 region 区分：

- `ID`: admin/place_type filters plus partial formatted address and optional house number logic.
- `TH`: Thai-specific request builder.
- `VN`: Vietnam-specific request builder.
- `PH` and `PH_Risk`: Philippines-specific request builders.
- `MY`: Malaysia-specific request builder.
- `BR`: Brazil-specific request builder.
- `TW`: Taiwan-specific request builder.
- `SG`: exact `address.formatted_address` and `info.place_type` filters, with routing set to `SG`.

- `ID`：admin/place_type filter，加 partial formatted address，并根据 house number 是否存在使用不同逻辑。
- `TH`：泰国专属 query builder。
- `VN`：越南专属 query builder。
- `PH` 和 `PH_Risk`：菲律宾专属 query builder。
- `MY`：马来西亚专属 query builder。
- `BR`：巴西专属 query builder。
- `TW`：台湾专属 query builder。
- `SG`：精确过滤 `address.formatted_address` 和 `info.place_type`，routing 为 `SG`。

The built request JSON is recorded in trace event `recall_es_async_request`, and also stored in:

构造出的请求 JSON 会记录到 trace event `recall_es_async_request`，并写入：

```java
aggregateMessage.pp.extra_info.es_query
```

## Async Execution / 异步执行

`AggregateFlinkMainAsync` wires ES recall through:

`AggregateFlinkMainAsync` 通过以下方式接入 ES 召回：

```java
AsyncDataStream.orderedWait(
    recallPPStream,
    new RecallESProcessFunctionAsync(isTestEnv, config),
    45000,
    TimeUnit.MILLISECONDS,
    100
)
```

Current behavior:

当前行为：

- Ordered async wait.
- Timeout: `45000` ms.
- Async capacity: `100`.
- A fixed thread pool of `100` is used inside `RecallESProcessFunctionAsync` to wait and complete results.

- 有序异步等待。
- 超时时间：`45000` ms。
- 异步容量：`100`。
- `RecallESProcessFunctionAsync` 内部使用大小为 `100` 的 fixed thread pool 等待并完成结果。

## Result Handling / 结果处理

For each ES hit:

每条 ES hit 会被写入：

- `aggregateMessage.esDatas`
- `aggregateMessage.esDatasScoreListSorted`
- `aggregateMessage.esRecalledIndexIds`

If no ES hit is returned:

如果没有 ES hit：

- `aggregateMessage.esRecallEmpty = true`
- trace event: `es_recall_no_data`

- `aggregateMessage.esRecallEmpty = true`
- trace event：`es_recall_no_data`

If hits exist:

如果存在 hit：

- trace event: `es_recall_data_len`
- ES candidates are passed to `RecallProcessFunction` for similarity request generation.

- trace event：`es_recall_data_len`
- ES 候选会传给 `RecallProcessFunction` 构造相似度请求。

## Error Handling / 异常处理

Important ES error paths:

重要 ES 异常路径：

- Async timeout: event `es_async_query_timeout`, error code `es_query_timeout`.
- Request/build/query exception: event `es_async_query_exception`, error code `es_query_exception`.
- Failed shards: event `es_has_failed_shards`, error code `es_query_failed_shards`.

- 异步超时：event `es_async_query_timeout`，error code `es_query_timeout`。
- 请求构造或查询异常：event `es_async_query_exception`，error code `es_query_exception`。
- shard 失败：event `es_has_failed_shards`，error code `es_query_failed_shards`。

`PH_Risk` has a special skip condition: if partial formatted address is empty, ES recall is skipped and an empty result is set.

`PH_Risk` 有一个特殊跳过条件：如果 partial formatted address 为空，会跳过 ES 召回并设置为空结果。

## Vector Recall Interaction / 与向量召回的关系

Current note: aggregate is not using Milvus in the active configuration. Both current aggregate config resources set `enable_vector` to `false`, so the running main path depends on ES recall only.

当前说明：aggregate 当前实际没有使用 Milvus。现有 aggregate 配置资源中的 `enable_vector` 都是 `false`，因此当前运行主链路只依赖 ES 召回。

The code still keeps an optional vector branch guarded by `config.enable_vector`. If this switch is enabled in the future, `RecallMilvusProcessFunction` can add vector-recalled index IDs, and `Recall.batchRequestByIndexID()` will fetch full ES documents by `_id` for vector candidates not already recalled by ES.

代码中仍保留了一个由 `config.enable_vector` 控制的可选向量分支。如果未来开启该开关，`RecallMilvusProcessFunction` 可以补充向量召回的 index ID，随后 `Recall.batchRequestByIndexID()` 会按 `_id` 从 ES 补齐没有被普通 ES 召回命中的向量候选文档。

## Configuration / 配置管理

ES fields are in `AggregateConfig`:

ES 字段位于 `AggregateConfig`：

- `es_user`
- `es_passwd`
- `es_domain`
- `es_port`
- `es_index_id`
- `es_index_ph`
- `es_index_ph_risk`
- `es_index_th`
- `es_index_my`
- `es_index_vn`
- `es_index_br`
- `es_index_tw`
- `es_index_sg`
- `es_geo_distance`
- `es_recall_size`

The concrete values come from `aggregateConfigTestEnv.json` or `aggregateConfigProdEnv.json`, selected by the `--configFile` runtime argument.

具体值来自 `aggregateConfigTestEnv.json` 或 `aggregateConfigProdEnv.json`，由运行参数 `--configFile` 选择。

Do not document literal credentials or cluster endpoints here.

不要在这里记录真实凭证或集群地址。

## Debug Events / 调试事件

Useful events:

常用事件：

- `init_es_async_client_succeed`
- `init_es_async_client_failed`
- `es_query_async`
- `recall_es_async_request`
- `es_send_async_request_time`
- `es_query_async_took`
- `es_recall_data_len`
- `es_recall_no_data`
- `es_query_has_house_number`
- `es_query_not_has_house_number`
- `es_async_query_exception`
- `es_async_query_timeout`

For recall-quality investigations, start from `recall_es_async_request`, then compare its filters/routing with PP fields and returned `es_recall_data_len`.

分析召回质量时，建议先看 `recall_es_async_request`，再对比 query 中的 filter/routing、PP 字段，以及返回的 `es_recall_data_len`。
