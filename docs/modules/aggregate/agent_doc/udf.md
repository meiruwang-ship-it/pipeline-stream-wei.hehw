# UDF Integration / UDF 集成

## Purpose / 作用

The Python UDF layer scores similarity between the current PP and ES/Milvus recalled index candidates.

Python UDF 层用于计算当前 PP 与 ES/Milvus 召回 index 候选之间的相似度。

The aggregate module uses the score result to decide whether to bind the PP to an existing index or treat it as a new index candidate.

Aggregate 根据 UDF 打分结果判断 PP 是否绑定到已有 index，或作为新 index 候选处理。

## Main Classes / 主要类

- `AggregateFlinkMainAsync`: configures Python runtime, registers UDFs, and runs Table SQL.
- `RecallProcessFunction`: converts PP and recalled candidates into UDF request JSON.
- `SimProcessFunction`: parses UDF result JSON, applies binding logic, and prepares output.
- `UDFResult`: stores individual candidate score/status returned by UDF.

- `AggregateFlinkMainAsync`：配置 Python 运行环境、注册 UDF，并执行 Table SQL。
- `RecallProcessFunction`：将 PP 和召回候选转换为 UDF 请求 JSON。
- `SimProcessFunction`：解析 UDF 结果 JSON，执行绑定逻辑，并准备输出。
- `UDFResult`：承载 UDF 返回的单个候选打分/status。

## Python Runtime / Python 运行环境

The job configures Python through Flink `TableConfig`:

任务通过 Flink `TableConfig` 配置 Python：

- `python.archives`
- `python.client.executable`
- `python.executable`
- `python.files`

The current code points to HDFS-hosted Python 3.9 runtime and a packaged dependency archive.

当前代码指向 HDFS 上的 Python 3.9 运行环境和依赖包 archive。

These paths are currently code constants in `AggregateFlinkMainAsync`, not `AggregateConfig` fields. Updating the UDF package version requires a code change or a later refactor to config-driven paths.

这些路径当前是 `AggregateFlinkMainAsync` 中的代码常量，不是 `AggregateConfig` 字段。升级 UDF 包版本需要修改代码，或后续重构为配置驱动。

## Registered UDFs / 注册的 UDF

`AggregateFlinkMainAsync` registers:

`AggregateFlinkMainAsync` 注册：

- `cal_similarity_batch_udf`
- `cal_similarity_batch_udf_bypass_model`

Both are loaded from:

两者都来自：

```text
shopee_poi_sim.shopee_poi_sim_udf
```

When `config.bypass_udf_model` is true, SQL calls `cal_similarity_batch_udf_bypass_model`; otherwise it calls `cal_similarity_batch_udf`.

当 `config.bypass_udf_model=true` 时，SQL 调用 `cal_similarity_batch_udf_bypass_model`；否则调用 `cal_similarity_batch_udf`。

## Request Shape / 请求形态

`RecallProcessFunction` emits a Flink tuple:

`RecallProcessFunction` 输出一个 Flink tuple：

```text
Tuple5<AggregateMessage, ppJson, esJson, region_to_udf, region_for_sql_gate>
```

Field meaning:

字段含义：

- `f0`: `AggregateMessage`
- `f1`: PP request JSON
- `f2`: recalled candidate request JSON array
- `f3`: region passed into the UDF, with `PH_Risk` mapped to `PH`
- `f4`: original or gated region used by SQL `IF`

- `f0`：`AggregateMessage`
- `f1`：PP 请求 JSON
- `f2`：召回候选请求 JSON array
- `f3`：传给 UDF 的 region，其中 `PH_Risk` 会映射为 `PH`
- `f4`：SQL `IF` 使用的原始或 gate 后 region

If `esJson` is empty (`[]`), `RecallProcessFunction` sets the SQL gate region to `non_exist_region`, so the SQL returns an empty result string instead of calling UDF.

如果 `esJson` 为空 (`[]`)，`RecallProcessFunction` 会把 SQL gate region 设置为 `non_exist_region`，使 SQL 返回空字符串，而不是调用 UDF。

## Supported Regions / 支持的 Region

The current first-pass SQL calls UDF for:

当前第一轮 SQL 会对以下 region 调用 UDF：

- `ID`
- `TH`
- `VN`
- `PH_Risk`
- `MY`
- `BR`
- `PH`

The vector second-pass SQL is similar, but it does not include `PH` in the current non-bypass branch.

向量第二轮 SQL 类似，但当前 non-bypass 分支不包含 `PH`。

`SG` and `TW` are not included in the UDF SQL gate. Their similarity result is empty, and `SimProcessFunction` uses first-recall binding logic through `bindSGIndex1()` / `bindTWIndex1()`, which delegate to `bindTHIndex()`.

`SG` 和 `TW` 不在 UDF SQL gate 中。它们的相似度结果为空，`SimProcessFunction` 会通过 `bindSGIndex1()` / `bindTWIndex1()` 使用第一条召回绑定逻辑，这两个方法最终委托到 `bindTHIndex()`。

For SG specifically, ES recall is exact on formatted address and place type, so first-recall binding depends heavily on ES query correctness.

对于 SG，ES 召回使用 formatted address 和 place type 精确过滤，因此第一条召回绑定强依赖 ES query 是否正确召回。

## Response Shape / 返回形态

`SimProcessFunction` parses UDF output as:

`SimProcessFunction` 将 UDF 输出解析为：

```text
Map<String, UDFResult>
```

The map key is index ID. The value includes fields such as:

map 的 key 是 index ID。value 包含如下字段：

- similarity `score`
- `status_code`
- `total_time_ms`
- `total_single_time_ms`

`SimProcessFunction` records timing and status events, including:

`SimProcessFunction` 会记录耗时和 status 事件，例如：

- `similarity_result_not_empty`
- `similarity_result_len`
- `udf_total_time_ms`
- `udf_has_error`
- `udf_not_has_error`
- `udf_status_code_<code>`

## Binding Logic / 绑定逻辑

For UDF-supported regions, `SimProcessFunction.bindIDIndex()` is the core binding logic used by `ID`, `TH`, `VN`, `PH`, `PH_Risk`, `MY`, and `BR`.

对于 UDF 支持的 region，`SimProcessFunction.bindIDIndex()` 是核心绑定逻辑，被 `ID`、`TH`、`VN`、`PH`、`PH_Risk`、`MY` 和 `BR` 复用。

The logic is:

逻辑为：

1. Parse UDF JSON into `Map<String, UDFResult>`.
2. Remove candidates listed in `inputMessage.control_info.reverseIndexIds`.
3. Sort candidates by similarity score.
4. Pick the top candidate.
5. Bind to the top candidate only when `max_score >= config.sim_threshold`.
6. If score is below threshold, leave `index_id` empty and the PP is treated as a new index candidate.

1. 将 UDF JSON 解析为 `Map<String, UDFResult>`。
2. 移除 `inputMessage.control_info.reverseIndexIds` 中的候选。
3. 按 similarity score 排序候选。
4. 选择 top candidate。
5. 只有 `max_score >= config.sim_threshold` 时才绑定 top candidate。
6. 如果分数低于阈值，则保持 `index_id` 为空，PP 会作为新 index 候选处理。

If UDF returns an error status and no index is bound, aggregate marks:

如果 UDF 返回错误 status 且没有绑定 index，aggregate 会标记：

- event: `udf_has_error_and_not_bind_index`
- error code: `udf_has_error_not_bind_index`

- event：`udf_has_error_and_not_bind_index`
- error code：`udf_has_error_not_bind_index`

## Non-UDF First-Recalled Binding / 非 UDF 的第一召回绑定

`bindTHIndex()` is the fallback style used by SG/TW and some legacy region methods. It binds to the first ES recalled candidate when recall is non-empty and the candidate is not in reverse IDs.

`bindTHIndex()` 是 SG/TW 以及部分历史 region 方法使用的 fallback 逻辑。当 ES 召回非空且候选不在 reverse IDs 中时，它会绑定第一条 ES 召回候选。

If ES recall is empty, no index is bound.

如果 ES 召回为空，则不会绑定 index。

## Vector Second Pass / 向量第二轮

When `config.enable_vector` is true:

当 `config.enable_vector=true` 时：

1. First pass runs ES recall and UDF scoring.
2. If not already bound, `RecallMilvusProcessFunction` can recall vector candidates.
3. Vector candidates not already present in ES recalls are fetched from ES by ID.
4. A second `RecallProcessFunction` and UDF SQL pass scores vector candidates.
5. `SimProcessFunction` compares and records whether vector recall contributed to binding.

1. 第一轮执行 ES 召回和 UDF 打分。
2. 如果还没有绑定，`RecallMilvusProcessFunction` 可以召回向量候选。
3. 对于普通 ES 召回中不存在的向量候选，会按 ID 从 ES 补全。
4. 第二轮 `RecallProcessFunction` 和 UDF SQL 对向量候选打分。
5. `SimProcessFunction` 记录向量召回是否贡献了绑定。

## Configuration / 配置管理

UDF-related fields in `AggregateConfig`:

`AggregateConfig` 中的 UDF 相关字段：

- `sim_threshold`
- `enable_udf_trace`
- `bypass_udf_model`
- `enable_vector`
- `enable_vector_region`

Current note: `enable_udf_trace` exists in config but is not actively referenced in the current aggregate main path.

当前注意点：`enable_udf_trace` 存在于配置类中，但当前 aggregate 主流程没有实际引用它。

## Debug Events / 调试事件

Useful events:

常用事件：

- `data_to_udf_pp`
- `data_to_udf_es`
- `data_to_udf_region`
- `to_call_udf`
- `similarity_result_not_empty`
- `similarity_result_empty`
- `similarity_result_array_empty`
- `remove_reverse_index`
- `similarity_result_simple_after_sorted`
- `max_score_index_found_key`
- `max_score_lower_than_threshold`
- `bind_to_index`
- `udf_has_error`
- `udf_status_code_<code>`

When investigating why a PP did not bind, check in order:

排查 PP 为什么没有绑定时，建议按顺序看：

1. Whether `data_to_udf_es` is empty.
2. Whether SQL actually called UDF for the region.
3. Whether reverse IDs removed the candidate.
4. Whether top score is below `sim_threshold`.
5. Whether UDF status codes show errors.

1. `data_to_udf_es` 是否为空。
2. SQL 是否真的对该 region 调用了 UDF。
3. reverse IDs 是否移除了候选。
4. top score 是否低于 `sim_threshold`。
5. UDF status code 是否存在错误。
