# Fusion ES + HBase + S3

## Purpose

记录 `fusion` 里三类外部存储的读写路径、路由方式和失败边界。

## HBase（`HbaseUtil`）

`fusion` 只需要 `HBase` 的几个表：

- PP 表：读 `PPSchema`
- Index 表：读写 `IndexSchema`
- Vector 表：读写向量缓存（按 fmt 地址）

### Table selection

- `getPPTableName(region, trace)`：
  - 默认 `pp_table_name`
  - `hbase_split_table_enable=true` 且 `pp_table_name_for_region_json` 有映射时按 `Region.normalizeRegionKey(region)` 取值
  - 缺省回退默认表并记录 `not_unique_pp_table_for_region`
- `getIndexTableName(region, trace)`：同理
- `getVectorTableName(region, trace)`：同理

### PP read/write

- `readFromPPTable(pp_id, region, trace)`
  - 读列族 `s:info`
  - 反序列化 `PPSchema`
  - 未找到会抛 `FusionHbaseException`
- `readListFromPPTable(pp_ids, region, trace)`：
  - 批量 `getValueList`，再 map 成 `List<PPSchema>`
- `updatePP(pp, region, trace)`：写回 `pp_table`

### Index read/write

- `readFromIndexTable(index_id, region, trace)`：
  - 读列族 `s:info`
  - 反序列化 `IndexSchema`
- `writeToIndexTable(index, region, trace)`：写回 HBase index

### Vector cache

- `readFromVectorTable(fmtAddress, region, trace)`：
  - key 先做 `sha256(...).substring(0,5) + "_" + fmtAddress` 读取
- `updateVector(fmtAddress, vector, region, trace)`：
  - 以 `sha256(fmt).substring(0,5)` 写入

### Connection & performance notes

- `Open table` 缓存在 `ConcurrentHashMap`（`hbase_table_in_cache / hbase_table_put_in_cache` trace）
- 写入使用 `BufferedMutator`，每次 mutate 后立即 `flush` + `close`
- 资源关闭时会清理 cache 并 `con.close()`

### 测试开关

- `enableLocalMock/disableLocalMock` 提供内存 mock 逻辑
- `localMockTables`、`localMockDeletedRows` 复用的测试接口方便单测

## Elasticsearch（`ESUtil`）

### 初始化与 region 映射

- `ESUtil` 构造时读取 `FusionConfig`
- `region_index_mapping`：
  - `id/th/vn/ph/my/br/tw/sg/sg_llm/ph_risk`
  - 与 `es_host/es_port/es_username/es_password` 配合创建 `co.elastic.clients.elasticsearch.ElasticsearchClient`

### 写入

- `putIntoES(index, region, oldIndex)`：
  - 若 `index.routing` 变更于 `oldIndex`，先执行 `deleteByIndex(oldIndex)`
  - 再 `index(...)`
- `putIntoESWithTrace(index, region, trace)`：
  - 写入前后打 trace event（`put_into_es_with_trace_start/end`）

### 删除

- `deleteByIndex(IndexSchema delIndex)`：
  - 按 `region` 取 mapping + `routing`
  - `DeleteRequest(index, id=index_id, routing=delIndex.routing)`
- `deleteById(id, routing, region)`：按 id 和 routing 删除

### Mapping 转换

`transToEs(IndexSchema index, region)` 按 region 分派：

- `idEsData`
- `thEsData`
- `vnEsData`
- `phEsData`
- `myEsData`
- `brEsData`
- `twEsData`
- `sgEsData`
- `sgLlmEsData`

### 测试开关

- `enableLocalMock/disableLocalMock` + `snapshotLocalMockOps`
- mock 会记录 `operation / region / index_id / routing`，不真正打 ES 请求

## S3 (`S3Util`)

- 固定接入：
  - bucket `map-poi`
  - object key `junqi.ge/datasource_priority.json`
  - endpoint `https://s3g.data-infra.shopee.io`
- 目前硬编码 credentials：`junqi.ge / ka6bCj1YsLPa`
- `getDynamicConfig()` 反序列化为 `DynamicConfig`

## Storage Interaction in fusion pipeline (mapping)

- PP + Index 读写主要都通过 `HbaseUtil`
- 所有 Index 最终落到 `IndexSchema -> ESUtil.putIntoES*`
- `read_from_S3_period` 目前作为对象字段保留，未看到当前逻辑里主动定时轮询刷新
