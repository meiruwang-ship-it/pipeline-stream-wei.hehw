# Fusion Config

## Purpose

`fusion` 统一从 `FusionConfig` 读资源文件进行连接与表名路由，并且读 `data_priority.json` 做源优先级比较。

## Config Files

- `src/main/resources/fusionConfig.properties`（生产）
- `src/main/resources/fusionConfig_test.properties`（测试）
- `src/main/resources/data_priority.json`（区域源优先级静态版本）
- S3：`junqi.ge/datasource_priority.json`（动态更新源优先级）

## 读取与加载点

- `FusionRichMapFunction.open()`：
  - `new FusionConfig(is_test_env)`
  - 读取 `read_from_S3_period`
  - `new ESUtil(is_test_env)`
  - `new HbaseUtil(secret_key, is_test_env)`
  - 从 classpath 读取 `data_priority.json`
- `HbaseUtil`/`ESUtil` 在各自构造函数中也会调用 `FusionConfig`

## FusionConfig key groups

### S3

- `access_key`
- `secret_key`
- `endpoint`
- `bucket_name`
- `config_object_key`
- `read_from_S3_period`（分钟，当前代码仅加载到 `period`）

### HBase

- `hbase.zookeeper.quorum`
- `zookeeper.znode.parent`
- `index_table_name`
- `index_table_name_for_region_json`
- `pp_table_name`
- `pp_table_name_for_region_json`
- `vector_table_name`
- `vector_table_name_for_region_json`
- `hbase_split_table_enable`（是否按 region 动态选表）

### ES

- `es_host`
- `es_port`
- `es_username`
- `es_password`
- `id_es_index`
- `th_es_index`
- `vn_es_index`
- `ph_es_index`
- `my_es_index`
- `br_es_index`
- `tw_es_index`
- `sg_es_index`
- `sg_llm_es_index`
- `ph_risk_es_index`

### Test-only / optional

- `enable_vector`（test 配置中存在）
- `milvus_user`
- `milvus_password`
- `milvus_uri`
- `milvus_db`
- `milvus_collection_id`
- `milvus_collection_my`
- `milvus_collection_th`
- `milvus_collection_ph`
- `milvus_collection_vn`

## Region Table Mapping (典型)

- PP 表：
  - `pp_table_name_for_region_json`，例如 `sg_llm`、`id`、`th` 等
- Index 表：
  - `index_table_name_for_region_json`
- Vector 表：
  - `vector_table_name_for_region_json`

实际逻辑在 `HbaseUtil.get*TableName(region, traceMsg)`：

- region 映射不存在时回退到默认表
- 记录 `not_unique_*_for_region` 事件

## Priority config path

- `data_priority.json` 直接打包到 resources 里
  - 结构：`region -> address/location -> source -> priority`
- `DynamicConfig.getDynamicConfig()` 从 S3 读同名结构（`datasource/address/location`）

默认实现里 `FusionRichMapFunction` 主要使用资源中的 `data_priority`，若未来计划动态热更新可对接 `DynamicConfig` + `period` 的定时刷新（目前尚未看到完整轮询实现）。
