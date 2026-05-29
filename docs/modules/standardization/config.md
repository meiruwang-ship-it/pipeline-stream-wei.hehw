# Standardization Config

## Config Files

标准化模块通过 `StandardizationConfig` 读取两个资源文件：

- `src/main/resources/standardizationConfig.json`
- `src/main/resources/standardizationConfigTestEnv.json`

`StandardizationConfig.getInstance(isTestEnv)` 会按 `isTestEnv` 选择其中之一。

## Main Config Groups

### Kafka input

核心字段包括：

- `kafka_input_cluster`
- `kafka_input_topic_low`
- `kafka_input_topic_mid`
- `kafka_input_topic_high`
- `kafka_input_topic_group_id`
- `kafka_input_topic_std_extent`
- `kafka_input_topic_risk`
- `kafka_input_topic_risk_group_id`
- `kafka_input_topic_sasl_jaas_config`
- `kafka_input_max_poll_records_*`

### Kafka output

核心字段包括：

- `kafka_output_cluster`
- `kafka_output_topic_low`
- `kafka_output_topic_mid`
- `kafka_output_topic_high`
- `kafka_output_topic_std_extent`
- `kafka_output_topic_agg_extent`
- `kafka_output_topic_risk`
- `kafka_output_topic_sasl_jaas_config`

### HBase base config

- `hbase_security_passwd`
- `hbase_zookeeper_quorum`
- `hbase_zookeeper_znode_parent`

### Main HBase tables

- `pp_table`
- `ods_pp_mapping_hbase_table`
- `ner_result_table`
- `index_table`
- `ods_table`
- `index_pps_relation_table`
- `vector_table_name`

### Region split table config

代码里支持按 region 拆分表名，典型字段包括：

- `pp_table_for_region`
- `ods_pp_mapping_hbase_table_for_region`
- `ner_result_table_for_region`
- `index_table_for_region`
- `ods_table_for_region`
- `index_pps_relation_table_for_region`
- `vector_table_name_for_region`

### Feature toggles

- `hbase_split_table_enable`
- `enable_vector`
- `enable_vector_region`

## Country-Specific Mapping Tables

从配置字段看，标准化还依赖多张国家专项表：

- `vn_fmt_admin_mapping_table`
- `vn_pp_to_filter_table`
- `br_zipcode_latlng_mapping_table`
- `br_zipcode_street_mapping_table`
- `sg_zipcode_table`
- `id_llm_fmt_table`
- `br_std_address_mapping_table`
- `id_latlng_to_zipcode_mapping_table`
- `th_latlng_to_zipcode_mapping_table`
- `br_latlng_to_zipcode_mapping_table`
- `th_std_address_mapping_table`

这些表并不一定在所有国家链路中都用到，但它们解释了为什么某些国家逻辑看起来明显比别国更重。

## How Kafka Properties Are Built

`GetFlinkKafkaInteractor` 负责把配置转成 `FlinkKafkaConsumer` / `FlinkKafkaProducer` 所需 `Properties`。

几个要点：

- 所有 Kafka 连接都使用 `SASL_PLAINTEXT + PLAIN`
- 输入 low topic 的 `max.poll.records` 直接写死为 `20`
- high / mid / risk / std_extent 会从配置读取 `max.poll.records`
- risk 使用单独的 `group.id`

## Operational Notes

- 若主作业与 risk 作业同时改 topic，必须同步检查 `StandardizationFlinkMainTH` 与 `RiskStandardization`
- 若切换 `isTestEnv`，不只是 topic 在变，HBase 表也可能切到另一套
- 若国家新增 vector 或 region split table，通常不只改 JSON，还要确认 `PPHbase` 和对应国家 `FillPPSchema` 已支持
