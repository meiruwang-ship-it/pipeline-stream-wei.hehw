# Access Config

## Purpose
汇总 `access` 相关配置文件、关键参数和环境差异。

## Scope
包括 JSON 配置、运行参数、topic 配置等。

## Related Config
- `src/main/resources/accessConfig.json`
- `src/main/resources/accessConfigTestEnv.json`
- `src/main/resources/accessConfig_final.json`
- `src/main/resources/accessConfigTestEnv_final.json`

## Config Map
- `accessConfig*.json`: Flink `access` 入口 Kafka/HBase 配置
- `access_tools/preprocess/*`: 预处理脚本内嵌 Spark/HDFS 读写路径和运行参数
- `access_tools/producer/*`: Producer 脚本内嵌 Kafka cluster、topic 和发送批量参数

## Key Kafka Input Config
`accessConfig.json` 中的关键输入项包括：
- `kafka_input_cluster`
- `kafka_input_topic_high`
- `kafka_input_topic_mid`
- `kafka_input_topic_low`
- `kafka_input_topic_group_id`
- `kafka_input_max_poll_records_*`

## Key Kafka Output Config
- `kafka_output_cluster`
- `kafka_output_topic_high`
- `kafka_output_topic_mid`
- `kafka_output_topic_low`

## HBase Config
- `hbase_security_authentication`
- `hbase_security_user`
- `hbase_zookeeper_quorum`
- `hbase_table_ods`
- `hbase_table_ods_for_region`
- `hbase_split_table_enable`

## Test Vs Prod
在当前实现里，环境切换是分两层做的：

1. Java/Flink 侧
- 通过 `isTestEnv` 选择 test/prod 配置文件

2. Python producer 侧
- 通过 `--execute_env test|prod` 切换 Kafka 集群和 access topic

## Safe Change Checklist
- 改 Kafka topic 前，确认 Python producer 与 Flink input config 同步
- 改 HDFS 临时层路径前，确认所有 producer 脚本读取路径同步
- 改 HBase region 表映射前，确认 `Core.processODS` 依赖未受影响
- 不要在文档中记录敏感凭据明文
