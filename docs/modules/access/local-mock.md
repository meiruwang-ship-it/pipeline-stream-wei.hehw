# Access Local Mock

## Purpose
说明如何在本地模拟 `access` 上游输入并验证链路。

## Scope
聚焦输入准备、脚本、样例数据和验证方法。

## Related Code
- `examples/standardization-local-mock`
- `src/main/java/com/shopee/map/access/AccessLocalMockRunner.java`

## Current Reality
当前真正的上游入口并不只是本地 mock JSON，还包括：
- `access_tools/preprocess` 产出的 HDFS 中间层数据
- `access_tools/producer` 发往 Kafka 的接入消息

因此调试 `access` 时建议区分两种方式：

1. 结构级调试
- 直接准备 `content_str/source/region/version` 形态的输入
- 重点验证 `ODSInputProcessFunction` 和 `Core.processODS`

2. 链路级调试
- 从 preprocess 产物开始
- 经过 producer 发 Kafka
- 再观察 Flink 消费和输出

## Suggested Next Docs
- 补充一份从 `stream_pipeline_ods_tmp_3` 抽样到 Kafka 的本地/测试环境回放步骤
- 补充一份最小合法 `access` 输入消息样例
