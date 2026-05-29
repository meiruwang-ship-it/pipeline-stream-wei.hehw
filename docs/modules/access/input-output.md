# Access Input Output

## Purpose
定义 `access` 模块的输入输出契约。

## Scope
聚焦消息体、关键字段、来源差异和下游依赖字段。

## Upstream Input
进入 `access` 的上游输入来自 Python producer 写入的 Kafka 消息。

常见输入字段：
- `content_str`
- `region`
- `source`
- `version`
- `trace_id`
- `is_need_distribute`

其中：
- `content_str` 是预处理阶段封装好的业务 JSON
- `region` / `source` 用于后续路由和解析
- `version` 用于链路追踪和批次识别
- `trace_id` 可由上游传入；缺失时 `access` 会生成
- `is_need_distribute` 缺省为 `false`

最小 Kafka 外层消息示例：

```json
{
  "source": "user",
  "version": "20260515",
  "region": "TH",
  "content_str": "{\"unique_id\":\"...\",\"address\":\"...\"}",
  "trace_id": "optional-trace-id",
  "is_need_distribute": false
}
```

注意：`content_str` 必须是 JSON 字符串，不能是嵌套 JSON object。`source` 必须能在 `AccessUtil.java` 和 `Core.processODS` 中找到对应处理分支，否则消息会在 `access` 阶段返回 `null`，不会写 ODS，也不会继续进入标准化。

## Preprocess Intermediate Output
在进入 Kafka 之前，中间层通常先落到 HDFS：
- `stream_pipeline_ods_tmp_3/region=<REGION>/source=<SOURCE>/grass_date=<DATE>`

常见中间层字段：
- `content_str`
- `source`
- `region`
- `grass_date`
- 以及少量辅助去重字段

## Flink Internal Input
`ODSInputProcessFunction` 会把原始 Kafka JSON 转成 `InputMessage`，并额外补：
- `priority`
- `traceMsg`

`priority` 不由 Kafka 消息体决定，而由消息进入的 high / mid / low topic 决定。

## Access Output
`AccessProcessFunction` / `Core.processODS` 产出 `MsgInfo`，再由 `ODSOutputKafkaProcessFunction` 输出到 ODS priority topics。

下游关注点通常包括：
- 规范化后的 ODS 结构
- trace / debug 信息
- 分发相关标志，例如 `is_need_distribute`

当前 `MsgInfo` 字段：

| Field | Notes |
| --- | --- |
| `ods_id` | ODS rowkey，供标准化层回读 ODS。 |
| `source` | 数据源名。 |
| `messageType` | Java 字段名，常见值包括 `new_poi`、`update`、`hot_fix_update`、`merge`。 |
| `priority` | high / mid / low 等内部优先级标签。 |
| `debugInfo` | access 侧 trace、source、version 等信息。 |
| `region` | 大写国家码。 |
| `is_need_distribute` | 是否需要实时分发。 |

注意：access 输出对象字段名是 `messageType`，不是标准化输出里的 `message_type`。

## Compatibility Notes
- 预处理阶段如果修改 `content_str` 内字段结构，可能直接影响 `Core.processODS`
- Producer 如果缺少 `source` / `region` / `version`，会影响下游路由与追踪
- 回放旧数据时，要确认历史 `content_str` 结构仍被当前 Java 逻辑兼容

## Related Docs
- [../../shared/schemas/ods.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/ods.md)
- [../../shared/schemas/pp.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/pp.md)
