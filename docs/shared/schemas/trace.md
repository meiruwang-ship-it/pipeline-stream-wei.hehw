# Trace Schema

## Purpose
记录 trace 相关结构和字段约定。

Trace 用于串联 access、standardization、aggregate、control 等模块的排查信息。旧架构文档中提到的 trace 语义仍然适用，但当前代码里的字段以 `TraceMsg` 和各模块写入事件为准。

## Core Fields

常见字段：

| Field | Notes |
| --- | --- |
| `trace_id` | 单条链路追踪 ID。 |
| `ods_id` | access 写入 ODS 后的 rowkey。 |
| `pp_id` | 标准化后 PP id。 |
| `index_id` | control / aggregate 之后可能生成或绑定的 index id。 |
| `producer` | 产生 trace 的模块或消息来源。 |
| `region` | 国家或区域。 |
| `source` | 数据源。 |
| `priority` | high / mid / low / stat / risk 等优先级或分支标签。 |
| `version` | 上游传入的批次或版本号。 |
| `message_type` | trace 事件类型，不一定等同于业务 MQ 字段。 |
| `message_content` | 当前事件内容。 |
| `error_code_set` | 当前链路累计错误码。 |
| `has_error` | 当前 trace 是否出现错误。 |

## Debug Path

常见排查顺序：

```text
trace_id -> ods_id -> pp_id -> index_id
```

access 阶段重点看：

- `receive_input_msg`
- `ods_id_generated`
- `raw_id_exist_value_null`
- `update`
- `same_content`
- `*_write_hbase_success`

standardization 阶段重点看：

- ODS 回读是否成功
- RGC / NER 是否成功
- `FillPPSchema*` 是否生成 PP
- `DealMessageTypeAndSave` 是否写 PP、写 ODS-PP mapping 并输出 MQ

## Compatibility Notes

- 不同模块的 `message_type` 是模块自定义语义，不等同于业务 MQ 的 `messageType` / `message_type`。
- `access` 输入有 `trace_id` 时会沿用；没有时会生成新的 trace id。
- `poi_platform` 可以携带自己的 trace id，access 会优先沿用。
- 本地 mock 或测试环境可能使用本地 trace sink；线上排查以实际 trace 写入目标为准。
