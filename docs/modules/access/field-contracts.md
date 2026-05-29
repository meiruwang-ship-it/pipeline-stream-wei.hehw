# Access Field Contracts

## Purpose
定义 `access` 上游链路中的关键字段契约，帮助人和 Agent 判断输入是否满足最小要求。

## Scope
覆盖：
- preprocess 中间层字段
- producer 发 Kafka 的外层消息字段
- `InputMessage` 最小契约
- `region` / `source` 基本口径

不覆盖：
- `content_str` 内所有 source 的完整业务 schema
- 下游 `MsgInfo` 详细结构

## Contract Layers
```text
raw source fields
  -> preprocess intermediate row
  -> producer kafka message
  -> flink InputMessage
```

## Layer 1: Preprocess Intermediate Row
统一中间层路径：

```text
hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=<REGION>/source=<SOURCE>/grass_date=<DATE>
```

最小字段：

| Field | Required | Type | Notes |
| --- | --- | --- | --- |
| `content_str` | Yes | `string` | 业务内容 JSON 字符串 |
| `source` | Yes | `string` | 接入 source 名 |
| `region` | Yes | `string` | 大写国家码 |
| `grass_date` | Yes | `string` | 分区日期 |

常见辅助字段：

| Field | Required | Type | Notes |
| --- | --- | --- | --- |
| `full_raw_address` | No | `string` | 常用于去重和历史 diff |
| `unique_id` | No | `string` | 常用于 source 内唯一识别 |

## Layer 2: Producer Kafka Message
producer 最终发往 Kafka 的是整行 JSON，最小外层字段如下：

| Field | Required | Type | Notes |
| --- | --- | --- | --- |
| `content_str` | Yes | `string` | 传入 Flink 后会继续解析 |
| `source` | Yes | `string` | 用于 `Core.processODS` 选择 schema |
| `region` | Yes | `string` | 用于 source + region 路由 |
| `version` | Yes | `string` | 用于追踪批次 |

可选字段：

| Field | Required | Type | Notes |
| --- | --- | --- | --- |
| `trace_id` | No | `string` | 有些接入会带 |
| `is_need_distribute` | No | `boolean` | 缺省时按 `false` 处理 |

## Layer 3: Flink InputMessage
`src/main/java/com/shopee/map/access/InputMessage.java` 当前字段：

| Field | Required At Kafka Input | Type | Notes |
| --- | --- | --- | --- |
| `source` | Yes | `String` | 必填 |
| `version` | Yes | `String` | 强烈建议必填 |
| `content_str` | Yes | `String` | 必填 |
| `priority` | No | `String` | 由 `ODSInputProcessFunction` 补 |
| `region` | Yes | `String` | 必填 |
| `trace_id` | No | `String` | 可选 |
| `traceMsg` | No | `TraceMsg` | 由 Flink 初始化 |
| `is_need_distribute` | No | `boolean` | 默认 `false` |

## Region Contract
当前主流正式接入国家：
- `BR`
- `ID`
- `MY`
- `PH`
- `SG`
- `TH`
- `TW`
- `VN`

要求：
- 中间层和 Kafka 外层消息统一使用大写国家码
- preprocess 代码目录使用小写国家码

## Source Contract
当前 `AccessUtil` 中已定义的 source 很多，但 `access_tools` 上游常见正式接入 source 主要包括：
- `user`
- `google`
- `spx_driver`
- `foody`

注意：
- 脚本命名里的 `spx` 只是文件命名习惯，真正对接 `AccessUtil` 时优先使用 `spx_driver`
- 新 source 如不在 `AccessUtil` 中，需要先确认下游 Java 侧是否已有处理分支

## content_str Contract
`content_str` 必须是合法 JSON 字符串。

最低要求：
- 可被下游对应 source/region 的 schema 正常解析
- 至少包含该 source 路由所需的关键字段

由于不同 source 差异很大，这里不强行给统一完整 schema，但要求：
1. 不允许非 JSON 字符串
2. 不允许字段名与既有 source 口径严重冲突
3. 若沿用历史 source，字段应尽量兼容既有 Java schema

## Validation Rules
一条 Kafka 输入消息至少要满足：
1. 外层 JSON 合法
2. 存在 `content_str`
3. 存在 `source`
4. 存在 `region`
5. 存在 `version`
6. `content_str` 本身是合法 JSON 字符串或下游可解析字符串

## Common Failure Modes
- `source` 写成脚本简称，但 Java 侧识别的是另一名称
- `region` 不是大写国家码
- `content_str` 被错误地写成对象而不是 JSON 字符串
- `version` 缺失，导致追踪困难
- preprocess 中间层没带 `source/region/grass_date`

## Related Code
- `src/main/java/com/shopee/map/access/InputMessage.java`
- `src/main/java/com/shopee/map/utils/AccessUtil.java`
- `src/main/java/com/shopee/map/schema/Region.java`
