# Access Examples

## Purpose
提供 `access` 上游链路的最小合法样例和常见错误样例，方便人和 Agent 快速对照。

## Scope
覆盖：
- preprocess 中间层样例
- producer Kafka 消息样例
- `InputMessage` 最小合法样例
- 失败样例

## Example 1: Preprocess Intermediate Row
这是写入 `stream_pipeline_ods_tmp_3` 的典型一行：

```json
{
  "content_str": "{\"id\":\"68290248\",\"userid\":\"423893420\",\"state\":\"จังหวัดกระบี่\",\"city\":\"อำเภอคลองท่อม\",\"district\":\"\",\"zipcode\":\"81120\",\"latitude\":7.9039099,\"longitude\":99.1359689,\"address\":\"100/1 ม.2 ต.คลองท่อมใต้\",\"full_raw_address\":\"100/1 ม.2 ต.คลองท่อมใต้,จังหวัดกระบี่,อำเภอคลองท่อม,,TH\"}",
  "source": "user",
  "region": "TH",
  "grass_date": "2026-05-10",
  "full_raw_address": "100/1 ม.2 ต.คลองท่อมใต้,จังหวัดกระบี่,อำเภอคลองท่อม,,TH"
}
```

## Example 2: Producer Kafka Message
这是 producer 发送到 `map_poi_access(_test)` 的最小外层消息：

```json
{
  "content_str": "{\"id\":\"68290248\",\"userid\":\"423893420\",\"state\":\"จังหวัดกระบี่\",\"city\":\"อำเภอคลองท่อม\",\"district\":\"\",\"zipcode\":\"81120\",\"latitude\":7.9039099,\"longitude\":99.1359689,\"address\":\"100/1 ม.2 ต.คลองท่อมใต้\"}",
  "source": "user",
  "region": "TH",
  "version": "20260511-1430_user"
}
```

## Example 3: InputMessage Shape In Flink
`ODSInputProcessFunction` 反序列化后，逻辑上会得到这种结构：

```json
{
  "source": "user",
  "version": "20260511-1430_user",
  "content_str": "{\"id\":\"68290248\",\"userid\":\"423893420\",\"state\":\"จังหวัดกระบี่\",\"city\":\"อำเภอคลองท่อม\",\"district\":\"\",\"zipcode\":\"81120\",\"latitude\":7.9039099,\"longitude\":99.1359689,\"address\":\"100/1 ม.2 ต.คลองท่อมใต้\"}",
  "priority": "low",
  "region": "TH",
  "trace_id": null,
  "is_need_distribute": false
}
```

## Example 4: SPX Driver Sample
`spx_driver` 这类 source 要特别注意 source 口径：

```json
{
  "content_str": "{\"buyer_address\":\"R Alcebiades Plaisant, 850\",\"buyer_address_l1\":\"Parana\",\"buyer_address_l2\":\"Curitiba\",\"buyer_address_l3\":\"Agua Verde\",\"buyer_address_zipcode\":\"80620-270\",\"latitude\":\"-25.4602709\",\"longitude\":\"-49.2824292\",\"order_id\":\"BR225200832294M\",\"hash_key\":\"spx_fda955d...\"}",
  "source": "spx_driver",
  "region": "BR",
  "version": "20260511-1500_spx_driver"
}
```

## Bad Example 1: content_str 不是字符串

```json
{
  "content_str": {
    "id": "68290248"
  },
  "source": "user",
  "region": "TH",
  "version": "20260511-1430_user"
}
```

问题：
- `content_str` 被写成对象，不符合当前链路常见契约

## Bad Example 2: source 名不兼容

```json
{
  "content_str": "{\"buyer_address\":\"xxx\"}",
  "source": "spx",
  "region": "BR",
  "version": "20260511-1500_spx"
}
```

问题：
- 现有 Java 侧按 `spx_driver` 路由，`spx` 可能不会命中正确分支

## Bad Example 3: 缺少 version

```json
{
  "content_str": "{\"id\":\"68290248\"}",
  "source": "user",
  "region": "TH"
}
```

问题：
- 虽然某些逻辑可能还能过，但追踪、排障和回放识别会明显变差

## Recommended Usage
新增接入前，先准备：
1. 一条 preprocess 中间层样例
2. 一条 producer Kafka 样例
3. 一条失败样例

这样 Agent 和人工 reviewer 都能更快判断新接入是否符合契约。
