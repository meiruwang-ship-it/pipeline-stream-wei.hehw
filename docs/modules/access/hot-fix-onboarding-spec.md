# Hot Fix Onboarding Spec

## Purpose
定义 `hot_fix` 接入或预处理产出时必须满足的最小要求，确保数据能顺利通过 `access -> standardization -> control` 链路。

## Scope
覆盖：
- `hot_fix` 外层 Kafka 消息要求
- `content_str` 的 `HotFixOdsSchema` 要求
- 不同 `fix_type` / block 的最小约束
- 下游 `standardization` / `control` 的隐含依赖

不覆盖：
- 普通 `user/google/spx_driver/foody` preprocess 规范
- 具体业务字段如何从原始输入映射而来

## Core Principle
`hot_fix` 预处理的目标不是产出普通中间层数据，而是产出一条能被 `ODSHotFix.process` 成功解析并明确路由的操作型消息。

也就是说，预处理结果必须满足：
1. `access` 能成功解析
2. `ODSHotFix` 能明确推导 source / messageType
3. `standardization` 能按 `hot_fix_new/update/delete` 或特殊分支继续处理
4. `control` 在需要时能依赖 `index_id` / `pp_id` 继续查关系

## Required Outer Message
进入 `access` 的外层消息至少需要：

| Field | Required | Type | Notes |
| --- | --- | --- | --- |
| `source` | Yes | `string` | 必须为 `hot_fix` |
| `region` | Yes | `string` | 目标国家，大写国家码 |
| `version` | Yes | `string` | 用于 trace/debug |
| `content_str` | Yes | `string` | `HotFixOdsSchema` JSON 字符串 |

## Required content_str Contract
`content_str` 必须能够被 [HotFixOdsSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/HotFixOdsSchema.java) 正常反序列化。

共同关键字段：
- `fix_type`
- `index_id` 或能支撑定位目标对象的等价字段
- 以下 block 中至少一种：
  - `hotfix_info`
  - `location_info`
  - `address_info`
  - `pp_info`
  - `polygon`
  - `polygon_data`

## fix_type Requirements
`fix_type` 当前约定：
- `0` -> `hot_fix_new`
- `1` -> `hot_fix_update`
- `2` -> `hot_fix_delete`

要求：
- 必须是可识别整数
- 不允许超出上述取值范围

## True Hot Fix Requirements

### hot_fix_update
最常见要求：
- `fix_type = 1`
- 建议有 `index_id`
- 一般应有 `hotfix_info`

`hotfix_info` 建议至少包含一个有效 patch 字段，例如：
- `poi_name`
- `admin_division_1..5`
- `street_*`
- `area_*`
- `house_number`
- `building_number`
- `floor_number`
- `room_number`
- `latitude`
- `longitude`

### hot_fix_new
最常见要求：
- `fix_type = 0`
- 一般应有较完整 `poi_info`
- 应能支撑生成新 PP，而不是空壳消息

### hot_fix_delete
最常见要求：
- `fix_type = 2`
- 必须能唯一定位删除对象
- 通常至少需要 `index_id`
- 建议同时带 `id_info`

## Special Branch Requirements
`ODSHotFix.process` 会按 payload block 改写 source，因此预处理必须明确自己要走哪条分支。

### location_info -> data_mining
最小要求：
- `fix_type = 1`，建议显式传入，不要依赖默认值
- `location_info.index_id`
- `location_info.lat`
- `location_info.lon`
- `location_info.confidence`

### address_info -> address_std / zipcode_std
最小要求：
- `fix_type = 1`，建议显式传入，不要依赖默认值
- `address_info.index_id`
- 至少一组可用行政区或 `zipcode`
- `address_info.confidence`

如果带 `zipcode`，通常会走 `zipcode_std`，否则走 `address_std`。

### pp_info -> vip_mining
最小要求：
- `pp_info` 可被下游使用
- `index_id` 可用于关联母库/历史对象

### polygon -> polygon_fill
最小要求：
- `polygon`
- `id_info`
- `id_info.pp_id`

### polygon_data -> polygon_data
最小要求：
- `polygon_data`
- `id_info`
- `id_info.pp_id`

缺少 `id_info` 时，`ODSHotFix.process` 会直接报错返回。

## Standardization-Driven Requirements
为了让 `standardization` 正常工作，预处理还应满足：

1. `fix_type` 能唯一推导 `messageType`
2. `hotfix_info` 中字段名应与 `HotFix.java` 已支持字段兼容
3. `hot_fix_new/update` 数据应尽量满足过滤要求，否则会被 filter 拦下

特别注意：
- `hotfix_info` 是 patch map，不是完整 POI schema
- 放入不被 `HotFix.java` 识别的字段，不会自动生效
- 即使 `source` 在 `ODSHotFix.process` 中会被改写成 `data_mining/address_std/zipcode_std`，`messageType` 仍然先由 `fix_type` 推导，因此不应省略 `fix_type`

## Control-Driven Requirements
为了让 `control` 正常处理 update/delete，预处理应保证：

1. `index_id` 真实存在且能查到关系
2. `hot_fix_delete` 可定位到目标 `pp_id` 或可从关系表推导
3. 不要构造无法映射 index->pp 的删除消息

否则：
- `Index2PPReadFunction` 会在关系读取阶段失败
- `hot_fix_update/delete` 无法继续进入 fusion

## Validation Checklist For Preprocess Output
一条 `hot_fix` 预处理结果至少应通过这些检查：

1. 外层 JSON 合法
2. `source == hot_fix`
3. `region` 存在且合法
4. `version` 存在
5. `content_str` 是合法 JSON 字符串
6. `fix_type` 合法
7. 至少有一个有效 block
8. 如果是 update/delete，`index_id` 应可定位
9. 如果是 polygon/polygon_data，必须有 `id_info.pp_id`

## Recommended Preprocess Outputs
除了正式发送消息，建议预处理额外输出：
- 成功消息
- 校验失败消息
- 路由类型标记

推荐内部标记：
- `true_hot_fix`
- `data_mining_via_hotfix`
- `address_std_via_hotfix`
- `zipcode_std_via_hotfix`
- `vip_via_hotfix`
- `polygon_via_hotfix`
- `polygon_data_via_hotfix`

## Common Failure Modes
- `source` 不是 `hot_fix`
- `content_str` 不是字符串
- `fix_type` 非法
- `index_id` 缺失
- `hotfix_info` 为空但又想走 update
- `polygon` / `polygon_data` 缺 `id_info`
- patch 字段名与 `HotFix.java` 不兼容

## Recommended Next Step
如果后面真的要写 `hot_fix` 预处理脚本，建议直接按本页规范生成：
- 外层消息模板
- block 级校验
- 失败数据旁路输出

仓库内可参考模板：
- [hotfix_message_builder.py](/Users/wei.hehw/cursor/pipeline-stream/access_tools/hotfix/src/access_hotfix/hotfix_message_builder.py)

内置模式：
- `update`
- `delete`
- `address_std`
- `data_mining`

## Hot-Fix Evaluation Framework

评估 hot_fix 操作的 4 步检查框架：

1. **外层消息字段** — 确认 source=hot_fix、region、version、content_str 是否齐全
2. **content_str block** — 确认 fix_type、index_id、对应 block（hotfix_info/location_info/address_info/polygon 等）
3. **工具可用性** — 确认 `hotfix_message_builder.py` 是否支持对应 mode
4. **校验失败旁路** — 列出 `validate_payload()` 的具体 error_code 和触发条件

## Delete Pre-Check: index_id → pp_id 映射校验

hot_fix delete 在 control 阶段依赖 `Index2PPReadFunction` 查 index→pp 关系。如果 index_id 在关系表中不存在，delete 会失败。

**预检 SQL**：
```sql
SELECT t1.index_id,
       t2.pp_id,
       CASE WHEN t2.pp_id IS NULL THEN 'MISSING' ELSE 'OK' END AS status
FROM <delete_target_table> t1
LEFT JOIN (
    SELECT index_id, pp_id
    FROM map_poi.index_to_pp_mapping
    WHERE region = '<REGION>'
) t2 ON t1.index_id = t2.index_id
```

- `status = OK` → 可以安全 delete
- `status = MISSING` → delete 会在 control 阶段失败，需排查或跳过

**Delete 最小字段契约**：
- `fix_type = 2`
- `index_id`（必须，定位删除目标）
- `id_info`（建议有，含 index_id 和 pp_id）
- 所有 block 设 null（hotfix_info/location_info/address_info/pp_info/polygon/polygon_data）

## Related Docs
- [hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix.md)
- [../standardization/hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/hot-fix.md)
- [../control/hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/control/hot-fix.md)
