# Standardization Maintenance

## Purpose

记录标准化模块改代码时最容易漏掉的联动点。

## When You Change A Source Or Message Type

优先检查：

- `InputMessage`
- `StandardizationFlinkMainTH` 的 messageType 分流
- `HotFix` / `Operation`
- `Core.processPP`
- 相关国家 `GetODSContent*`

如果 source 新增但只改了一处，通常是不够的。

## When You Change A Country Flow

优先检查该国家四类文件是否要联动：

- `GetODSContent*`
- `NerProcess*`
- `StandarlizeComponents*`
- `FillPPSchema*`

还要顺手看：

- `RgcProcess` 是否应该跳过或增强
- `VectorGen` 是否需要开启
- 对应 `country-*.md` 是否要更新

## When You Add A Mapping Table

除了 JSON 配置，还应检查：

- `StandardizationConfig`
- `PPHbase` 是否已有读写 helper
- 目标国家 `FillPPSchema*` / `GetODSContent*` 是否会实际调用

## When You Touch stvw

`stvw` 不是普通 source，改动时至少要看：

- `GetODSContentID`
- `FillPPSchemaID`
- `HotFix.stvwProcess`
- `RgcProcess`

因为它会：

- 缓存 `stvwCachedPp`
- 跳过普通 RGC
- 可能带 `index_id`

## When You Touch PoiPlatform / ParentChild

优先看：

- `DealMessageTypeAndSave`
- `HotFix`

这是标准化里最容易出现“消息没有按预期发给 control”的区域，因为这里会：

- 改写 `messageType`
- 改写 source
- 回传运营平台
- 决定 `is_need_distribute`

## Suggested Review Checklist

1. 输入是否还能正确反序列化为 `InputMessage`
2. trace 是否保留
3. HBase 表是否读取正确
4. 是否会误触发 `FILTER DATA`
5. `messageType` 是否被改写
6. `pp_id` 与 `ods->pp` 映射是否稳定
7. 输出 Kafka topic 是否仍符合预期
