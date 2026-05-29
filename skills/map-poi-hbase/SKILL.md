---
name: map-poi-hbase
description: 通过 filter-poi-map MCP server 查询 Shopee map_poi HBase 数据。适用于读取 MAP:map_poi__* HBase 表，查询某个 ods_id、pp_id、index_id，查看某个 Index 绑定的全部 PP，按 ID、SG、VN、BR、TH、MY、TW、PH 等地区检查 map_poi 表，查询 SG zipcode 是否 official，或解释 map_poi HBase 表含义、rowkey、column family 和 qualifier。若用户要求 PP/Index 关系一致性检查、轻量 patch plan 或未来写入说明，优先使用 index-pps-hbase-repair skill。
---

# Map POI HBase

## 核心规则

- 使用已配置的 MCP endpoint：`http://filter.poi.map.shopee.io/mcp/`。
- MCP server 通过 `hbase_get_data` 支持 HBase 单 cell 读取，通过 `is_sg_zipcode_official` 支持 SG official zipcode 检查。
- 当前 MCP 不支持 table describe、scan、随机抽样或全表遍历。
- 默认进入只读查询/检查模式。除非用户明确要求诊断、修复范围、patch plan、矫正、关系一致性分析，否则不要提出修复动作。
- 若用户明确要求 PP/Index 关系一致性检查、轻量 patch plan 或后续写入说明，优先遵循 `index-pps-hbase-repair` skill；本技能只负责 HBase 读取和事实查询。
- `Session not found` 应视为可重试的 MCP routing 问题，不是 HBase 数据错误。
- 读取 HBase 时优先使用技能内置脚本：

```bash
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__pp_layer_id \
  --row-key a2IDQM9VRjTVrL0ad7 \
  --family s \
  --qualifier info
```

检查 SG official zipcode：

```bash
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py sg-zipcode \
  --zipcode 751362
```

## 地区选择

如果方便，优先向用户确认 `region`。如果用户没有给地区，可以在明显时从 id 推断：

- 常见 PP/Index id 的第 3、4 位通常是地区码。例如：`19IDGwbEYLhX48DePe` -> `ID`，`d8ID$SEP$ID000005QWAZ` -> `ID`。
- 只有提取结果属于 `ID`、`SG`、`VN`、`BR`、`TH`、`MY`、`TW`、`PH` 时，才接受自动推断。
- 如果无法推断，先问用户要 `region`；只有用户希望 best-effort discovery 时，才按可能地区逐个尝试。

地区后缀：

```text
ID -> _id
SG -> _sg
VN -> _vn
BR -> _br
TH -> _th
MY -> _my
TW -> _tw
PH -> _ph
```

完整表映射和业务含义见 `references/table-map.md`。

## 查询工作流

先判断用户意图：

- **查询/检查模式**：用户说查询、查看、检查、解释某个 `ods_id`、`pp_id` 或 `index_id`。只返回 HBase 事实，不生成修复动作。
- **关系诊断 / patch-plan 模式**：用户询问绑定是否错误、怎么修、修复范围、patch plan，或明确提到 pp/index 关系一致性。此时以 `pp -> index` 为基准，生成只读 patch plan。

当前轻量工作流不使用 `MAP:map_poi__pp_indexs_reverse_relationship_<region>` 做核心一致性判断。只有用户明确询问历史/反向 index ids 时才读取该表。

### 输入 `ods_id`

1. 读取 ODS raw：
   - table：`MAP:map_poi__ods_<region>`
   - row key：`ods_id`
   - column：`o:info`
2. 读取 ODS-to-PP mapping：
   - table：`MAP:map_poi__ods_pp_mapping_<region>`
   - row key：`ods_id`
   - column：`o:info`
   - 预期值：`pp_id` 字符串
3. 如果拿到 `pp_id`，继续走 `pp_id` 工作流。

### 输入 `pp_id`

查询/检查模式：

1. 读取 PP layer：
   - table：`MAP:map_poi__pp_layer_<region>`
   - row key：`pp_id`
   - column：`s:info`
2. 读取当前 PP-to-Index 正向关系：
   - table：`MAP:map_poi__pp_index_relationship_<region>`
   - row key：`pp_id`
   - column：`r:info`
   - 预期 JSON：`{"pp_id":"...","index_id":"..."}`
3. 如果拿到 `index_id`，读取目标 Index layer：
   - table：`MAP:map_poi__index_<region>`
   - row key：`index_id`
   - column：`s:info`
4. 读取目标 Index-to-PPs 关系，检查目标 index 是否包含该 pp：
   - table：`MAP:map_poi__index_pps_relationship_<region>`
   - row key：`index_id`
   - column：`r:info`
5. 如果目标 Index layer 已删除，或用户询问 merge 状态，读取 Index-to-Index merge 关系：
   - table：`MAP:map_poi__index_index_relationship_<region>`
   - row key：source/deleted `index_id`
   - column：`r:info`

patch-plan 模式：

1. 以 `pp_index_relationship` 作为基准事实。
2. 如果目标 `index_pps_relationship.pp_id_list` 已包含该 pp，返回 `NO_ACTION`。
3. 如果目标 index 存在且未删除，但 `pp_id_list` 不包含该 pp，返回向目标 index `ADD`。
4. 如果目标 index 已删除，并且存在 index merge mapping，返回 `NEED_CONFIRM`；也可以给出 merge-aware 候选动作：`UPDATE_FORWARD` 到 retained index，并向 retained index `ADD`。
5. 如果正向关系为空、目标 index 缺失或读取失败，返回 `NEED_CONFIRM`。

### 输入 `index_id`

查询/检查模式：

1. 读取 Index layer：
   - table：`MAP:map_poi__index_<region>`
   - row key：`index_id`
   - column：`s:info`
2. 读取 Index-to-PPs 关系：
   - table：`MAP:map_poi__index_pps_relationship_<region>`
   - row key：`index_id`
   - column：`r:info`
   - 预期 JSON：`{"index_id":"...","pp_id_list":["..."]}`
3. 如果用户要求查看该 index 下绑定的全部 PP 数据，需要读取 `pp_id_list` 里的每个 pp，不要默认抽样：
   - PP layer：`MAP:map_poi__pp_layer_<region>`，`s:info`
   - PP-to-Index relationship：`MAP:map_poi__pp_index_relationship_<region>`，`r:info`
4. 如果 index 已删除或 merge 状态相关，读取 Index-to-Index merge 关系：
   - table：`MAP:map_poi__index_index_relationship_<region>`
   - row key：source/deleted `index_id`
   - column：`r:info`
   - 预期 JSON：`{"indexId1":"merged/deleted index","indexId2":"retained index"}`

patch-plan 模式：

1. 读取当前 `index_pps_relationship.pp_id_list`。
2. 对列表里的每个 pp 读取 `pp_index_relationship`。
3. 如果 `pp -> index` 等于当前 index，则保留。
4. 如果 `pp -> index` 指向其他 index，说明该 pp 在当前 index 上是脏绑，返回从当前 index `REMOVE`。
5. 对每个脏绑 pp，继续检查它的真实目标 index：
   - 目标 index 存在且未删除，并且已包含该 pp：只从错误 index `REMOVE`。
   - 目标 index 存在且未删除，但不包含该 pp：从错误 index `REMOVE`，同时向真实目标 index `ADD`。
   - 目标 index 已删除且存在 merge mapping：返回 `NEED_CONFIRM`，并给出 merge-aware 候选。
   - 目标为空、缺失或读取失败：返回 `NEED_CONFIRM`。
6. 除非用户明确要求全闭包分析，否则不要扩展到第三层或多层连锁修改。

### 输入 SG zipcode

1. 调用 `is_sg_zipcode_official`，`zipcode` 传整数，不传字符串。
2. 返回 `is_zipcode_official` 和原始状态字段。
3. 如果用户输入的 zipcode 带前导 0，展示时保留原值；只有确认转换为整数不会改变语义时才转换。

## 输出风格

- 开头说明模式：`查询模式（只读）` 或 `Patch plan 模式（只读，未执行写入）`。
- 每个读取结果都说明 table、row key、column。
- 区分空值和错误：
  - `status_code=0` 且 `data=""` 表示读取成功，但该 row/cell 为空。
  - 非 0 `status_code` 且有 `error_msg` 表示 HBase 或 server 错误。
- 尽量解析 `s:info`、`r:info`、`o:info` 中的 JSON。
- 对 PP/Index 对象，先总结关键字段：id、source、region、formatted address、raw address、admin divisions、zipcode、lat/lon、trace id、删除状态。
- 做关系检查时展示：
  - 基准 `pp -> index`
  - 当前逆向 `index -> pp_id_list`
  - 关系是否一致
  - 只有 patch-plan 模式才展示候选修复动作
- 如果用户要求完整数据，可以返回完整解析 JSON；但很大的嵌套字段要压缩展示，除非用户明确要全部字段。
- 如果用户要求查看某个 index 下全部 PP 数据，需要给出总数、全部 pp ids、每个 pp 的一致性摘要；只有用户要求或列表较小时才展示完整 JSON。
- 对 SG zipcode 检查，要清楚说明该 zipcode 是否 official，并包含接口返回结果。
