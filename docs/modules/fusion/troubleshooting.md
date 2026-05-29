# Fusion Troubleshooting

## Purpose

按 fusion 常见异常给排障线索，核心依据是 `TraceMsg` 里的 `event_list` + `error_code`。

## 1. `READ_OLD_INDEX_ERROR`

常见于：

- `delIndex`/`oldIndex` 读取失败
- `index_id` 在索引表不存在
- 分表 region 取值错误

检查：

- trace 中是否有 `read old index error`/`read from pp/index table` 等
- 对照 `fusionConfig.properties` 中 `index_table_name_for_region_json`
- 对齐 `ControlMessage.region` 与 `Region.normalizeRegionKey(region)`

## 2. `READ_PP_IO_ERROR` / `FIND_NO_PP_ERROR` / `NOT_FIND_SOME_PP`

`READ_PP_IO_ERROR`：

- 批量读取 pp 时 IO 异常
- `readFromPPTable/readListFromPPTable` 抛异常

`FIND_NO_PP_ERROR`：

- `pp_ids` 全部找不到
- 执行会在融合前直接失败并返回 `Boolean=false`

`NOT_FIND_SOME_PP`：

- 部分 pp 缺失，且会继续融合
- trace 里有 `pp_not_exist`，需核对 pp 表与消息一致性

## 3. delete-only 分支误触发

检查 `message_type`、`secondControlFusionSchema`、`controlMultiFusionSchema`。

正常会进入 delete 分支时：

- merge / multi_merge 删除事件
- refresh_delete
- source / 场景要求把挖掘源打散

可见信号：

- trace `DELETE INDEX`、`ALL DATA_MINING DELETE`
- HBase 写失败会有 `DEL_MERGED_INDEX_ERROR` 或 `DELETE INDEX OR ES ERROR`

## 4. 单 PP 被当作挖掘源删除

当 source = `data_mining / address_std / zipcode_std` 且单 PP 成簇时，会走：

- 若有旧 index：先标记删除 + ES 删除
- 若无旧 index：仅记日志后返回

对应事件：

- `DATAMINING DELETE`
- `read old index`/`delete res to hbase or es error`

## 5. `WRITE_TO_INDEX_OR_ES_ERROR`（最常见）

触发点：

- HBase put index 失败
- ES put 失败
- Milvus upsert 异常

检查顺序：

- `esUtil.putIntoES` 是否能打到正确 region index
- `index.routing` 是否为空或脏值
- ES credentials / index 名是否和配置一致
- HBase 连接表是否分表路由到目标 region

## 6. 200m 距离规则导致定位来源替换

事件 `DISTANCE OVER 200` 时，地址源与坐标源偏移较大，融合会把坐标主源替换为地址主源。

判断：

- `address lat lon`
- `location lat lon`
- 两者 `distance > 200.0`

## 7. 所有参与 PP 都是挖掘源

如果 cluster 全是挖掘类/Polygon 源，会直接做黑洞：

- trace `ALL DATA_MINING DELETE`
- 会把 `secondControlFusionSchema` 置入并返回待删除流程

## 8. 只做 alias/无主源改动场景（`ONLY ONE ADD TO INDEX`）

触发于单 PP 追加到 index 且 `compareAddPPAndOldIndex(...) == true` 的路径：

- 新增 alias + `pp_ids`
- 标签继承可能发生
- ES 只在需要时写（通常 `is_polygon_updated`/`is_stvw_updated` 触发）

## 9. 选择规则看起来不符合预期

核对优先级链：

- `addressPriority` / `locationPriority` 从 `data_priority.json`
- `LocationComparator` / `AddressComparator(VN special)` / `VNAddressComparator`
- 特例覆盖顺序：`ZipcodeStd` -> `Waze zipfill` -> `AddressStd` -> `VipMining` -> `PoiPlatform` -> `ParentChild`

若仍异常，先在 trace 查看：

- `fusion_type`（输入 PP 集合）
- `master_pp_id / master_address_pp_id`
- `selected_polygon` / `selected_street_view`
- `singlePolygon` / `waze_zipcode_fill` / `new_fmt` 等事件

## 10. parent-child 关系未刷新

出现场景：

- 增删子点未联动父节点 `child_ids`
- 子点 `short_name` 未同步到父节点

检查：

- trace 有 `node_tp is parent/child`
- `current parent relationship` / `remove child,need to change parent`
- `current child_ids` 与 `new_child_ids`

报错码：

- `READ PARENT POI INDEX ERROR`
- `WRITE PARENT POI INDEX ERROR`

## 11. split 回聚合但最终没自聚

只分两类 split 会回聚合：

- split
- split_no_reverse

其他拆分若误走标准 fusion 直接出站，需确认：

- `Control` 中对应 sideOutput 是否正确打 tag
- `splitNeedAggUnionStreamOperator` 是否包含 `splitStreamOperator/ splitNoReverse`
- `HbaseWriteFunction` 是否为 split 路径写完关系后成功产出 `splittoAggregateDataStream`

## 12. 需要补的 S3 信息

- 若 `DynamicConfig` 与 static `data_priority.json` 不一致，先核对是否已有 hot-deploy 机制
- `read_from_S3_period` 在现有实现里是配置项，但实际未看到定时刷新回写逻辑
