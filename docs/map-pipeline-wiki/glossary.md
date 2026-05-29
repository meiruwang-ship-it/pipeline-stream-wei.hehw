# Glossary / 术语表

## POI

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## Pipeline3.0

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## ES

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## HBase

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## Hive

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## Kibana

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## TopN query

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## AC

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## address_std

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## BR

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## VN

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## SG

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## ID

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## PP / PP黑名单

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 父子点

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 门址数据

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 运营平台

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 指标监控告警平台

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 召回

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 判重

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 落盘

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 后处理

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 白名单任务

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 数据重刷

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 数据发布记录

TODO(人工确认): 从 Confluence 子页面正文补充定义、使用场景和相关页面。

## 本批正文采集补充（2026-05-21）

### grass_date
Pipeline/DataSuite/Hive 任务中常用的日期分区或处理日期参数。本批页面中用于 T+1 入库、ES 注入、召回解析、统计表过滤等场景。

### version
Pipeline 任务输出与追踪的版本标识。本批页面中用于 SPX 统计、召回落盘结果、T+1 坐标准确率统计等场景；日志中的 sending version 是查询 trace 和最终结果的关键信息。

### PP / PP黑名单
PP 在本批页面中作为 Pipeline 处理对象/库中对象出现。VN PP 黑名单通过 HBase 表 `MAP:map_poi__vn_pp_to_filter` 存储待过滤 pp_id 与 reason，std 模块命中后拦截。

### ODS
原始数据层或原始数据记录。本批页面中 VN 黑名单操作需要将 pp_id 对应的 ODS 重新入库；运营平台也以 ods_id 是否绑定 index_id 作为实际入库量判断之一。

### index_id
母库/关系库/运营平台中用于精确查询和修改 POI 数据的重要 ID。运营平台修改地址、新建地址审核后生成新 index_id；全量分发策略中部分国家会对 index_id 做转换或排除。

### zipcode
邮政编码。BR zipcode 流程要求映射出的 zipcode 必须在官方 zipcode 列表中；SG LLM 生产流程也将 postal code 作为地址标准化与验证的重要组成。

### pfmt / fmt
BR zipcode 流程中，pipeline 为无 zipcode 或非法 zipcode 数据补齐 zipcode 后，会更新 pfmt 与 fmt。具体字段含义仍需从更多 Confluence 页面确认。

### SPX 坐标准确率
通过 SPX 订单数据发送到 pipeline 做标准化、召回、判重，再解析 Hive 宽表和指标表来评估坐标准确率。PH 可 T+1 例行；TH/ID/MY 等需指定参数并可能修改样本/zone 表逻辑。

### 运营平台
Map Operation Platform / POI Data Ops 使用的平台。可用于 POI 编辑、新建、删除、polygon 修改、父子点编辑和数据分析；提交修改任务后需要审核，通过后才生效。

### 指标监控告警平台
DataSuite Dashboard 中的 Pipeline 监控看板，包含字段覆盖、准入过滤、重复检测、文本覆盖率、SPX zone 准确率、每日新入、分发库统计等模块。

## 全量补抓补充（2026-05-21）

### 数据入库 / 增量入库 / 数据重刷
本批已补抓 `Pipeline3.0 - 增量入库`、`Pipeline3.0 - 挖掘数据入库操作手册`、`Pipeline3.0 - 数据重刷`、`Pipeline3.0 - 数据发布记录` 等页面 raw。具体任务参数、表名、发布/回滚细节以各 raw 与结构化页面为准，执行前需要确认 region、grass_date、version、环境和影响范围。

### 运营平台批量更新 / 父子点字段
本批已补抓 `运营平台修改父子点数据具体字段`、`运营平台支持批量更新数据`、`父子点数据操作规范`、`poi编辑平台` 等页面 raw。涉及生产数据变更和审核流程时，需以平台当前 UI 与原始 Confluence 截图为准。

### ES 注入 / TopN query / 向量注入
本批已补抓 `ES 注入`、`TopN query ac中间结果获取操作`、`注入向量数据` 等页面 raw。涉及 ES index、query、向量字段、任务日志时，应优先查 raw 中具体参数和验证方法。

### 国家专项补充
本批已补抓 BR zipcode 补坐标、BR 补充坐标、ID poi_name 隐私地址识别、VN 内部源增量数据修改坐标等国家专项页面 raw。国家专项流程不能跨国家复用。

## pp2index / index2pps 关系修复链路（2026-05-26）

### pp2index
`map_poi.dwd_pipeline_pp2index_${region_lower}_relationship_daily`，在本流程中作为 `pp_id -> index_id` 的正确答案。`${region_lower}` 是小写地区码，例如 `id`、`sg`、`my`、`th`、`br`。所有异常判断、修复分区和重融名单都以当前地区 pp2index 表为基准。

### index2pps
`map_poi.dwd_pipeline_index2pps_${region_lower}_relationship_daily`，记录 `index_id -> pp_ids`。理论上应等价于从当前地区 pp2index 表按 `index_id` 反向聚合得到的结果。

### 线上注入
将修复后的 Hive 分区通过平台 Hive -> HBase 同步写入线上 HBase。它修复的是线上关系输入，不会自动刷新已经生成的 index 成品。

### 重融
通过 Kafka 发数触发异常 index 基于当前线上正确关系重新生成成品。重融必须在 Hive -> HBase 注入成功之后执行。

### 重融控制数据
落在 HDFS parquet 上供发数脚本读取的数据，建议字段为 `pp_id,index_id,source,region`。其中 `index_id` 用于圈定异常成品，`pp_id/source/region` 用于触发 Kafka 发数。
