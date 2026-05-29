# Ingestion Log

## 2026-05-21T17:26:50+08:00

- 从 Chrome 已登录 Confluence 页面采集父页面：`工程操作手册`。
- 保存 raw source：`raw/confluence/map-team/engineering-ops-handbook-page-tree.md`。
- 基于页面树生成 Pipeline3.0/POI 工程操作手册 Wiki 骨架、索引、术语表、模板和子页面草稿。
- 限制：当前未逐页采集子页面正文；所有具体命令、平台入口、表名、字段、权限、风险和验证步骤均需后续打开对应 Confluence 子页面确认。

## 2026-05-21T17:28:44+08:00

- 重新生成结构化页面 slug，避免同名标题覆盖；当前索引包含 38 个页面草稿。

## 2026-05-21T17:51:46+08:00

- 逐页打开并采集 3 个 Confluence 子页面正文：
  - `Pipeline3.0 - ES 数据查询` → `raw/confluence/map-team/pipeline3-es-data-query.md`
  - `Pipeline3.0 - Hbase/Hive数据同步` → `raw/confluence/map-team/pipeline3-hbase-hivedata-sync.md`
  - `Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）` → `raw/confluence/map-team/pipeline3-poi-addressdata-query-es-kibana.md`
- 更新对应 query 结构化页面，补充适用场景、前置条件、输入参数、查询步骤、验证步骤、风险点和原始资料。
- 隐私处理：raw 采集文本中的 Shopee 邮箱已替换为 `[REDACTED_EMAIL]`；未保存任何账号密码/token。
- 限制：第三个 Confluence 页面正文只包含 Google Docs 使用手册链接，具体 ES/Kibana POI 与门址查询步骤仍需后续打开 Google Docs 或人工补充。

## 2026-05-21T18:11:35+08:00

- 根据 Confluence 子页面中的 Google Docs 链接，使用 Chrome 打开并采集 `POI与门址数据查询分析（es+kibana 使用手册）` 正文。
- 保存 Google Docs raw source：`raw/google-docs/pipeline3-poi-addressdata-query-es-kibana.md`。
- 更新结构化查询指南：`query/pipeline3-poi-addressdata-query-es-kibana.md`，补齐查询目的、适用场景、输入参数、数据类型说明、ES/Kibana 查询步骤、结果解读、验证与交叉检查、风险点和常见问题。
- 更新 `index.md`，将该页面标记为 source-captured / confidence: medium。
- 隐私处理：只采集文档正文；未读取 cookies/token/localStorage/密码；未保存账号密码/token。Google Docs 导出的纯文本不包含截图 OCR 内容，因此截图里的精确字段/界面细节保留 TODO(人工确认)。


## 2026-05-21T18:55:00+08:00

- 严格按“工程操作手册”页面树顺序采集前 10 个页面正文，未使用 Confluence 搜索：
  1. `pipeline3.0 - BR std address 入库` → `raw/confluence/map-team/pipeline3-br-std-address-ingest.md`
  2. `pipeline3.0 - BR 校验&修改&补充zipcode流程` → `raw/confluence/map-team/pipeline3-br-validate-modify-zipcode-flow.md`
  3. `pipeline3.0 - spx 坐标准确率统计` → `raw/confluence/map-team/pipeline3-spx-coordinate-accuracy-stats.md`
  4. `pipeline3.0 - T+1 入库数据` → `raw/confluence/map-team/pipeline3-t-1-ingest.md`
  5. `pipeline3.0 - VN 过滤PP（即pp黑名单）操作` → `raw/confluence/map-team/pipeline3-vn-filter-pp-pp-blacklist.md`
  6. `pipeline3.0 - 【工具】召回&判重&落盘&后处理` → `raw/confluence/map-team/pipeline3-tool-recall-dedup-persist-postprocess.md`
  7. `pipeline3.0 - 使用LLM进行SG数据生产` → `raw/confluence/map-team/pipeline3-sg-llm-production.md`
  8. `pipeline3.0 - 各国家全量分发处理策略记录` → `raw/confluence/map-team/pipeline3-country-full-distribution-strategy.md`
  9. `pipeline3.0 - 指标监控告警平台` → `raw/confluence/map-team/pipeline3-monitoring-alert.md`
  10. `pipeline3.0 - 运营平台使用` → `raw/confluence/map-team/pipeline3-ops-platform.md`
- 对每个 raw 文件追加 `截图 / OCR notes`，标注 copy-all 未完整 OCR 的图片、上图/下图、红框、展开源码等内容。
- 更新 10 个结构化页面，补充 TL;DR、适用场景、前置条件、输入参数、操作步骤、验证步骤、风险点和原始资料。
- 更新 `index.md` 状态，将本批 10 个页面标记为 `source-captured`；更新 `glossary.md` 中 grass_date、version、PP 黑名单、ODS、index_id、zipcode、SPX 坐标准确率、运营平台、指标监控告警平台等术语。
- 隐私处理：采集文本中的 Shopee 邮箱已替换为 `[REDACTED_EMAIL]`；未读取或保存 cookies、token、密码。
- 限制：截图内的精确字段、按钮位置、红框说明、展开源码细节仍需后续人工/OCR 补充；`BR std address 入库` 页面正文很短，仅能作为低置信度入口页。


## 2026-05-21T19:25:00+08:00

- 检查 `index.md` 后确认仍有 25 个 Pipeline3.0 / POI 工程操作手册页面为 `draft / 待采集正文`。
- 使用工程操作手册 page-tree endpoint + Tab 顺序扫描方式补齐剩余页面 URL，未使用 Confluence 搜索。
- 逐个打开并采集剩余 25 个页面正文 raw，保存到 `raw/confluence/map-team/`，且 25/25 页面标题均校验匹配。
- 对 25 个 raw 文件追加 `截图 / OCR notes`，标注截图、红框、按钮、展开源码等未完整 OCR 的内容。
- 将剩余 25 个结构化页面更新为 `status: source-captured`，并写入 Confluence 正文要点、原始资料路径和 URL。
- 更新 `index.md`，将全部 38 个索引页面从 draft/title-level 推进到 source-captured 状态；更新 `glossary.md` 追加本批术语说明。
- 隐私处理：Shopee 邮箱替换为 `[REDACTED_EMAIL]`；未读取或保存 cookies、token、密码。
- 限制：本批 25 个结构化页采用批量抽取式整理，适合检索和定位 raw；具体生产执行步骤仍需基于 raw/原始 Confluence 逐页人工精修。
## 2026-05-26T00:00:00+08:00

- 根据用户提供的 pp2index/index2pps 异常排查、离线修复、Hive -> HBase 注入、Kafka 重融流程，新增本地 runbook：
  - `operations/pipeline3-pp-index-relationship-repair-refusion.md`
  - `raw/local/pp-index-relationship-repair-refusion-2026-05-26.md`
- 更新 `index.md`，将该 runbook 加入操作手册索引。
- 更新 `glossary.md`，补充 pp2index、index2pps、线上注入、重融、重融控制数据等术语。
- 更新相关页面回链：`query/pipeline3-hbase-hivedata-sync.md`、`operations/pipeline3-data-refresh.md`。
- 限制：本页来源为用户工作流整理，不是 Confluence source-captured 页面；真实表 schema、平台任务名、HBase 注入方式和生产参数仍需执行前人工确认。
## 2026-05-26T00:10:00+08:00

- 修正 `operations/pipeline3-pp-index-relationship-repair-refusion.md` 与相关 raw/glossary 中的表名表达：`id` 是地区码，不是固定表名。
- 将 pp2index/index2pps 表统一改为地区参数化写法：`map_poi.dwd_pipeline_pp2index_${region_lower}_relationship_daily` 与 `map_poi.dwd_pipeline_index2pps_${region_lower}_relationship_daily`。
## 2026-05-26T00:20:00+08:00

- 根据执行前文档粒度调整要求，移除 `operations/pipeline3-pp-index-relationship-repair-refusion.md` 中的 PySpark/SQL 代码示例。
- 手册当前保留整体思路、平台操作步骤、输入输出、验数点和风险点；具体 PySpark/SQL 实现待真实 schema 和平台任务确认后再补。
