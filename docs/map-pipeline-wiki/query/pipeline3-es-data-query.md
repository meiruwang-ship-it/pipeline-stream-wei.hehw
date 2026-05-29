---
title: Pipeline3.0 - ES 数据查询
status: source-captured
confidence: medium
page_type: query-guide
source_page_title: Pipeline3.0 - ES 数据查询
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
confluence_url: https://confluence.shopee.io/pages/viewpage.action?pageId=2364771238
sources:
  - raw/confluence/map-team/pipeline3-es-data-query.md
  - raw/confluence/map-team/engineering-ops-handbook-page-tree.md
last_captured: 2026-05-21
---

# Pipeline3.0 - ES 数据查询

# TL;DR

本页用于记录 Pipeline3.0 POI ES / Kibana 查询入口，以及各 region 对应的 ES index 信息。当前 Confluence 正文已采集，但页面正文较简略，截图中的细节没有被 OCR 完整解析；涉及账号、密码、截图操作细节时仍需人工确认。

# 查询目的

- 进入 POI ES 服务或 Kibana 查看 Pipeline3.0 ES 数据。
- 根据 region 选择对应的 ES index。
- 使用 Kibana 辅助排查 POI / Pipeline3.0 数据查询问题。

# 适用场景

- 需要查询 Pipeline3.0 写入 ES 后的数据是否存在、字段是否符合预期。
- 需要按国家/region 选择对应 ES index 进行排查。
- 需要通过 Kibana saved object / goto 链接查看特定 region 的查询视图。

# 前置条件 / 权限

- 需要能访问 Shopee 内部 Confluence 与内部 ES/Kibana 网络。
- ES 入口：`portal-map-poi-es-prod-k8s-es.data-infra.shopee.io`。
- Kibana 入口：`http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/home#/`。
- Confluence 原文写明：用户名、密码需找 pipeline 工程同学咨询。
- TODO(人工确认): 具体账号申请路径、权限组、是否需要 VPN / 跳板机 / SSO。
- 不要把 Kibana / ES 用户名、密码写入本 wiki；如 raw 中出现实际凭证必须替换为 `[REDACTED]`。

# 输入参数

- `region`: 国家/地区代码，如 ID、MY、TH、VN、PH、BR。
- `index`: 需要查询的 ES index。Confluence 中采集到的 region 对应关系：
  - ID: `map_pipeline_index_new`
  - MY: `map_pipeline_index_my`
  - TH: `map_pipeline_index_th`
  - VN: `map_pipeline_index_vn`
  - PH: `map_pipeline_index_ph`
  - BR: `map_pipeline_index_br`
- TODO(人工确认): 查询字段、时间范围、POI ID / address ID / source 等常用过滤条件，需要结合 Kibana 截图或后续正文补充。

# 查询入口

1. ES 入口：`portal-map-poi-es-prod-k8s-es.data-infra.shopee.io`
2. Kibana 入口：`http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/home#/`
3. VN Kibana saved view / goto 链接：见 raw 原文。

# 查询步骤

1. 打开 Kibana 入口或对应 region 的 Kibana saved view。
2. 按 region 选择对应 ES index。
3. 按需要补充查询条件，例如 POI ID、address ID、source、时间范围等。
4. 执行查询后检查命中文档、字段值和更新时间。
5. 如 Kibana 无法登录或没有权限，联系 pipeline 工程同学确认账号/权限。

TODO(人工确认): Confluence 页面里的 Kibana 截图没有完整转成文本，具体按钮路径、筛选字段名称、查询 DSL 示例需要后续 OCR 或人工补充。

# 结果解读

- 查询命中且字段符合预期：说明对应 region 的 ES index 中已有目标数据。
- 查询无结果：需要继续检查 index 是否选错、过滤条件是否过窄、数据是否还未注入 ES、或 upstream/HBase/Hive 是否缺数据。
- 字段异常：需要结合 Pipeline3.0 入库、ES 注入、数据发布记录等页面继续排查。

# 验证与交叉检查

- 与 HBase / Hive 查询结果交叉检查目标 POI 或门址是否存在。
- 与 Pipeline3.0 数据发布记录、ES 注入页面确认当前版本是否已发布/注入。
- 对跨 region 数据，先确认 region 与 index 映射是否正确。

# 风险点

- 查询错 region / index 会导致误判为“数据不存在”。
- Kibana saved view 可能过期；如果链接打不开，需要回到 Kibana 首页手动选择 index。
- 页面中涉及账号密码咨询，但不得在 wiki 中保存任何实际凭证。
- Confluence 页面截图内容未完全结构化，截图中的红字说明需要后续人工确认。

# 常见问题

- TODO(人工确认): Kibana 登录失败的处理路径。
- TODO(人工确认): ES 查询超时或权限不足时的处理路径。
- TODO(人工确认): 具体 DSL 查询样例。

# 相关页面

- [Pipeline3.0 - Hbase/Hive数据同步](pipeline3-hbase-hivedata-sync.md)
- [Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）](pipeline3-poi-addressdata-query-es-kibana.md)
- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-es-data-query.md`
- Confluence: `https://confluence.shopee.io/pages/viewpage.action?pageId=2364771238`
