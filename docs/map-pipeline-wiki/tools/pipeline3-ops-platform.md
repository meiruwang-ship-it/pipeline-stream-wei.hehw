---
title: pipeline3.0 - 运营平台使用
status: source-captured
confidence: high
page_type: tool-guide
source_page_title: pipeline3.0 - 运营平台使用
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-ops-platform.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - 运营平台使用

# TL;DR

运营平台用于 POI 编辑、父子点编辑和数据分析；入口包含 QA 平台和 ops.map.shopee.io，权限通过 SOUP 申请 Map Operation Platform 的 POI Data Ops 等角色。

# 适用场景

- 查询/修改/新建/删除 POI。
- 编辑 polygon。
- 查询和维护父子点关系。
- 做母库/PP 库精确或模糊查询分析。

# 前置条件 / 权限

- 测试/线上 SOUP 权限。
- Portal: Map Operation Platform。
- Role: POI Data Ops 或相应业务角色。
- 修改/新建/删除任务需要审核。

# 输入参数

- index_id
- pp_id
- 地址文本
- admin 信息
- fmt_address
- 坐标/polygon
- 父子点关系信息

# 操作步骤

- 平台入口：https://data.tool.qa.map.shopee.io。
- 权限申请：测试 https://soup.test.shopee.io/request-access；线上 https://soup.shopee.io/request-access。
- 编辑 POI 入口：https://ops.map.shopee.io/#/MapQAToolPlatform/POIData/edit。
- 修改地址：用 index_id 精确查询，选择目标数据，点击编辑，修改地址成分/坐标，提交任务，进入任务列表，联系审核。
- 新建地址：确认母库不存在目标数据后人工新建，填写 admin、fmt_address、坐标等，提交后审核，通过后生成新 index_id。
- 删除数据：查询到数据后点击删除，审核通过后删除。
- 编辑 polygon：在编辑页面用地图工具箱重画 polygon，提交并审核后验证。
- 父子点编辑：当前原文说明支持 ID/MY/VN/TH，其他国家待调试开放。

# 验证步骤

- 提交任务后在任务列表查看任务详情，核对输入信息与原始数据对比。
- 审核通过后用 index_id 或 pp_id 重新查询确认修改/新增/删除生效。
- polygon 修改后重新进入编辑页面确认 polygon 生效。

# 风险点

- 早期模糊文本查询存在 ES 召回排序问题，母库是否存在目标结果应先从查询平台分析。
- 新建地址是强制更新，必须确认母库不存在对应数据。
- 修改/新建/删除均依赖审核，不能把提交任务等同于生效。
- 截图中红框字段、按钮位置未完整 OCR，需要以平台当前 UI 为准。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-ops-platform.md`
