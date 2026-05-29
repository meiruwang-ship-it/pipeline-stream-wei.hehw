---
title: Pipeline 3.0 - 注入向量数据
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline 3.0 - 注入向量数据
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-vector-injection.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline 3.0 - 注入向量数据

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 注入方法
- 更新脚本
- 配置任务
- 查看任务
- 检查方法
- 登录milvus后台
- 检查注入数据量
- 索引向量
- 加载向量
- 按照如下图示，找到对应的脚本，更新向量文件路径
- 完成更新后，点击保存按钮
- 保存后，点击提交按钮，提交到dev环境
- 按照如下图示，找到对应的任务，更新milvus collection名称
- 点击任务页面的scheduler按钮，即可跳转到任务执行详情页面
- 后台url:
- http://milvus-map-poi-attu.data-infra.shopee.io/#/
- 输入milvus地址：
- http://milvus-map-poi.data-infra.shopee.io:19530
- 输入用户名、密码 找@jamestao.yang 要密码
- 然后进入collection页面，查看对应collection的entity数据
- 如果数量与注入量一致，则成功完成向量注入
- 如图所示
- 点击collection 名称，进入collection页面
- 按照如下参数配置
- 创建完索引后，需要将向量加载到内存后才能进行检索
- 重新进入collection列表页，点击加载操作

# 前置条件 / 权限

TODO(人工确认): 请基于 raw 中的任务平台、Hive/HBase/ES/Kibana/DataSuite/运营平台入口逐项确认权限。

# 输入参数

TODO(人工确认): 请基于 raw 中出现的 region、grass_date、version、source、table、index、pp_id、index_id 等字段补全。

# 操作步骤

TODO(人工确认): 本页已保存 raw；执行生产操作前，必须回看 raw/原始 Confluence，确认步骤、环境、参数和影响范围。

# 验证步骤

TODO(人工确认): 从 raw 中提取 Hive/ES/HBase/Kibana/平台状态/任务日志/trace 等验证方式后再执行。

# 风险点

- 本页包含批量采集正文，但截图和 UI-only 细节可能未完整 OCR。
- 涉及生产数据修改、注入、重刷、发布、HBase/Hive/ES 操作时，必须确认 region、环境、版本和回滚方案。
- 不要只凭标题或本页自动抽取要点执行破坏性操作。

# 截图 / OCR notes

详见 raw 文件末尾 `## 截图 / OCR notes`。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-vector-injection.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2393060949
