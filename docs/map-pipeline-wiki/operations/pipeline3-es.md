---
title: pipeline 3.0 - ES 注入
status: source-captured
confidence: medium
page_type: runbook
source_page_title: pipeline 3.0 - ES 注入
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-es.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline 3.0 - ES 注入

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 操作步骤
- 创建index
- 创建并执行DI平台任务
- 创建kibana索引
- 参考资源
- 创建 es index， 这一步可以直接在kibana操作台上面执行
- 读取pp并注入es，具体实现方法参考下面的脚本
- 创建kibana index pattern （便于在kibana进行人工查询数据）
- 说明：如果没有登陆用户名和密码，找pipeline同学要即可
- 进入操作台页面
- 入口：http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management
- 进入devtool页面
- 整理mapping json，直接创建index即可
- 根据需求修改附件中的注入es脚本
- 将脚本上传的DI平台
- 创建DI平台手动任务
- 设置参数并启动任务 （注意 poi_stat.zip是一个公共包，直接使用即可，其他参数需要根据自己具体情况进行修改）
- 进入操作页面：
- 进入Stack management
- 点击index pattern, 点击创建按钮
- 使用之前创建的es index 名称进行创建kibana index pattern 即可
- 说明，下面的2个资料，可以直接用来注入某个特定region、特定版本的全量PP数据，并能够关联对应的index id
- 一个可以参考的mapping json
- 参考mapping json
- 注入脚本
- 参考脚本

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

- `raw/confluence/map-team/pipeline3-es.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2535446048
