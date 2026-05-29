---
title: pipeline3.0 - 运营平台修改父子点数据具体字段
status: source-captured
confidence: medium
page_type: tool-guide
source_page_title: pipeline3.0 - 运营平台修改父子点数据具体字段
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-ops-platformmodifyparent-child-poi-fields.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline3.0 - 运营平台修改父子点数据具体字段

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 方案讨论
- 运营平台修改父子点 20251128
- 约定好的前提条件：
- 不允许重刷
- 如果父子点数据有问题，需要先下线
- 重入修改后的新的父子点数据
- 注意点
- 需改子点short_name时， 也需要修改父点extra_info里面的子点short_name信息
- 方案1
- 分两条线走：
- 针对父子点数据，依然保留父子点源， 修改pp，然后整个pp在标账化重新入hbase
- 针对非父子点数据，走正常的poi_platform源的修改数据路径，支持修改所有字段
- 这个方案要求的前提是：不允许重刷
- 方案2
- 新增一个比父子点、poi_platform更高级别的源
- 方案3
- 保证poi_platform的优先级最高
- pipeline重改父子点的处理逻辑
- pipeline 针对poi_platform 修改逻辑，重新升级，支持所有字段的修改
- 具体task
- 运营平台
- 查询index的api添加新的返回字段short_name， 允许非父子点时为空值
- 前端支持short_name输入框
- 编辑数据添加short_name字段，并将字段封装到msg下发给pipeline
- access
- 原始数据格式中添加short_name字段
- std
- 修改parentwithchild源pp （需要注意与原有相关逻辑的相关影响）
- 更新short_name
- 发送给control的消息类型为hot_fix_update
- 总控
- hot_fix_update场景下，读取pp2index关系，获取pp对应的历史index
- 针对历史index与现有index对比，保证父子点聚合关系未发生变更；
- 针对聚合关系发生变更的父子点运营数据进行拦截。
- 融合
- 查看融合关于父子点的处理逻辑
- 如若子点的short_name发生了修改
- 读取父点的index，对child_name等需要修改的字段进行修改
- 写入ES和Hbase
- 方案1 具体分工与排期
- 运营平台	jamestao	0.5	12.1
- access & std
- jamestao	1.5	12.3
- control	lipeng	1	12.4
- fusion	xipeng	1.5
- 联调	all	1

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

- `raw/confluence/map-team/pipeline3-ops-platformmodifyparent-child-poi-fields.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2998559918
