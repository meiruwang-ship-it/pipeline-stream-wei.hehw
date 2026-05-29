---
title: pipeline 3.0 - BR zipcode 补充坐标
status: source-captured
confidence: medium
page_type: country-runbook
source_page_title: pipeline 3.0 - BR zipcode 补充坐标
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-br-zipcode-fill-coordinates.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline 3.0 - BR zipcode 补充坐标

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 背景
- 实现方法
- 开发排期
- 任务位置
- 操作
- 操作历史
- BR 很多原始数据没有坐标，这些数据会被拦截
- 算法侧能够根据zipcode周期性挖掘坐标，给数据补充坐标，从而使这些补充了坐标的数据不被拦截
- 需要能够在刷br数据的时候，将这些挖掘数据生效，从而使一部分新添加坐标的数据生效
- 需求文档：BR 无坐标原始地址增加street匹配需求
- pipeline [REDACTED_EMAIL]
- 支持按照ad1-3 + street 1 查找坐标
- 支持按照zipcode查找坐标
- 优先按照admin1-3 + street 1查找坐标，如果找不到，再按照zipcode查找坐标
- 使用找到的坐标作为pp的坐标，并调整置信度
- 任务1 [REDACTED_EMAIL] ，注入hbase， 目标是将挖掘出的zipcode→ 坐标 的全量映射数据注入到hbase，需要封装为一个DI任务，要支持如下功能
- 在任务中实现清空hbase操作
- 需要调用大数据平台的api
- 需要能够保证在异步操作的情况下，hbase真正被清空
- 识别出算法侧zipcode数据的最新分区
- 将最新分区数据注入hbase
- 需要支持限速
- 需要支持hash，免得出现数据不均衡
- 将street→坐标数据 注入hbase
- 说明：这是和zipcode不同的数据，也是由算法侧提供，目标也是相同的，但该数据不会周期性生产，之所以在这里做，是为了防止重复创建功能相似的hbase表
- 任务2 Junqi Ge ， 筛选并发送数据，目标是计算zipcode→坐标数据  不同版本的diff，筛选出需要重新处理的ods数据
- 记录上一次数据生产时使用的 zipcode→ 坐标数据 的分区，能够识别当前最新分区
- 计算出2个分区的 diff 数据（diif数据为变更的zipcode分为三种情况 1.old表 new表都存在 存在更新 且更新坐标距离大于500m  2. old表不存在，new表存在 属于新增   3.old表存在 new表不存在 属于删除，需要将之前映射的坐标归零）
- 根据zipcode数据，筛出 zipcode有更新的pp，再查pp对应的ods数据 需要找出无坐标的ods数据
- 发送ods数据
- 任务关系
- 注入hbase 任务短期内手动触发，长期应对接到生产zipcode→坐标数据的任务
- 筛选并发送数据的任务 依赖注入hbase的任务触发
- 完成开发部署后，在这里给出任务位置信息，并给大家配置权限，保证都能操作
- pipeline [REDACTED_EMAIL]  11.30
- 支持按照ad1-3 + street1 查找hbase
- 调整与zipcode补充坐标的顺序
- 注意两种情况下重置不同的置信度
- 任务1 [REDACTED_EMAIL]  11.30
- 任务2 Junqi Ge  11.30
- 每次跑br数据时，需要手动触发一下注入hbase的任务
- 执行完任务后，任务2 需要更新配置，记录本次对应的zipcode→ 坐标数据的最新分区
- pipeline这边大家在跑br数据时，都需要关注这个事情 [REDACTED_EMAIL] Junqi Ge Peng Li
- 每次操作后，大家在这里记录一下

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

- `raw/confluence/map-team/pipeline3-br-zipcode-fill-coordinates.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2535435967
