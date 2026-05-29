---
title: Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）
status: source-captured
confidence: medium
page_type: query-guide
source_page_title: Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
confluence_url: https://confluence.shopee.io/pages/viewpage.action?pageId=2306378469
google_docs_url: https://docs.google.com/document/d/1wvlUKJOqHHA2qD56t5XAL3wF9u59iVU9_PSe6ldMRcs/edit?usp=sharing
sources:
  - raw/confluence/map-team/pipeline3-poi-addressdata-query-es-kibana.md
  - raw/google-docs/pipeline3-poi-addressdata-query-es-kibana.md
  - raw/confluence/map-team/engineering-ops-handbook-page-tree.md
last_captured: 2026-05-21
---

# Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）

# TL;DR

本页用于整理 POI 与门址数据在 ES/Kibana 中的查询分析方法。Confluence 工程操作手册子页面只提供 Google Docs 链接，本次已按用户授权打开该 Google Docs 并采集纯文本正文。

核心内容：

- 常见数据类型：PP 数据、母库数据、关系库。
- 常见查询：
  - 通过地址文本查询 index id。
  - 通过地址文本查询 pp id，并追踪该 PP 绑定到哪一条 index。
  - 通过 index id 查询母库详细信息。

注意：Google Docs 导出的纯文本不包含截图 OCR 内容；截图里的具体 Kibana 界面字段、索引名称、按钮位置如未出现在文本中，仍保留 TODO(人工确认)。

# 查询目的

- 使用 ES/Kibana 对 POI 与门址数据进行查询分析。
- 通过原始地址文本或格式化地址文本搜索 PP 数据或母库数据。
- 根据 PP 与 index 的关系，定位一个 PP 对应/绑定到哪一条 index。
- 根据 index id 查询母库中对应 POI/门址的详细字段。

# 适用场景

- 排查某个地址文本在 Pipeline3.0 ES 中是否存在。
- 根据地址文本找到对应的 PP 数据、PP id 或 index id。
- 分析 PP 数据和母库数据之间的关系。
- 分析 PP 到 index 的正向/反向关系。
- 需要比 DI/Hive 查询更快地查看 pp-index 关系时，使用已灌入 ES 的关系库查询。

# 前置条件 / 权限

- 能访问 Confluence 工程操作手册页面。
- 能访问该 Confluence 页面中授权链接的 Google Docs。
- 能访问 ES/Kibana 查询环境。
- 需要知道要查询的数据版本或对应 ES 索引；原文说明 ES 索引一般由研发按照数据版本日期命名。
- TODO(人工确认): ES/Kibana 入口、账号权限申请方式和具体 index pattern 需要结合 [Pipeline3.0 - ES 数据查询](pipeline3-es-data-query.md) 或人工确认。
- TODO(人工确认): DI 数据平台入口、Hive 表名、关系库 ES 索引名未在 Google Docs 纯文本中明确列出。

# 输入参数

根据 Google Docs 原文，常用输入包括：

- 地址文本：可以是原始地址文本，也可以是 format addr / fmt 地址文本。
- PP id / ppid：用于进一步查询 PP 到 index 的关系。
- index id / placeid：用于查询母库数据详细信息。
- ES 索引：按查询对象选择，例如 PP 索引、pp 到 index 的关系库索引、母库索引。
- 数据版本日期：用于选择对应版本的 ES 索引。

字段说明：

- `placeid`: 母库的 index id。
- `master_address_pp_id`: 母库数据融合选择地址时使用的地址文本对应的 pp id。
- `master_pp_id`: 母库数据融合时选择的坐标源 pp id。

TODO(人工确认): `format addr`、`fmt 地址文本` 在具体 ES 字段中对应的准确字段名，以及各索引中的字段命名。

# 查询入口

- Google Docs 手册来源：`raw/google-docs/pipeline3-poi-addressdata-query-es-kibana.md`
- Confluence 工程操作手册入口：`raw/confluence/map-team/pipeline3-poi-addressdata-query-es-kibana.md`
- ES/Kibana 入口可参考：`query/pipeline3-es-data-query.md`
- DI 数据平台：原文提到关系库可直接上 DI 数据平台查询 Hive 表，但未给出具体入口。

# 数据类型说明

## A. PP 数据

PP 数据对应早期 Pipeline 的零件数据，主要包含：

- 原始地址串。
- 经过切词等标准化之后的 format addr。

当对应 PP 数据建好索引后，可以直接在 Kibana 上做文本搜索。ES 一般会按文本相关性排序输出。

## B. 母库数据

母库数据对外一般指分发给检索的分发库数据；Pipeline 内部还存在一个全量母库数据。两者区别在于分发库会受到完整度过滤等限制。

母库数据的主要成分：多个 PP 聚簇后，经过融合选取构成的各类字段。

Google Docs 原文说明：截图左侧下方是母库所有字段，右侧是具体数据，红框中的箭头可点开查看具体字段值。

核心字段：

- `placeid`: 母库的 index id。
- `master_address_pp_id`: 母库数据融合选择地址时使用的地址文本对应的 pp id。
- `master_pp_id`: 母库数据融合时选择的坐标源 pp id。

## C. 关系库

关系库主要表示 PP 和 index 的正向关系、反向关系等。数据查询分析时通常关注 PP 到 index 的关系。

查询方式有两种：

1. 直接上 DI 数据平台查询 Hive 表。
   - 优点：直接查 Hive。
   - 缺点：查询较慢，原文说明需要等几十秒。
2. 由数据侧直接将 PP 到 index 的关系灌入 ES，然后直接在 ES 上查询 id。
   - 优点：可以快速查询 PP/index 正反关系。

# ES/Kibana 查询步骤

## A. 通过地址文本查询 index id

适用输入：原始地址文本或 fmt / format 地址文本。

步骤：

1. 选择要查询的 ES 索引。
   - 原文说明：一般研发会按照数据版本日期命名索引。
2. 在 ES/Kibana 查询框直接输入地址文本。
3. 查看 ES 按文本相关性排序返回的结果。
4. 从结果中定位目标 index id / placeid。

TODO(人工确认): 具体选择哪个 index pattern、查询框使用 KQL 还是普通搜索、是否需要字段限定。

## B. 通过地址文本查询 pp id，并确定对应 PP 绑定到哪一条 index

适用输入：fmt 地址或原始用户输入地址。

步骤：

1. 选择 PP 索引。
2. 输入地址文本，查询对应 ppid。
3. 确定 ppid 后，查询 PP 到 index 的关系库索引。
4. 根据关系库查询结果确定对应的 index id。
5. 原文说明：后续这个表会直接和 PP 库合并，届时可直接在 PP 库查看对应 index id。
6. 通过 index id 查询母库数据。

TODO(人工确认): PP 索引和 PP 到 index 关系库索引的具体名称。

## C. 查询母库 index id 对应的详细信息

步骤：

1. 使用前一步得到的 index id / placeid。
2. 选择母库相关 ES 索引。
3. 使用 index id 查询母库数据。
4. 打开结果详情，查看具体字段值。

TODO(人工确认): Google Docs 纯文本中 C 部分只保留标题，没有完整展开步骤；需人工结合截图或原文界面补充具体筛选字段。

# 结果解读

- 如果通过地址文本查到 PP 数据：说明该地址文本在对应 PP 索引中存在；排序通常受 ES 文本相关性影响。
- 如果查到 ppid，但查不到 index id：需要检查 PP 到 index 的关系库是否已灌入 ES，或改用 DI/Hive 查询关系库。
- 如果通过 index id 能查到母库数据：可以进一步查看母库融合后的字段，如 `placeid`、`master_address_pp_id`、`master_pp_id` 等。
- 如果母库结果与 PP 数据不一致：需要关注母库是多个 PP 聚簇后融合选取的结果，且分发库可能受完整度过滤等限制。
- 如果查询结果为空：优先检查索引版本日期、查询文本、字段/索引选择、PP/index 关系是否已入 ES。

# 验证与交叉检查

- 用同一地址文本分别查询 PP 索引和母库索引，确认 PP 与母库结果是否能通过关系库串起来。
- 查询到 ppid 后，再查 PP 到 index 的关系库，确认对应 index id。
- 用 index id / placeid 查询母库详细信息，确认字段值。
- 如果 ES 结果不确定，可使用 DI 数据平台查询 Hive 表作为关系库交叉检查，但原文说明该方式较慢。
- 与 [Pipeline3.0 - ES 数据查询](pipeline3-es-data-query.md) 中的 region/index 入口和 index 映射交叉确认。

TODO(人工确认): 是否有标准的数据量、字段完整度、版本日期校验 SQL 或 Kibana saved view。

# 风险点

- ES 文本搜索按相关性排序，第一条结果不一定就是业务上正确的目标数据。
- 地址文本可能存在原始文本、fmt/format addr 等不同形态，查询文本不一致会影响结果。
- 母库数据与分发库数据不是完全等价：分发库有完整度过滤等限制。
- PP 到 index 的关系如果未灌入 ES，只能走 DI/Hive 查询，速度较慢。
- 选择错误的数据版本日期或 ES 索引，可能误判数据不存在或关系错误。
- Google Docs 导出的纯文本不包含截图内容，截图中的字段名/按钮位置/示例结果未完全结构化。

# 常见问题

## 1. 通过地址文本查不到结果怎么办？

- 确认是否选择了正确的数据版本索引。
- 尝试使用原始地址文本和 fmt / format 地址文本分别查询。
- 确认对应 PP 数据是否已经建好索引。
- TODO(人工确认): 是否有推荐的字段限定或模糊查询方式。

## 2. 如何从地址文本追踪到母库 index？

1. 先在 PP 索引中用地址文本查询 ppid。
2. 再用 ppid 查询 PP 到 index 的关系库索引。
3. 得到 index id 后查询母库数据。

## 3. DI/Hive 查询和 ES 关系库查询怎么选？

- 原文说明 DI 数据平台查询 Hive 表较慢，需要几十秒。
- 如果数据侧已将 PP 到 index 的关系灌入 ES，优先用 ES 快速查询正反关系。
- TODO(人工确认): 哪些 region / 版本已经灌入 ES，需要人工确认。

## 4. 母库中的几个核心字段是什么意思？

- `placeid`: 母库 index id。
- `master_address_pp_id`: 融合选择地址时采用的地址文本对应 pp id。
- `master_pp_id`: 融合选择坐标源时采用的 pp id。

# 相关页面

- [Pipeline3.0 - ES 数据查询](pipeline3-es-data-query.md)
- [Pipeline3.0 - Hbase/Hive数据同步](pipeline3-hbase-hivedata-sync.md)
- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-poi-addressdata-query-es-kibana.md`
- `raw/google-docs/pipeline3-poi-addressdata-query-es-kibana.md`
- Confluence: `https://confluence.shopee.io/pages/viewpage.action?pageId=2306378469`
- Google Docs: `https://docs.google.com/document/d/1wvlUKJOqHHA2qD56t5XAL3wF9u59iVU9_PSe6ldMRcs/edit?usp=sharing`
