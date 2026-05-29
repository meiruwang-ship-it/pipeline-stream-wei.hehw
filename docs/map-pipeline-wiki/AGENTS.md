# Map Pipeline Wiki Agent Rules

## 目标

这个目录是 Shopee Map Team / POI 工程操作手册的本地 agent-readable Wiki。
它的权威来源是 Confluence 页面：
https://confluence.shopee.io/pages/viewpage.action?pageId=795446499

## 查询规则

1. 回答 Pipeline3.0、POI 工程、数据入库、ES/HBase/Hive 查询、运营平台、父子点、数据重刷、数据发布相关问题时，先读 `index.md` 定位页面。
2. 涉及具体命令、表名、字段名、平台入口、权限、回滚动作时，必须回到 `raw/` 或对应 Confluence 页面确认；不要凭标题编造。
3. 输出时区分：
   - `已整理确认`：来自已采集 Confluence 正文或 raw source。
   - `待人工确认`：目前只有页面树/标题，未采集子页面正文。
4. 如果页面内容冲突，以更新更近、来源更明确的 Confluence 页面为准，并在答案里说明冲突。
5. 不要保存或输出密码、token、cookie、API key、个人隐私数据。

## Ingestion 规则

1. 每次打开新的 Confluence 子页面，先保存原文到 `raw/confluence/map-team/`。
2. 再把原文整理到 `operations/`、`query/`、`tools/`、`countries/` 或 `troubleshooting/`。
3. 每个结构化页面必须包含 `sources:` 指向 raw 文件。
4. 不确定的信息用 `TODO(人工确认)`，不能猜。
5. 更新后同步修改 `index.md`、`glossary.md`、`log.md`。

## 页面类型

- `operations/`: 入库、重刷、发布、标准化、合并/分拆/下线/打标等操作手册。
- `query/`: ES、HBase/Hive、Kibana、TopN query、POI/门址查询分析。
- `tools/`: 运营平台、监控告警平台、召回/判重/落盘工具、poi编辑平台。
- `countries/`: BR/VN/SG/ID 等国家专项流程。
- `troubleshooting/`: 脏数据、异常数据、问题处理、故障排查。

## 回答模板

优先使用中文。回答操作类问题时至少包含：适用场景、前置条件、操作步骤、验证步骤、风险点、原始资料。
如果当前页面还未采集正文，先明确说“目前只有标题级索引，具体步骤需要继续打开 Confluence 子页面采集”。
