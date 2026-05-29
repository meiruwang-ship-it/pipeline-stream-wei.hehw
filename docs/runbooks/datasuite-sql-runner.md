---
name: di_sql_skill
description: 当用户要求 Codex 操作 Shopee Data Suite / Data Studio，在指定 Studio 任务文件中编写或追加 Presto SQL、只运行新写的 SQL 片段、检查查询结果并下载 CSV/XLSX 文件时使用。用户通常会提供类似 //Manual Tasks/meiru.wang/temp_query_1_copy 的 Data Studio 文件路径，并说明要写什么功能的 SQL。
---

# Data Suite SQL 运行助手

这个 skill 用来替用户操作 Shopee Data Suite / Data Studio：进入指定的 Studio 任务文件，在原有 SQL 后面追加新的 Presto SQL，只选中新追加的 SQL 运行，并下载查询结果。

## 需要用户提供的信息

用户一般需要说清楚：

- 目标 Studio 文件路径或任务名，例如 `//Manual Tasks/meiru.wang/temp_query_1_copy`。
- 要写什么 SQL：表名、筛选条件、字段、join、limit、查询目标等。
- 下载格式。用户没说时默认下载 `.csv`；如果用户要求 `.xlsx`，再下载 `.xlsx`。

如果用户提到分区条件，必须写进 SQL。map POI 相关表经常必须带 `grass_date` 和 `region`。

## 浏览器选择

优先使用本机 Google Chrome，通过 Computer Use 操作 Shopee Data Suite。原因是登录、下载文件在本机 Chrome 里更可靠。

- 打开或使用 `https://datasuite.shopee.io/studio`。
- 如果需要登录，让用户手动完成登录。
- 如果 Codex 内置浏览器卡住、无法登录或无法下载，切到本机 Chrome。

## 定位文件

1. 打开 Data Studio。
2. 根据用户给的路径在左侧任务树中找到文件；如果文件已经在 tab 里打开，可以直接使用。
3. 编辑前必须确认当前激活的 tab 是用户指定的文件。
4. 不要覆盖用户原来的历史 SQL。

## 写 SQL 的规则

新的 SQL 必须追加在现有代码的最后面。

不要写到文件开头。不要替换原来的 SQL，除非用户明确要求。

如果 SQL 里有下划线、双下划线或其他容易被 GUI 输入吞掉/改掉的字符，优先用剪贴板粘贴。粘贴后必须检查表名、字段名是否完全正确。

例如，不能把：

```sql
FROM mappoi.apppipelineparsemappoipplayerd
WHERE grassdate = '2026-04-23'
```

误写成上面的样子。正确应该保留下划线：

```sql
FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
WHERE grass_date = '2026-04-23'
```

## 运行前必须选中新增 SQL

这是最重要的规则：点击 Run 之前，必须只选中新追加的 SQL 代码块。

绝对不要在没有选中 SQL 的情况下点击 Run，因为 Data Studio 可能会把整个文件里的所有 SQL 都跑一遍。

操作流程：

1. 把光标放到新追加 SQL 附近。
2. 从第一行关键字开始，一直选到最后的分号。
3. 检查选中的文本必须和目标 SQL 完全一致，不能包含前面的历史 SQL。
4. 点击 `Run`。
5. 如果只选中了一部分，必须重新调整选区，不能直接运行。

一个正确的选区示例：

```sql
SELECT *
FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
WHERE grass_date = '2026-04-23'
  AND region = 'SG'
LIMIT 100;
```

## 运行后检查

点击 Run 后：

1. 看 `Running Log`，确认没有语法错误、权限错误、表访问错误。
2. 等待新的结果 tab 出现，例如 `Result [7]`。
3. 确认当前结果 tab 是刚刚这次运行生成的最新结果。
4. 检查 fetched row count 是否符合用户要求，例如 `LIMIT 100` 应该看到 `100 row(s) fetched`。
5. 如果报错，读日志，修改最后追加的 SQL，重新只选中修正后的 SQL，再运行。

不要从旧的 result tab 下载。如果页面上有多个 result tab，只能使用本次最新运行生成的结果 tab。

## 下载结果

1. 在正确的最新结果 tab 里，根据用户要求点击 `.csv` 或 `.xlsx`。
2. 等 Chrome 显示下载完成。
3. 如果可以，用本机命令确认 `/Users/meiru.wang/Downloads` 里最新下载的文件。
4. 最后告诉用户下载文件名和路径。

可以用下面的命令确认下载文件：

```bash
ls -lt /Users/meiru.wang/Downloads | head
```

## 给用户的过程反馈

中途用中文简短反馈：

- 当前打开的是哪个文件。
- 正在把 SQL 追加到末尾。
- 运行前明确说明已经选中新 SQL，只运行这一段。
- 运行后说明 result tab 和行数。
- 下载后说明文件路径。

## 防错检查清单

运行前：

- 当前 tab 是用户指定文件。
- SQL 追加在原有代码后面。
- 表名和字段名完全正确。
- 只选中了新增 SQL。
- 选区包含最后的分号。
- 选区没有包含历史 SQL。

下载前：

- 当前选中的是最新 result tab。
- 行数和查询结果符合用户要求。
- 下载格式符合用户要求。
