# Agent Handoff Orchestrator

## Purpose
把 Hermes 的接入分析能力和 Codex 的浏览器执行能力拆开：Hermes 生成标准任务单，编排脚本做安全校验和状态流转，Codex 只执行通过校验的只读 Data Suite PrestoSQL 任务。

在 Codex 桌面/应用会话中，如果用户直接给出 Hive 表名要求 access onboarding，默认先尝试 Chrome Codex 插件直连用户已登录 Chrome。Handoff 是异步交接和插件实际不可用时的兜底，不是默认入口。

## Scope
当前只覆盖 Data Suite PrestoSQL 的只读检查任务：
- 查看 Hive 表结构
- 抽取少量样例数据
- 检查新数据源是否满足 pipeline 接入标准

不覆盖：
- 写入 Hive、Kafka、HDFS
- 触发生产 workflow
- 自动登录 Data Suite
- 使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite
- Hermes 直接遥控 Codex

## Directory
```text
.agent_handoff/
  requests/
    pending/    # Hermes 写入的新任务
    approved/   # 校验通过，等待 Codex 执行
    rejected/   # 校验失败
    done/       # Codex 执行完成后归档
  results/      # Codex 写回执行结果
  schema/       # request 结构说明

tools/agent_handoff/
  validate_datasuite_request.py
  orchestrator.py
  examples/
```

## Request Contract
Hermes 生成的 request 放到 `.agent_handoff/requests/pending/`，格式参考：

```json
{
  "version": 1,
  "task_type": "datasuite_presto_readonly_check",
  "target_url": "https://datasuite.shopee.io/studio",
  "folder": "Manual Tasks/wei.hehw/hermes/",
  "task_name": "check_new_source_access_20260514",
  "table_name": "map_poi.actual_table_name",
  "region": "SG",
  "grass_date": "2026-05-13",
  "sample_limit": 10,
  "allow_execute": true,
  "result_path": ".agent_handoff/results/check_new_source_access_20260514_result.md",
  "queries": [
    {
      "name": "describe_table",
      "sql": "DESCRIBE map_poi.actual_table_name;"
    },
    {
      "name": "sample_rows",
      "sql": "SELECT * FROM map_poi.actual_table_name WHERE region = 'SG' AND grass_date = '2026-05-13' LIMIT 10;"
    }
  ]
}
```

## Safety Checks
`validate_datasuite_request.py` 会拒绝以下情况：
- 任务类型不是 `datasuite_presto_readonly_check`
- 目标目录不是 `Manual Tasks/wei.hehw/hermes/`
- SQL 不是 `DESCRIBE` 或 `SELECT`
- SQL 包含 `INSERT/CREATE/DROP/ALTER/DELETE/OVERWRITE/TRUNCATE/MERGE/UPDATE` 等写操作关键词
- `SELECT` 没有 `LIMIT`
- `SELECT` 没有 `grass_date` 分区条件
- request 给了 `region` 但 SQL 没带 `region`

## Commands
初始化目录：

```bash
python3 tools/agent_handoff/orchestrator.py init
```

校验单个 request：

```bash
python3 tools/agent_handoff/validate_datasuite_request.py .agent_handoff/requests/pending/check_new_source_access_20260514.json
```

扫描 pending，自动流转到 approved/rejected：

```bash
python3 tools/agent_handoff/orchestrator.py scan
```

生成下一条 approved request 的 Codex 执行提示：

```bash
python3 tools/agent_handoff/orchestrator.py next --prompt
```

Codex 完成执行后归档：

```bash
python3 tools/agent_handoff/orchestrator.py complete check_new_source_access_20260514 --result .agent_handoff/results/check_new_source_access_20260514_result.md
```

## Hermes Prompt
给 Hermes 的固定说法：

```text
你不要直接操作 Data Suite。

请生成一个 Data Suite PrestoSQL 只读检查 request JSON，写入：
.agent_handoff/requests/pending/<task_name>.json

要求：
- task_type=datasuite_presto_readonly_check
- target_url=https://datasuite.shopee.io/studio
- folder=Manual Tasks/wei.hehw/hermes/
- 只允许 DESCRIBE 和 SELECT ... LIMIT
- SELECT 必须带 grass_date 分区；有 region 时必须带 region
- 禁止 INSERT/CREATE/DROP/ALTER/DELETE/OVERWRITE/TRUNCATE/MERGE/UPDATE
- 结果由 Codex 写回 .agent_handoff/results/<task_name>_result.md
```

## Codex Prompt
给 Codex 的固定说法：

```text
请读取最新 approved handoff request。
先运行安全校验。
如果当前是 Codex 桌面/应用会话，先尝试 Chrome Codex 插件控制用户当前已登录 Chrome；不要因为 approved request 已存在就跳过插件尝试。
如果没有现成的 Chrome 工具但 `mcp__node_repl__js` 可用，先通过 `/Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs` bootstrap 插件客户端，再判断是否可用。
只有 Chrome Codex 插件明确可用、且能控制用户当前已登录 Chrome 时，才在 Data Suite 创建 PrestoSQL manual task。
禁止使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite、登录、创建任务或执行 SQL。
允许执行只读 DESCRIBE/SELECT LIMIT。
如果 Chrome Codex 插件不可用，请停止并让用户执行同一组 approved SQL 后提供结果。
不要执行任何写操作，不要改代码，不要触发生产任务。
执行后把结果写入 request 指定的 result_path。
```

## Related Code
- `tools/agent_handoff/validate_datasuite_request.py`
- `tools/agent_handoff/orchestrator.py`

## Related Config
- `.agent_handoff/schema/datasuite_presto_readonly_check.schema.json`
