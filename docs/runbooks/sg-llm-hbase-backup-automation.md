# SG_LLM HBase-Hive Backup Automation

## Purpose

说明 Codex 如何基于工程内的 manifest 操作 `SG_LLM` 自动备份链路。

这条链路分三层：

1. `hbase_sync`: 7 个 Data Hub HBase -> Hive 同步任务
2. `base_parse`: 7 个 Data Studio / Scheduler 解析任务
3. `derived_outputs`: 2 个派生表生成任务，分别生成 id-mapping 和分发表/搜索表

机器清单入口：

- [metadata/datasuite/hbase_hive_backup_chains.yaml](/Users/wei.hehw/cursor/pipeline-stream/metadata/datasuite/hbase_hive_backup_chains.yaml)

任务明细参考：

- [sg-llm-hbase-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-llm-hbase-tasks.md)

## Implementation Shape

Codex 自动备份不要直接写死任务名，应始终从 `chain_id=sg_llm_hbase_sync` 读取 manifest。

推荐状态机：

```text
load manifest
  -> build run context: run_date / grass_date
  -> hbase_sync readiness / trigger / monitor
  -> base_parse readiness / trigger / monitor
  -> derived_outputs readiness / trigger / monitor
  -> final completeness report
```

## Local Plan Generation

先生成只读执行清单：

```bash
ruby tools/datasuite/hbase_hive_backup_plan.rb --chain-id sg_llm_hbase_sync --run-date 2026-05-22
```

如果只是日常查看，不传 `--run-date` 时默认使用当天，`grass_date = run_date - 1`。

这个脚本只读取 YAML 并打印任务计划，不触发任何 Data Hub / Scheduler 动作。

## Codex Operating Modes

### 1. Monitor-only

用途：检查今天或指定日期的链路是否完成。

Codex 行为：

- 读取 `sg_llm_hbase_sync`
- 按三层输出任务列表
- 打开已登录 Chrome 中的 Data Hub / Data Studio / Scheduler 页面
- 只查看状态、实例、marker 和日志
- 汇总每层是否 complete

不需要执行触发动作。

### 2. Execute with confirmation

用途：用户明确要求 Codex 触发 SG_LLM 自动备份。

触发顺序固定：

1. 先触发 7 个 `hbase_sync`
2. 等 7 个同步任务全部 `Successful`
3. 再触发 7 个 `base_parse`
4. 等 7 个解析任务全部 `Successful`
5. 再触发 2 个 `derived_outputs`
6. 最后检查 `dwd_pipeline_id_mapping_daily` 和 `app_pipeline_to_search_daily`

安全要求：

- 每一次 Data Hub trigger、Scheduler run/rerun/backfill、save、submit 都是线上动作
- Codex 必须在当前对话中获得明确授权后才能执行
- 如果页面出现 SSO/MFA/CAPTCHA/密码，停止并让用户接管
- 不使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite

## Operating The Orchestrator

For step-by-step instructions on executing a backup, see the operational runbook:

- [hbase-hive-backup-orchestrator-runbook.md](hbase-hive-backup-orchestrator-runbook.md)

Quick reference:

```bash
# Show execution plan (read-only)
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --plan-only

# Dry run (validate prerequisites)
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --dry-run

# Execute backup (requires Chrome Codex extension)
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --run-date 2026-05-22
```

## Task Layers

### hbase_sync

来自 Data Hub，任务 URL 已在 manifest 的 `task_url` 字段维护。

完成标准：

- 7 个任务状态都是 `Successful`
- Source Type = `HBase`
- Destination Type = `Hive`
- Source/Destination IDC Region = `SG`

### base_parse

来自 Data Studio / Scheduler。

Relationship parse:

- `hbase2hive_ods2pp_etl`
- `index2index_table_etl`
- `index2pps_table_etl`
- `pp2index_table_etl`
- `pp2reverseindexids_table_etl`

PP/Index parse:

- `parse_index_hbase2hive`
- `parse_pp_hbase2hive`

完成标准：

- 7 个 Scheduler 实例都是 `Successful`
- input marker 与 manifest 对齐
- output marker 与 manifest 对齐

### derived_outputs

来自 `pipeline_etl` workflow。

- `ods_pp_index_joinetl`: 输出 `map_poi.dwd_pipeline_id_mapping_daily`
- `pipeline_to_search`: 输出 `map_poi.app_pipeline_to_search_daily`

完成标准：

- 两个 Scheduler 实例都是 `Successful`
- final output table / marker ready

## Final Report Template

Codex 完成监控或触发后，按下面格式汇报：

```text
SG_LLM backup status for <run_date> / grass_date=<grass_date>

hbase_sync: 7/7 successful
base_parse: 7/7 successful
derived_outputs: 2/2 successful

Final tables:
- map_poi.dwd_pipeline_id_mapping_daily: ready / not ready
- map_poi.app_pipeline_to_search_daily: ready / not ready

Blockers:
- none
```

## Automation Boundary

真正“无人值守”自动触发生产任务不建议直接由 Codex 常驻执行。更稳的实现是：

1. Scheduler/Data Hub 自身负责定时触发
2. Codex automation 做 monitor-only 守护
3. 发现失败时生成失败任务、日志、marker、建议补跑顺序
4. 人确认后，Codex 再执行单次 rerun 或 backfill
