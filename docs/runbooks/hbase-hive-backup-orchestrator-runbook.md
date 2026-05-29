# HBase-Hive 备份编排器运行手册

## Purpose

说明如何使用 `hbase_hive_backup_orchestrator.py` 自动执行单个国家的全备份链路。

操作对象是 Data Hub 的 HBase->Hive 同步任务、Data Studio/Scheduler 的解析任务、以及 id-mapping / search 表派生任务。

## 备份流程总览

备份链路分 6 个阶段，严格顺序执行，前一阶段全部成功后才进入下一阶段。

```
阶段 1: Unfreeze hbase_sync          阶段 2: Trigger hbase_sync
┌─────────────────────────┐          ┌─────────────────────────┐
│ 7 个 Data Hub 任务       │          │ 7 个 Data Hub 任务       │
│ freeze → unfreeze        │──────>   │ 点击 Trigger 按钮        │
└─────────────────────────┘          └─────────────────────────┘
                                              │
                                              ▼
阶段 3: Wait hbase_sync              阶段 4: Wait base_parse
┌─────────────────────────┐          ┌─────────────────────────┐
│ 轮询检查 7 个任务状态     │          │ 7 个 Scheduler 任务      │
│ 等待全部 Successful      │──────>   │ 依赖自动触发，轮询等待   │
└─────────────────────────┘          └─────────────────────────┘
                                              │
                                              ▼
阶段 5: Wait derived_outputs         阶段 6: Freeze hbase_sync
┌─────────────────────────┐          ┌─────────────────────────┐
│ 2 个 Scheduler 任务      │          │ 7 个 Data Hub 任务       │
│ id_mapping + search      │──────>   │ unfreeze → freeze        │
│ 依赖自动触发，轮询等待   │          │ 恢复冻结状态             │
└─────────────────────────┘          └─────────────────────────┘
```

### 阶段说明

| 阶段 | 操作 | 目标平台 | 触发方式 | 完成条件 |
| --- | --- | --- | --- | --- |
| 1. Unfreeze | 7 个 hbase_sync 任务解冻 | Data Hub | 手动点击 Unfreeze | 全部变为 Unfrozen |
| 2. Trigger | 7 个 hbase_sync 任务触发 | Data Hub | 手动点击 Trigger | 全部进入 Running |
| 3. Wait Sync | 等待 7 个同步任务完成 | Data Hub | 自动执行 | 全部 Successful |
| 4. Wait Parse | 等待 7 个解析任务完成 | Scheduler | 依赖自动触发 | 全部 Successful |
| 5. Wait Derived | 等待 2 个派生任务完成 | Scheduler | 依赖自动触发 | 全部 Successful |
| 6. Freeze | 7 个 hbase_sync 任务冻结 | Data Hub | 手动点击 Freeze | 全部变为 Frozen |

### 任务分组

每条备份链路由 3 组任务构成，固定 `7 + 7 + 2` 结构：

**Group 1: hbase_sync (7 tasks)**
- Data Hub 中 Source Type=HBase、Destination Type=Hive 的批量同步任务
- 负责将 HBase 原始数据同步到 Hive staging 表
- 包含: index 表同步、pp 表同步、5 个关系表同步

**Group 2: base_parse (7 tasks)**
- Data Studio / Scheduler 中的解析任务
- 消费 hbase_sync 的输出，产出 DWD 解析表
- 包含: PP 解析、Index 解析、5 个关系表解析
- 依赖 marker 自动触发，不需要手动操作

**Group 3: derived_outputs (2 tasks)**
- Scheduler 中的派生表生成任务
- 消费 base_parse 的输出，产出最终业务表
- `ods_pp_index_joinetl` → `dwd_pipeline_id_mapping_daily`
- `pipeline_to_search` → `app_pipeline_to_search_daily`
- search 表生成完成标志整条链路结束

## 代码架构

### 文件结构

```
tools/datasuite/
├── hbase_hive_backup_orchestrator.py   # 主编排器（6阶段状态机）
├── browser_automation.py               # Data Hub / Scheduler 自动化操作
├── chrome_codex_integration.py         # Chrome Codex 扩展会话管理
└── hbase_hive_backup_plan.rb           # 只读计划生成工具（Ruby）

metadata/datasuite/
└── hbase_hive_backup_chains.yaml       # 机读链路清单（task 名、URL、marker）

docs/runbooks/
├── hbase-hive-backup-orchestrator-runbook.md  # 本文档
├── hbase-hive-backup-chain-catalog.md         # 链路索引
├── sg-llm-hbase-backup-automation.md          # SG_LLM 专用手册
└── sg-hbase-hive-backup-monitor.md            # SG 监控手册
```

### 数据流

```
hbase_hive_backup_chains.yaml (manifest)
        │
        ▼
hbase_hive_backup_orchestrator.py (orchestrator)
        │
        ├── 读取 chain_id 对应的任务清单
        ├── 初始化 3 组任务列表
        │
        ├── 阶段 1-2, 6 → DataHubAutomator
        │       │
        │       └── ChromeCodexSession
        │               │
        │               └── Chrome Codex Extension
        │                       │
        │                       └── Data Hub 页面操作
        │
        └── 阶段 3-5 → SchedulerAutomator
                │
                └── ChromeCodexSession
                        │
                        └── Chrome Codex Extension
                                │
                                └── Scheduler 页面状态读取
```

### 核心类

**ChromeCodexSession** (`chrome_codex_integration.py`)
- 通过 Codex Node REPL 加载 Chrome Codex 扩展
- 控制用户已登录的 Chrome 会话
- 提供 navigate / click / type / snapshot / evaluate_js 等操作

**DataHubAutomator** (`browser_automation.py`)
- 操作 Data Hub 的 HBase->Hive 同步任务
- `check_task_status()` — 读取执行状态
- `check_task_freeze_status()` — 读取 freeze/unfreeze 状态
- `unfreeze_task()` / `freeze_task()` / `trigger_task()`

**SchedulerAutomator** (`browser_automation.py)
- 读取 Scheduler 的解析和派生任务状态
- `check_task_status()` — 读取实例状态

**BackupOrchestrator** (`hbase_hive_backup_orchestrator.py`)
- 6 阶段状态机
- 从 YAML manifest 加载任务清单
- 协调 DataHubAutomator 和 SchedulerAutomator

## 使用方式

### 前置条件

1. Chrome 已安装 Codex 扩展（参考 `chrome-codex-extension-offline-install.md`）
2. Chrome 中已登录 Data Suite（SSO）
3. manifest 中已存在目标国家的 chain 定义

### 查看执行计划

只读操作，不需要浏览器连接：

```bash
python3 tools/datasuite/hbase_hive_backup_orchestrator.py \
    --chain-id sg_llm_hbase_sync \
    --plan-only
```

输出包含：链路信息、6 个执行步骤、所有任务名/URL/marker。

### 检查前提条件

验证 manifest 中的任务数量和 URL 完整性：

```bash
python3 tools/datasuite/hbase_hive_backup_orchestrator.py \
    --chain-id sg_llm_hbase_sync \
    --dry-run
```

### 执行备份

在 Codex session 中运行，需要 Chrome Codex 扩展已连接：

```bash
python3 tools/datasuite/hbase_hive_backup_orchestrator.py \
    --chain-id sg_llm_hbase_sync \
    --run-date 2026-05-22
```

### 参数说明

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--chain-id` | 必填 | 链路 ID，如 `sg_llm_hbase_sync`、`sg_full_backup` |
| `--run-date` | 昨天 | 运行日期 YYYY-MM-DD，grass_date = run_date - 1 |
| `--plan-only` | false | 只显示执行计划，不执行 |
| `--dry-run` | false | 检查前提条件，不执行浏览器操作 |
| `--timeout` | 7200 | 每个阶段的超时秒数 |
| `--check-interval` | 60 | 状态轮询间隔秒数 |

### 执行输出

成功时的最终报告格式：

```
============================================================
BACKUP COMPLETED SUCCESSFULLY
Chain: sg_llm_hbase_sync
Region: SG_LLM
Run Date: 2026-05-22 / grass_date=2026-05-21
Phase: completed

hbase_sync: 7/7 successful
base_parse: 7/7 successful
derived_outputs: 2/2 successful

Final tables:
  - map_poi.dwd_pipeline_id_mapping_daily: ready
  - map_poi.app_pipeline_to_search_daily: ready
============================================================
```

## 扩展新国家

### 步骤

1. **收集任务清单** — 在 Data Hub 和 Scheduler 中找到目标国家的全部任务
   - 7 个 hbase_sync 任务（Data Hub, HBase→Hive）
   - 7 个 base_parse 任务（Scheduler, 解析表）
   - 2 个 derived_outputs 任务（Scheduler, id_mapping + search）

2. **更新 manifest** — 在 `hbase_hive_backup_chains.yaml` 中添加 chain 定义

   参考格式（以 SG_LLM 为模板）：

   ```yaml
   - chain_id: <region_lowercase>_full_backup
     region: <REGION_UPPERCASE>
     display_name: "<REGION> full HBase-Hive backup chain"
     enabled: true
     chain_type: full_backup

     task_groups:
       - group_id: hbase_sync
         tasks:
           - task_id: "<datahub_task_id>"
             task_name: <task_name>
             task_url: https://datasuite.shopee.io/datahub/...
             output_markers:
               - map_poi.<marker>
             outputs:
               hive_tables:
                 - map_poi.<table>
             task_role: hbase_sync
           # ... 共 7 个

       - group_id: base_parse
         tasks:
           - task_name: <task_name>
             scheduler_path: //Workflows/...
             scheduler_code: map_poi.studio_<code>
             input_markers: [...]
             output_markers: [...]
             task_role: base_parse
           # ... 共 7 个

       - group_id: derived_outputs
         tasks:
           - task_name: <id_mapping_task>
             task_role: id_mapping
           - task_name: <search_task>
             task_role: search_output
             terminal_output: true
           # 共 2 个

     chain_outputs:
       required_markers:
         - map_poi.dwd_pipeline_id_mapping_daily.region=<REGION>
         - map_poi.app_pipeline_to_search_daily.region=<REGION>
       required_tables:
         - map_poi.dwd_pipeline_id_mapping_daily
         - map_poi.app_pipeline_to_search_daily
   ```

3. **更新 reference** — 如需人读表格，同步更新 `docs/runbooks/references/*backup-tasks.md`

4. **验证** — 运行 dry-run 确认任务结构正确

   ```bash
   python3 tools/datasuite/hbase_hive_backup_orchestrator.py \
       --chain-id <region>_full_backup --dry-run
   ```

### 已支持的链路

| chain_id | region | 状态 |
| --- | --- | --- |
| `sg_full_backup` | SG | ready |
| `sg_llm_hbase_sync` | SG_LLM | ready |

### 待扩展

- BR、ID、MY、PH、TH、TW、VN

## 安全约束

### 需要明确授权的操作

以下操作是线上生产操作，必须在当前对话中获得用户明确授权后才能执行：

- Data Hub 的 **Freeze / Unfreeze** 按钮点击
- Data Hub 的 **Trigger / Run** 按钮点击
- Scheduler 的 **Rerun / Backfill** 操作

### 可直接执行的只读操作

- 查看任务状态（Successful / Running / Failed）
- 查看 freeze/unfreeze 状态
- 读取 Scheduler 实例日志
- 生成执行计划（--plan-only）

### 中断条件

遇到以下情况立即停止并通知用户：

- SSO 登录页面
- MFA / OTP 验证
- CAPTCHA
- 密码输入
- 页面超时无法加载

## 故障排查

### hbase_sync 任务 unfreeze 失败

**现象**: 阶段 1 中某个任务 unfreeze 后状态未变化

**排查**:
1. 手动打开 Data Hub 任务页面
2. 检查任务是否有 freeze/unfreeze 按钮
3. 检查当前用户是否有操作权限
4. 查看是否有其他人在操作同一任务

### hbase_sync 任务执行失败

**现象**: 阶段 3 等待时某个任务状态为 Failed

**排查**:
1. 打开 Data Hub 任务实例详情
2. 查看执行日志和错误信息
3. 常见原因: HBase 连接超时、HDFS 空间不足、权限问题
4. 修复后可单独重新 trigger 失败的任务

### base_parse 任务未自动触发

**现象**: 阶段 4 长时间等待，base_parse 任务始终未启动

**排查**:
1. 确认 hbase_sync 的 output marker 已创建
2. 检查 Scheduler 中 base_parse 任务的 input marker 依赖
3. 可能原因: marker 名称不匹配、Scheduler 任务被 freeze
4. 参考 `sg-hbase-hive-backup-monitor.md` 中的 marker 链路

### derived_outputs 任务未自动触发

**现象**: 阶段 5 长时间等待

**排查**:
1. 确认所有 base_parse 的 output marker 已创建
2. 检查 `ods_pp_index_joinetl` 的 3 个 input marker:
   - `app_pipeline_parse_map_poi__pp_layer_d.region=<region>`
   - `dwd_pipeline_ods2pp_<region>_relationship_daily`
   - `dwd_pipeline_pp2index_<region>_relationship_daily`
3. 检查 `pipeline_to_search` 的 input marker:
   - `app_pipeline_parse_map_poi__index_d.region=<region>`

### freeze 失败（阶段 6）

**现象**: 备份完成后 freeze 操作未生效

**影响**: 低 — hbase_sync 任务会继续按调度周期自动执行
**处理**: 手动在 Data Hub 中 freeze 对应任务

## 相关文档

- [链路索引](hbase-hive-backup-chain-catalog.md) — 指向 manifest 和各链路 reference
- [SG_LLM 手册](sg-llm-hbase-backup-automation.md) — SG_LLM 专用说明
- [SG 监控](sg-hbase-hive-backup-monitor.md) — SG 链路监控方法
- [Data Studio 工作流](datasuite-studio-workflow.md) — Scheduler 导航和日志查看
- [Chrome Codex 安装](chrome-codex-extension-offline-install.md) — 离线安装扩展
