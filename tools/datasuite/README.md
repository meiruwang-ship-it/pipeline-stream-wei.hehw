# HBase-Hive Backup Automation

自动化执行国家备份流程的工具，实现完整的三阶段备份流程。

## 功能概述

本工具实现了你描述的完整备份流程：

1. **阶段1**: 找到7个hbase同步任务，从freeze改为unfreeze，点击trigger执行
2. **阶段2**: 等待7个解析任务自动触发并完成
3. **阶段3**: 等待id-mapping和search表生成任务自动触发并完成
4. **阶段4**: search表完成后，将7个hbase同步任务状态改回freeze

## 文件结构

```
tools/datasuite/
├── hbase_hive_backup_orchestrator.py  # 主编排器
├── datahub_automation.py              # Data Hub浏览器自动化
├── hbase_hive_backup_plan.rb          # 现有计划生成器
└── README.md                          # 本文档
```

## 快速开始

### 1. 查看执行计划

```bash
# 查看SG_LLM的备份计划
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --plan-only
```

### 2. 检查前提条件（干运行）

```bash
# 干运行模式，只检查不执行
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --dry-run
```

### 3. 执行备份

**重要**: 实际执行会触发线上任务，需要用户明确授权。

```bash
# 执行SG_LLM备份
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync

# 执行SG备份
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_full_backup

# 指定日期执行
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --run-date 2026-05-22
```

## 详细执行流程

### 阶段1: HBase Sync（手动操作）

```
1.1 找到指定国家对应的7个hbase同步hive的任务
1.2 将任务状态从freeze改为unfreeze
1.3 点击trigger执行同步任务
```

### 阶段2: Base Parse（自动触发）

```
2.1 找到指定国家对应的7个解析任务
2.2 检查任务不是freeze状态
2.3 等待阶段1的7个上游任务执行完成后
2.4 根据任务依赖会自动触发这7个解析任务执行
```

### 阶段3: Derived Outputs（自动触发）

```
3.1 找到指定国家对应的id-mapping和search表生成任务
3.2 检查任务不是freeze状态
3.3 等待阶段2的7个解析任务执行完成后
3.4 根据任务依赖会自动触发这2个任务执行
```

### 阶段4: 完成处理

```
4.1 如果search表生成任务执行完成，表示全部数据备份完成
4.2 将指定国家对应的7个hbase同步任务状态改成freeze状态
```

## 技术实现

### 核心组件

1. **BackupOrchestrator**: 主编排器，管理整个备份流程
2. **DataHubAutomator**: Data Hub浏览器自动化器
3. **ChromeCodexController**: Chrome Codex扩展控制器

### 浏览器自动化

使用Chrome Codex扩展进行浏览器自动化，优势包括：
- 复用现有SSO认证，无需额外登录
- 通过用户已登录的Chrome会话操作
- 避免处理复杂的认证流程

### 状态管理

使用状态机管理备份流程：

```
INIT -> HBASE_SYNC_UNFREEZE -> HBASE_SYNC_TRIGGER -> HBASE_SYNC_RUNNING 
-> BASE_PARSE_WAIT -> DERIVED_OUTPUTS_WAIT -> HBASE_SYNC_FREEZE -> COMPLETED
```

## 配置说明

### 链路配置

备份链路定义在 `metadata/datasuite/hbase_hive_backup_chains.yaml` 中，包含：
- 任务信息（名称、URL、角色）
- 任务依赖关系
- 输出表和标记

### 支持的国家

当前已配置的备份链路：
- `sg_llm_hbase_sync`: SG_LLM备份链路
- `sg_full_backup`: SG备份链路

未来可扩展支持：BR、ID、MY、PH、TH、TW、VN

## 安全考虑

### 执行授权

- 每次实际触发任务都需要用户明确授权
- 工具会提示用户确认每个关键操作
- 支持干运行模式，只生成计划不执行

### 错误处理

- 任务失败时自动停止执行
- 提供详细的错误信息和状态报告
- 支持手动干预和恢复

### 认证安全

- 使用Chrome Codex扩展复用现有SSO认证
- 不存储或处理用户凭据
- 通过用户已登录的浏览器会话操作

## 使用示例

### 完整执行流程

```bash
# 1. 查看计划
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --plan-only

# 2. 检查前提条件
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --dry-run

# 3. 执行备份（需要用户确认）
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync
```

### 输出示例

```
============================================================
HBase-Hive Backup Execution Plan
============================================================
Chain ID: sg_llm_hbase_sync
Region: SG_LLM
Run Date: 2026-05-21
Grass Date: 2026-05-20

Execution Steps:
----------------------------------------
1. Unfreeze and trigger hbase_sync tasks (7 tasks)
2. Wait for all hbase_sync tasks to complete
3. Wait for base_parse tasks to auto-trigger and complete (7 tasks)
4. Wait for derived_outputs tasks to auto-trigger and complete (2 tasks)
5. Freeze hbase_sync tasks after completion

Task Details:
----------------------------------------

[HBase Sync Tasks - 7 tasks]
  1. ods_pipeline_index2index_relationship_daily
     Task ID: 139062
     URL: https://datasuite.shopee.io/datahub/...
  ...

[Base Parse Tasks - 7 tasks]
  1. hbase2hive_ods2pp_etl
     Scheduler: map_poi.studio_9864284
  ...

[Derived Outputs Tasks - 2 tasks]
  1. ods_pp_index_joinetl
     Scheduler: map_poi.studio_9866778
  ...

Starting backup execution...
============================================================

[Phase 1/5] HBase Sync - Unfreeze and Trigger
  Unfreezing 7 hbase_sync tasks...
    1. Unfreezing ods_pipeline_index2index_relationship_daily
    ...
  Triggering 7 hbase_sync tasks...
    1. Triggering ods_pipeline_index2index_relationship_daily
    ...

[Phase 2/5] Waiting for HBase Sync completion
  Waiting for hbase_sync completion (timeout: 3600s)...
  All hbase_sync tasks completed successfully

[Phase 3/5] Waiting for Base Parse completion
  Base parse tasks will auto-trigger after hbase_sync completion
  Waiting for base_parse completion (timeout: 3600s)...
  All base_parse tasks completed successfully

[Phase 4/5] Waiting for Derived Outputs completion
  Derived outputs tasks will auto-trigger after base_parse completion
  Waiting for derived_outputs completion (timeout: 3600s)...
  All derived_outputs tasks completed successfully

[Phase 5/5] Freezing HBase Sync tasks
  Freezing 7 hbase_sync tasks...
    1. Freezing ods_pipeline_index2index_relationship_daily
    ...

============================================================
BACKUP COMPLETED SUCCESSFULLY!
Chain: sg_llm_hbase_sync
Date: 2026-05-21
============================================================
```

## 故障排除

### 常见问题

1. **任务找不到**: 检查YAML配置中的任务名称和URL
2. **浏览器自动化失败**: 确保Chrome Codex扩展已正确安装和配置
3. **任务状态检查失败**: 检查网络连接和页面加载状态

### 调试模式

可以使用干运行模式进行调试：
```bash
python3 tools/datasuite/hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --dry-run
```

## 相关文档

- [HBase-Hive备份链路目录](../../docs/runbooks/hbase-hive-backup-chain-catalog.md)
- [HBase-Hive备份编排器手册](../../docs/runbooks/hbase-hive-backup-orchestrator-runbook.md)
- [SG_LLM备份自动化](../../docs/runbooks/sg-llm-hbase-backup-automation.md)
- [YAML配置文件](../../metadata/datasuite/hbase_hive_backup_chains.yaml)
