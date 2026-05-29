---
name: datasuite-sg-distribution-monitor
description: 当 Codex 需要执行、监控、验数或解释 Shopee Data Suite/DataHub/Data Studio 的 map_poi SG 全量 HBase-Hive 备份链路（sg_full_backup）时使用，包括检查下游 Scheduler 任务是否 frozen、对 7 个 HBase Sync DataHub 任务 Unfreeze/Trigger、监控 base_parse 和 derived_outputs、验证生成 Hive 表和分发备份表是否有数据、验数后 Freeze 回 DataHub 任务并输出生产备份报告。
---

# DataSuite SG 全量备份链路

## 适用范围

当用户要求操作 `map_poi` 的 SG 数据分发备份、SG HBase-Hive backup、`sg_full_backup`、`pipeline_to_search_sg`，或提到本文件中的 DataHub task id 时，使用这份文档。

本流程覆盖完整生产链路：

1. 检查下游 Scheduler 任务是否可调度。
2. 对 7 个 DataHub HBase Sync 任务必要时解冻并触发。
3. 监控 HBase Sync、base_parse、derived_outputs 直到成功。
4. 验证生成 Hive 表和最终分发备份表是否有数据。
5. 验数通过后，把 7 个 DataHub HBase Sync 任务 Freeze 回去。
6. 输出任务状态、实例信息、验数结果和阻塞点。

## 安全规则

- 使用当前已登录的 Chrome/Codex 浏览器会话操作生产 UI，不使用 headless browser。
- 如果遇到登录页、密码页、OTP、MFA 或 CAPTCHA，立即停止并报告需要用户接手。
- 每次点击 `Unfreeze`、`Trigger`、`Freeze` 前，都必须确认 exact task name；DataHub 行操作还必须确认 exact task id。
- 如果页面底部批量 `Batch Operations` 不展开或不明确，逐行使用 `More -> Unfreeze`、`More -> Trigger`、`More -> Freeze`。
- 除非用户明确要求，不要编辑、保存、提交、上传、删除、重跑无关实例或修改生产代码。
- **必须先验数，再 Freeze 回 7 个 DataHub HBase Sync 任务。** Freeze 是验数后的收尾动作。

## 常用入口

- DataHub HBase Sync 列表：`https://datasuite.shopee.io/datahub/normal/ingestion?keywords=_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi`
- Data Studio：`https://datasuite.shopee.io/studio?project_code=map_poi`
- Scheduler 直达格式：`https://datasuite.shopee.io/scheduler/task/<task_code>/matrix?project_code=map_poi`

## 日期约定

如果用户没有指定日期，使用当前本地日期作为 run date。Scheduler 实例通常符合：

- 实例后缀：`<run_date_yyyyMMdd>_DAY_1`
- Business time：`<run_date> 00:00:00`
- 参数 `today`：`<run_date>`
- 参数 `grass_date`：前一天
- Region：`SG`

验数前必须从实际 Scheduler 实例参数里确认 `grass_date`。

## 链路清单

### HBase Sync / DataHub

`sg_full_backup` 只允许操作下面 7 个 DataHub 任务：

| Task ID | Task name |
|---:|---|
| 371960 | `ods_pipeline_index2index_relationship_daily_sg` |
| 371958 | `ods_pipeline_index2pps_relationship_daily_sg` |
| 371957 | `ods_pipeline_pp2reverseindexids_relationship_daily_sg` |
| 371952 | `ods_pipeline_pp2index_relationship_daily_sg` |
| 371937 | `dwd_map_poi__pp_layer_d_sg` |
| 371936 | `app_map_poi__index_d_sg` |
| 371932 | `tmp_pipeline_ods2pp_relationship_daily_sg` |

### Base Parse / Scheduler

下面 7 个 Scheduler 任务必须处于可调度状态，并最终 `Successful`：

| Task | Scheduler code |
|---|---|
| `hbase2hive_ods2pp_etl_sg` | `map_poi.studio_9864284` |
| `index2index_table_etl_sg` | `map_poi.studio_9864285` |
| `index2pps_table_etl_sg` | `map_poi.studio_9864286` |
| `pp2index_table_etl_sg` | `map_poi.studio_9864287` |
| `pp2reverseindexids_table_etl_sg` | `map_poi.studio_9864288` |
| `parse_index_hbase2hive_sg` | `map_poi.studio_9866716` |
| `parse_pp_hbase2hive_sg` | `map_poi.studio_9866715` |

### Derived Outputs / Scheduler

下面 2 个 Scheduler 任务必须处于可调度状态，并最终 `Successful`：

| Task | Scheduler code | 关键产出 |
|---|---|---|
| `ods_pp_index_joinetl_sg` | `map_poi.studio_9866778` | `map_poi.dwd_pipeline_id_mapping_daily.region=SG` |
| `pipeline_to_search_sg` | `map_poi.studio_9866779` | `map_poi.app_pipeline_to_search_daily.region=SG` |

只有 `pipeline_to_search_sg` / `map_poi.app_pipeline_to_search_daily` 成功且验数通过，才算备份完成。

## 操作流程

### 1. 检查 Scheduler 是否 Frozen

对 7 个 base_parse 和 2 个 derived_outputs 任务逐个检查：

1. 在 Data Studio 中按 exact task name 找到任务，或用 Scheduler code 直达 Scheduler 页面。
2. 进入 Scheduler `Prod`。
3. 打开 task-level operation 菜单。
4. 如果菜单显示 `Freeze`，说明任务已经 unfreezed / 可调度，记录即可，不点击。
5. 如果菜单显示 `Unfreeze`，说明任务当前 frozen；确认 exact task name 后点击 `Unfreeze`，确认弹窗，并验证菜单变为 `Freeze`。

### 2. 解冻并触发 DataHub HBase Sync

在 DataHub 页面只操作上面列出的 7 个 task id。

对每一行：

1. 确认 exact task id 和 exact task name。
2. 如果 `Trigger` 不可点或任务 frozen，使用 `More -> Unfreeze`，确认弹窗，并验证任务可触发。
3. 点击 `Trigger`，在确认弹窗中再次确认 task name，记录初始运行状态。

### 3. 监控链路

按这个顺序监控：

1. DataHub HBase Sync：7 个任务全部 `Successful`。
2. Base Parse Scheduler：7 个目标实例全部 `Successful`。
3. Derived Outputs Scheduler：2 个目标实例全部 `Successful`。

记录每个 Scheduler 任务：

- Task name 和 task code。
- Instance ID，通常是 `<task_code>_<run_date_yyyyMMdd>_DAY_1`。
- Status。
- Business time。
- 参数，尤其是 `today`、`grass_date`、`region`。
- Start time、end time、duration。
- 可见的 output marker 或 output path。
- 如果不是 `Successful`，记录日志中的关键错误行。

如果任务是 `Waiting`，检查上游 marker 或依赖关系。如果任务是 `Failed`、`Timeout` 或实例缺失，停止成功路径并报告阻塞点。

### 4. Freeze 回收前验数

所有 Scheduler 任务 `Successful` 后，先在 Data Studio 里运行只读 Presto 存在性检查，再 Freeze 回 DataHub 任务。

可以使用用户现有的临时 SQL task，例如 `temp_query_1_copy`。只追加并选中新写的 SQL 片段后点击 `Run`，不要保存或提交生产代码。优先使用 `LIMIT 1` 存在性检查，不做全表 `COUNT(*)` 扫描。

至少检查：

- 最终分发备份表：`map_poi.app_pipeline_to_search_daily`
- 最终生成 mapping 表：`map_poi.dwd_pipeline_id_mapping_daily`
- 解析基础输出：`map_poi.app_pipeline_parse_map_poi__index_d`、`map_poi.app_pipeline_parse_map_poi__pp_layer_d`
- 5 张 `dwd_pipeline_*_sg_relationship_daily` 关系表

使用实际 Scheduler 参数里的 `grass_date` 和 `region`。SG 后缀关系表通常按 `grass_date` 过滤；共享 region 分区表按 `grass_date` 和 `region='SG'` 过滤。

```sql
SELECT *
FROM (
    SELECT 'dwd_pipeline_ods2pp_sg_relationship_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.dwd_pipeline_ods2pp_sg_relationship_daily
        WHERE grass_date = '<GRASS_DATE>'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'dwd_pipeline_index2index_sg_relationship_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.dwd_pipeline_index2index_sg_relationship_daily
        WHERE grass_date = '<GRASS_DATE>'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'dwd_pipeline_index2pps_sg_relationship_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.dwd_pipeline_index2pps_sg_relationship_daily
        WHERE grass_date = '<GRASS_DATE>'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'dwd_pipeline_pp2index_sg_relationship_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.dwd_pipeline_pp2index_sg_relationship_daily
        WHERE grass_date = '<GRASS_DATE>'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'dwd_pipeline_pp2reverseindexids_sg_relationship_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.dwd_pipeline_pp2reverseindexids_sg_relationship_daily
        WHERE grass_date = '<GRASS_DATE>'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'app_pipeline_parse_map_poi__index_d' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.app_pipeline_parse_map_poi__index_d
        WHERE grass_date = '<GRASS_DATE>' AND region = 'SG'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'app_pipeline_parse_map_poi__pp_layer_d' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
        WHERE grass_date = '<GRASS_DATE>' AND region = 'SG'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'dwd_pipeline_id_mapping_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.dwd_pipeline_id_mapping_daily
        WHERE grass_date = '<GRASS_DATE>' AND region = 'SG'
        LIMIT 1
    ) t
    UNION ALL
    SELECT 'app_pipeline_to_search_daily' AS table_name, COUNT(*) AS sample_rows
    FROM (
        SELECT 1
        FROM map_poi.app_pipeline_to_search_daily
        WHERE grass_date = '<GRASS_DATE>' AND region = 'SG'
        LIMIT 1
    ) t
) x
ORDER BY table_name;
```

结果解释：

- `sample_rows = 1`：该分区至少有一行数据。
- `sample_rows = 0`：该分区存在性检查未返回数据。
- 这个 SQL 不是全量计数，不能把 `sample_rows` 当作真实行数。

如果任何最终输出表返回 0 行，把备份报告为 blocked，并在 Freeze 回去前排查上游输入。如果只有中间关系表返回 0 行，但最终表有数据，把它作为 caveat 明确说明，并在可行时做 source/dependency 定位。

### 5. Freeze 回 DataHub HBase Sync

只有验数完成后才做这一步：

1. 回到 DataHub 列表。
2. 对 7 个 HBase Sync 行逐个确认 exact task id 和 exact task name。
3. 使用 `More -> Freeze`，确认弹窗，并验证 `Trigger` 变为不可点或菜单显示 `Unfreeze`。
4. 记录 7 个任务的 freeze-back 状态。

## 最终报告

默认用中文报告，包含：

- `hbase_sync`：`x/7`，包含 DataHub 最终状态和可见的 last execution time。
- `base_parse`：`x/7`，包含 Scheduler instance id 和状态。
- `derived_outputs`：`x/2`，必须明确包含 `pipeline_to_search_sg`。
- 验数表格：说明 `grass_date`、`region` 和每张表是否有数据。
- 7 个 HBase Sync 是否已经 Freeze 回去。
- 任何阻塞或 caveat，例如最终表 0 行、任务失败、实例缺失、登录/MFA 中断或 UI 状态不明确。
