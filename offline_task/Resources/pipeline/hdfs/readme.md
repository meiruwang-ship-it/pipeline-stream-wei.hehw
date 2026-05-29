# HDFS pipeline 脚本说明

目录 `offline_task/Resources/pipeline/hdfs/` 下包含 4 个与 HDFS 资源管理相关的脚本，主要分成清理脚本与告警脚本。

## 文件职责

- `delete_hdfs.py`
  - 按固定分区路径列表逐个删除 HDFS 目录。
  - 通过 Spark + Hadoop FileSystem 接口执行 `delete` 操作。
  - 主要用于补数或问题回收场景的手工/离线清理。
- `hdfs_alert.py`
  - 读取 `ods_hdfs_quota_alert_daily` 和 `ods_hdfs_memory_alert_daily` 两张表中的阈值配置。
  - 通过 Livy 执行 HDFS 命令获取小文件数与目录占用量。
  - 对以下指标进行日报警并发送到统一群：
    - 小文件数超阈值
    - 空间占比/增长率超阈值
  - 告警信息组装后直接 `send_msg`。
- `hdfs_alert_ram.py`
  - 对 HDFS RAM 使用率做日级联动告警，属于“重版本”逻辑。
  - 先调用 `getUsage()` 查询全局 RAM 使用率。
  - 若 `file_ratio` 或 `space_ratio` 任一达到 95%，直接输出日志后退出，避免继续发日报级细化告警。
  - 全局使用率未触发 95% 时，继续读取 `data_metamart.dws_score_task_storage_score_fact_1d` 与 `data_map.data_map_hive_table_info_tab` 做分库表排行分析。
  - 输出包含以下两类重点指标的 top 列表并触发分桶阈值告警：
    - 小文件数量与增量
    - 表/路径文件量与增量
  - 根据 `technical_pic -> seatalk_id` 做责任人定向通知，缺失时 fallback 到 `@all`。
- `hdfs_alert_ram_hourly.py`
  - 轻量版小时检测，仅监控全局 RAM 使用率。
  - 与 `hdfs_alert_ram.py` 共享 `getUsage()` 逻辑。
  - 当 RAM 使用率超过 95% 触发即时告警并提示立即处理。

## 脚本关系与调用链

- 所有脚本都属于同一类 HDFS 运维场景：资源监控 + 异常发现 + 告警。
- `delete_hdfs.py` 与告警脚本无直接函数耦合，属于独立清理入口。
- `hdfs_alert_ram_hourly.py` 更偏向“实时预警入口”。
- `hdfs_alert.py` 和 `hdfs_alert_ram.py` 更偏向“日报告警入口”。
- `hdfs_alert_ram.py` 在日内告警中加入全局与分层阈值区间逻辑，优先级高于常规每日告警。
- 三个告警脚本（`hdfs_alert.py`、`hdfs_alert_ram.py`、`hdfs_alert_ram_hourly.py`）都通过 `send_msg` 向 Seatalk 发送通知。

## 依赖与运行前置

- 基础执行环境依赖 `SparkSession`（含 HiveContext 可用）。
- `hdfs_alert.py` 依赖 Livy 提供 HDFS shell 命令执行能力。
- 需要可访问 Hive 元数据/指标表：
  - `dev_map_poi.ods_hdfs_quota_alert_daily`
  - `dev_map_poi.ods_hdfs_memory_alert_daily`
  - `data_metamart.dws_score_task_storage_score_fact_1d`
  - `data_map.data_map_hive_table_info_tab`
- 依赖 RAM 指标接口 `getUsage()` 的外部配置与返回数据结构。
- 告警发送依赖 Seatalk Webhook。

## 结论

- 该目录脚本形成了“监控-告警-（可选）清理”的 HDFS 运维闭环。
- 日常应以 `hdfs_alert_ram_hourly.py` 做高频探测，避免全局压力过高。
- 当全局压力可接受时，结合 `hdfs_alert_ram.py` 做细粒度库表归因告警；在特殊场景下配合 `delete_hdfs.py` 进行补偿清理。
