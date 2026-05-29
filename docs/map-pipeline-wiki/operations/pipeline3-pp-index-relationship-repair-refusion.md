---
title: Pipeline3.0 - pp2index/index2pps 关系异常修复与重融
status: local-runbook
confidence: medium
page_type: runbook
sources:
  - raw/local/pp-index-relationship-repair-refusion-2026-05-26.md
updated: 2026-05-26
---

# Pipeline3.0 - pp2index/index2pps 关系异常修复与重融

# TL;DR

以当前地区的 pp2index 关系表作为正确答案，检查对应地区的 index2pps 关系表是否和 pp2index 反推结果一致。表名中的地区位需要按 `id`、`sg`、`my`、`th`、`br` 等替换，例如 `map_poi.dwd_pipeline_pp2index_${region_lower}_relationship_daily`。修复时先用 pp2index 重建 index2pps Hive 修复分区，再通过 Hive -> HBase 注入线上关系，最后只对异常 index 生成 HDFS 重融名单并发 Kafka 触发重融。

最重要的顺序：

```text
查异常 -> 重建 Hive 修复分区 -> 验数 -> Hive 注入 HBase -> 生成重融 HDFS -> 发 Kafka 重融 -> 回查
```

# 整体思路步骤

## 1. 先明确正确答案

本流程的前提是：当前地区的 pp2index 表是正确答案，表示 `pp_id -> index_id`。

表名按地区参数化：

```text
pp2index_table  = map_poi.dwd_pipeline_pp2index_${region_lower}_relationship_daily
index2pps_table = map_poi.dwd_pipeline_index2pps_${region_lower}_relationship_daily
```

其中 `${region_lower}` 是小写地区码，例如 `id`、`sg`、`my`、`th`、`br`。

当前地区的 index2pps 表是反向关系表，理论上应该等价于：

```text
index_id -> collect_set(pp_id)
```

也就是说，index2pps 应该能由 pp2index 反推出来。

## 2. 查异常不是双向互相怀疑，而是以 pp2index 反查 index2pps

把两张表都展开成统一粒度：

```text
pp_id, index_id, region
```

然后检查：

```text
pp2index 有，但 index2pps 没有 -> index2pps 漏绑
index2pps 有，但 pp2index 没有 -> index2pps 脏绑/多绑
有任意 diff 的 index_id -> 异常 index，需要进入修复和重融名单
```

这一步产出异常明细和异常 index 列表，通常落到 HDFS parquet。

## 3. 离线修复时不要 patch 旧 index2pps，而是重建一个修复分区

修复的核心思路是用 pp2index 重新生成正确的 index2pps：

```text
从 pp2index 读取 pp_id,index_id
按 index_id 聚合 collect_set(pp_id)
写入 index2pps 的修复分区
```

这一步产出的是 Hive 修复分区，还没有影响线上 HBase。

## 4. 验证修复分区无 diff 后，再做 Hive -> HBase 线上注入

修复分区必须再次和 pp2index 反推结果对比，确认：

```text
truth - fixed_index2pps = 0
fixed_index2pps - truth = 0
```

验证通过后，才通过平台 Hive -> HBase 同步任务，把正确关系注入线上 HBase。

## 5. 线上注入修的是关系，重融修的是成品

Hive -> HBase 注入后，线上 `index_id -> pp_ids` 关系变正确了，但已经基于旧关系生成过的 index 成品不会自动重新计算。

所以还需要针对异常 index 生成重融控制数据，并通过 Kafka 发数触发线上重融。

## 6. 重融 HDFS 数据是发数输入，不是关系修复结果

重融 HDFS path 例如：

```text
hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/my-split-refusion-20260507
```

建议存四个字段：

```text
pp_id, index_id, source, region
```

其中：

```text
index_id: 有问题、需要重融的 index
pp_id: 该 index 正确绑定的任意一条 PP，用于触发重融
source: PP 来源，发 Kafka 需要
region: 国家/区域，发 Kafka 需要
```

## 7. 最终顺序

```text
1. PySpark 查 diff，产出异常 index
2. PySpark 用 pp2index 重建 index2pps 修复分区
3. PySpark 验证修复分区 diff = 0
4. 平台 Hive -> HBase 注入线上关系
5. PySpark 生成重融 HDFS parquet
6. PySpark/发数脚本发 Kafka 触发重融
7. 回查 HBase 关系和 index 成品结果
```

# 操作手册

## 适用场景

- `pp_id -> index_id` 和 `index_id -> pp_ids` 双向关系不一致。
- 需要以 pp2index 为 truth，修复 index2pps 的线上关系。
- 修复关系后，需要只对受影响的异常 `index_id` 做线上重融。
- 需要把重融控制数据落到 HDFS parquet，再用现有发数脚本触发 Kafka。

## 不适用场景

- 不能确认 pp2index 是正确答案。
- 异常 index 在 pp2index 中已经没有任何 PP 绑定，需要走删除、refresh_delete 或其他清理链路。
- 需要全量重刷所有 index，而不是只重融异常 index。
- Hive -> HBase 注入任务、HBase 表名或同步方式不明确。

## 前置条件

- 能在 Data Studio 创建/运行 PySpark 任务。
- 能读取当前地区对应的 Hive 表：
  - `map_poi.dwd_pipeline_pp2index_${region_lower}_relationship_daily`
  - `map_poi.dwd_pipeline_index2pps_${region_lower}_relationship_daily`
  - `map_poi.app_pipeline_parse_map_poi__pp_layer_d`
- 能写入 dev HDFS path，例如 `hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/...`。
- 已确认 Hive -> HBase 注入平台任务和目标 HBase 表。
- 已确认发数脚本读取的 parquet 字段至少包含 `pp_id`、`source`、`region`；建议保留 `index_id` 用于审计。
- 不要把 Kafka 密码、RAM 密码、token 写入本 wiki、代码 diff 或日志。

## 输入参数

建议每个 PySpark 任务都使用显式参数：

```text
--biz_date 2026-05-07
--fix_biz_date 2026-05-07-fix
--region MY
--region_lower my
--pp2index_table map_poi.dwd_pipeline_pp2index_my_relationship_daily
--index2pps_table map_poi.dwd_pipeline_index2pps_my_relationship_daily
--diff_detail_path hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/pp-index-diff-detail-20260507
--abnormal_index_path hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/pp-index-abnormal-index-20260507
--refusion_path hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/my-split-refusion-20260507
```

字段含义：

- `biz_date`: 原始待检查分区日期。
- `fix_biz_date`: 修复后的 index2pps Hive 新分区日期或版本标识。
- `region`: 国家/区域。
- `region_lower`: 用于拼表名的小写国家/区域，例如 `id`、`sg`、`my`、`th`、`br`。
- `pp2index_table`: 当前地区 pp2index 表；如果命名不符合模板，必须显式传入。
- `index2pps_table`: 当前地区 index2pps 表；如果命名不符合模板，必须显式传入。
- `diff_detail_path`: 明细 diff HDFS 输出。
- `abnormal_index_path`: 异常 index HDFS 输出。
- `refusion_path`: 发数脚本读取的重融控制数据 HDFS 输出。

## 操作步骤

### Step 1. PySpark 查异常

目标：以 pp2index 为 truth，找出现有 index2pps 的漏绑和脏绑。

产出：

- diff 明细：`pp_id, index_id, region, reason`
- 异常 index：`index_id, region, diff_cnt`

操作口径：

1. 在 PySpark 任务参数中确定 `biz_date`、`region`、`region_lower`、`pp2index_table`、`index2pps_table`、`diff_detail_path`、`abnormal_index_path`。
2. 从 pp2index 表读取 truth 粒度：`pp_id,index_id,region`。
3. 从 index2pps 表读取 current 粒度：将 `pp_ids` 展开成 `pp_id,index_id,region`。
4. 用 truth left anti current 找漏绑，reason 记为 `MISSING_IN_INDEX2PPS`。
5. 用 current left anti truth 找脏绑/多绑，reason 记为 `EXTRA_IN_INDEX2PPS`。
6. 合并两类 diff，写入 `diff_detail_path`。
7. 按 `index_id,region` 聚合 diff，写入 `abnormal_index_path`。
8. 打印并记录 diff 明细量级、异常 index 量级、前 20 条样例。

如果 `pp_ids` 不是 array，而是逗号分隔 string，需要在实现时先拆分再展开。

如果某个地区专表没有 `region` 字段，SQL 里可以用 `'{region}' AS region` 补常量，并删除 `WHERE region = '{region}'` 条件。

### Step 2. PySpark 重建 index2pps 修复分区

目标：不要在旧 index2pps 上打补丁，而是用 pp2index 重新反推一份正确的 index2pps 分区。

执行前必须先确认目标表 schema，包括：

- 非分区字段列表和字段顺序。
- 分区字段，通常包含 `grass_date`，是否还包含 `region` 需要以真实表为准。
- `pp_ids` 的字段类型，是 array、string 还是其他结构。

操作口径：

1. 读取当前地区 pp2index 表的 `biz_date` 分区。
2. 按 `index_id` 聚合正确 PP 集合，生成新的 `index_id -> pp_ids`。
3. 按 index2pps 原表 schema 补齐其他必要字段。
4. 写入 index2pps 的修复分区 `fix_biz_date`，不要直接覆盖原始线上使用分区。
5. 记录修复分区行数、index 数、PP 绑定总量。

注意：这一步的关键不是补丁式修旧表，而是用 pp2index 重新反推一份正确分区。

### Step 3. PySpark 验证修复分区

目标：用 Step 1 同样的 diff 逻辑验证修复分区，期望 diff 为 0。

把 Step 1 的 current 数据源从原始 index2pps 分区换成修复分区，然后重复同样的 diff 检查。

必须确认：

```text
truth - current_fixed = 0
current_fixed - truth = 0
```

如果不为 0，不进入 Hive -> HBase 注入。

### Step 4. 平台 Hive -> HBase 注入线上

目标：把修好的 Hive 分区写入线上 HBase，使线上关系 `index_id -> pp_ids` 变正确。

平台配置重点：

```text
Source Hive table:
${index2pps_table}

Source partition:
grass_date = ${fix_biz_date}
region = ${region}

Target:
线上 index2pps 对应 HBase 表
```

执行建议：

1. 先在 dev/test 环境注入。
2. 抽样查异常 `index_id`，确认 HBase 中的 `pp_ids` 已和 pp2index 反推结果一致。
3. 再执行 prod 注入。
4. 记录执行时间、任务实例、输入分区、目标 HBase 表和抽样结果。

注意：这一步修的是线上关系输入，不会自动刷新已经生成过的 index 成品结果。

### Step 5. PySpark 生成重融 HDFS 数据

目标：只对异常 index 生成发数脚本输入。

最终 HDFS path：

```text
hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/my-split-refusion-20260507
```

最终字段：

```text
pp_id, index_id, source, region
```

操作口径：

1. 读取 `abnormal_index_path`，获取需要重融的 `index_id,region`。
2. 回连 pp2index truth，找到每个异常 index 正确绑定的 PP 集合。
3. 每个 `index_id,region` 选择任意一条可用 `pp_id` 作为触发入口。
4. 回连 PP layer，补出该 `pp_id` 对应的 `source`。
5. 输出字段固定为 `pp_id,index_id,source,region`。
6. 写入 `refusion_path`，供发数脚本读取。
7. 记录 refusion 总行数、distinct index 数、source 为空的行数、样例数据。

如果 `source null cnt > 0`，不要发 Kafka，先补齐 source。

如果异常 index 无法 join 到 truth，说明它可能是 index2pps 残留脏关系而 pp2index 中已无 PP 绑定；这类 case 不能简单取任意 PP 触发重融，需要单独确认清理/删除链路。

### Step 6. PySpark 发 Kafka 触发重融

目标：让异常 index 基于注入后的正确关系重新生成成品。

发数脚本读取 Step 5 的 HDFS path。执行时需要确认脚本输入 parquet 包含 `pp_id,index_id,source,region`，且 `source` 为空的行数为 0。

发送顺序：

1. 先 `--execute_env test`，确认 Kafka、总控、trace 和下游链路正常。
2. 再 `--execute_env prod`。
3. 记录发数脚本版本、batch size、发送量级、index 量级和执行日志。

脚本发 Kafka 时通常实际消费 `pp_id`、`source`、`region`；`index_id` 用于圈定异常 index、去重和审计。

### Step 7. 回查验证

关系验证：

- 抽样异常 `index_id` 查 HBase，确认线上 `index_id -> pp_ids` 正确。
- 对修复分区重复 Step 1 diff，确认 diff 为 0。

重融验证：

- 查发数任务日志和 trace，确认 Kafka 消息被消费。
- 抽样异常 index 的成品结果，确认已基于正确 PP 集合重新生成。
- 统计异常 index 的处理成功量、失败量、待处理量。

## 验证步骤

必须至少完成以下检查：

```text
1. diff_detail.count() 与 abnormal_index.count() 已记录。
2. 修复分区 diff = 0。
3. Hive -> HBase 注入任务成功。
4. HBase 抽样 index_id -> pp_ids 正确。
5. refusion_path 中 source null cnt = 0。
6. refusion_path 中 index cnt 等于预期异常 index 数。
7. Kafka test 环境发数成功后再发 prod。
8. prod 发数后抽样成品重融结果正确。
```

## 回滚 / 补救方案

- 如果 Step 1 查异常结果不符合预期：停止后续步骤，保留 diff HDFS path 供排查。
- 如果 Step 2 写错修复分区：不要注入 HBase，重新生成正确修复分区。
- 如果 Step 3 验证不为 0：不要注入 HBase。
- 如果 Hive -> HBase 注入错误：立即停止 Kafka 重融，按 HBase/Hive 同步任务的回滚或重灌流程恢复上一版本。
- 如果 Kafka 发数错误：停止发数任务，按 trace / 日志定位已发送范围，必要时重新生成 refusion_path 后补发。

## 风险点

- pp2index 是否为 truth 是本流程成立前提。
- 修复分区字段顺序和类型不一致会导致 Hive 写入错误或线上解析错误。
- Hive -> HBase 注入目标表、region 或分区选错会影响线上关系。
- 只做注入不做重融，线上关系会正确，但历史成品 index 可能仍是旧结果。
- 只做重融不先注入，重融可能仍读取旧关系。
- `source` 为空会导致发数链路不完整。
- 不要在 wiki 或脚本 diff 中保存 Kafka/RAM 密码。

## 常见问题

## 已经 Hive -> HBase 注入了，为什么还要重融？

注入修的是关系输入，即 `index_id -> pp_ids`。重融修的是已经基于旧关系生成过的 index 成品。关系变正确后，成品不会自动重新计算，需要通过 Kafka 发数触发异常 index 重新融合。

## HDFS path 存的是什么？

例如 `hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/my-split-refusion-20260507` 存的是重融控制数据，不是修复后的 index2pps 分区。它供发数脚本读取，字段建议为 `pp_id,index_id,source,region`。

## 为什么每个 index 只选一条 pp？

发数脚本通过 `pp_id/source/region` 触发总控和下游重融。对同一个异常 index，只需要从正确绑定的 PP 集合中选一条作为触发入口；`index_id` 保留用于审计和确认触发覆盖。

## 异常 index 在 pp2index 中找不到 pp 怎么办？

这说明该 index 可能只是 index2pps 的残留脏数据，不能用本流程简单生成重融 PP。需要人工确认是否走删除、refresh_delete 或专门清理链路。

## 相关页面

- [Pipeline3.0 - Hbase/Hive数据同步](../query/pipeline3-hbase-hivedata-sync.md)
- [Pipeline3.0 - 数据重刷](pipeline3-data-refresh.md)
- [Pipeline3.0 - ES 数据查询](../query/pipeline3-es-data-query.md)

## 原始资料

- `raw/local/pp-index-relationship-repair-refusion-2026-05-26.md`
