# Hive -> Elasticsearch 指定 grass_date 分区注入操作整理

created: 2026-05-26
sources:
- /Users/meiru.wang/Documents/map-pipeline-wiki/operations/pipeline3-es.md
- /Users/meiru.wang/Documents/map-pipeline-wiki/raw/confluence/map-team/pipeline3-es.md
- /Users/meiru.wang/Documents/map-pipeline-wiki/tools/pipeline3-tool-recall-dedup-persist-postprocess.md
- /Users/meiru.wang/Documents/map-pipeline-wiki/raw/confluence/map-team/pipeline3-tool-recall-dedup-persist-postprocess.md
- /Users/meiru.wang/Documents/map-pipeline-wiki/query/pipeline3-es-data-query.md
- /Users/meiru.wang/Documents/map-pipeline-wiki/raw/confluence/map-team/pipeline3-es-data-query.md

## 结论

如果目标是“针对 ID、MY、TH、VN、PH、SG、TW、BR 这些 region，选择一个 grass_date 分区，把 Hive 中的数据注入到 Elasticsearch”，wiki 中对应的流程主要来自两页：

1. `pipeline 3.0 - ES 注入`：通用 ES 注入流程：创建 ES index -> 在 DI/DataSuite 平台创建并执行手动任务 -> 创建 Kibana index pattern。
2. `pipeline3.0 - 【工具】召回&判重&落盘&后处理`：更具体地说明“ES 特定版本数据”任务：按 region 选择对应任务，填写 `--region`、`--grass_date`、`--es_index_prefix`，最终 ES index 命名为 `es_index_prefix + '_' + grass_date`。

注意：wiki raw 中没有完整 OCR 出 DataSuite/DI 平台任务列表截图，因此“具体任务名/任务 ID/按钮位置”需要你在平台上按 region 后缀确认；下面只整理已采集正文能确认的步骤和参数。

## 适用场景

- 已经有 Hive 表/分区，且希望把某个 `grass_date` 的数据注入 ES。
- 需要为 ID、MY、TH、VN、PH、SG、TW、BR 分别生成或刷新离线/指定版本 ES index。
- 后续可能要在 Kibana 中查看注入后的 index，或把该 ES index 作为 pipeline 召回版本。

## 前置条件

- 目标 Hive 表和目标 `grass_date` 分区已经产出，并且数据量、字段质量已检查。
- 具备 DataSuite/Scheduler/DI 平台任务权限。
- 具备 Kibana / ES index management 访问权限。
- 如果需要新建正式 ES index，需要准备 mapping json。
- 如果任务代码需要读取你的 Hive 表，需要能修改任务里的数据源配置。
- Hive 输入表字段需要能转换为 pipeline 标准字段，至少包括：
  - `source_id`: 唯一 id，需要保证 Hive 表内不重复。
  - `id`: 可同 `source_id`。
  - `raw_address`: 需要处理的地址信息。
  - `admin_division_1`、`admin_division_2`、`admin_division_3`、`admin_division_4`: admin 信息，一般至少提供前两级，后两级可为空。
  - `zipcode`: 有则提供。
  - `latitude`、`longitude`: 坐标信息；如果不能提供 admin 信息，则需要提供坐标，pipeline 会通过 RGC 补充 admin。
  - `region`: 大写，例如 `BR`、`ID`。

## Region 与 index 建议

wiki 已确认的线上查询 index：

| region | 查询用 ES index |
|---|---|
| ID | `map_pipeline_index_new` |
| MY | `map_pipeline_index_my` |
| TH | `map_pipeline_index_th` |
| VN | `map_pipeline_index_vn` |
| PH | `map_pipeline_index_ph` |
| BR | `map_pipeline_index_br` |

wiki 的“ES 数据查询”页没有采集到 SG、TW 的查询 index；如果要做 SG/TW，需要回 Kibana 或平台任务确认实际 index 名称。

“召回&判重&落盘&后处理”页给出的 ES 特定版本注入规则是：

```text
实际 ES index = es_index_prefix + '_' + grass_date
```

示例：

```text
--region PH
--grass_date 2025-05-12
--es_index_prefix offline_index_ph

实际 index: offline_index_ph_2025-05-12
```

对于多 region，通常按 region 使用类似前缀：

| region | 建议 es_index_prefix（需平台确认） | 生成 index 示例，假设 grass_date=2025-05-12 |
|---|---|---|
| ID | `offline_index_id` | `offline_index_id_2025-05-12` |
| MY | `offline_index_my` | `offline_index_my_2025-05-12` |
| TH | `offline_index_th` | `offline_index_th_2025-05-12` |
| VN | `offline_index_vn` | `offline_index_vn_2025-05-12` |
| PH | `offline_index_ph` | `offline_index_ph_2025-05-12` |
| SG | `offline_index_sg` | `offline_index_sg_2025-05-12` |
| TW | `offline_index_tw` | `offline_index_tw_2025-05-12` |
| BR | `offline_index_br` | `offline_index_br_2025-05-12` |

其中 `offline_index_ph` 是 wiki 原文明确示例；其他 region 的前缀是基于“针对不同 region 选择对应后缀任务”和命名模式推导，执行前必须在平台任务参数或已有 index 中确认。

## 操作步骤

### 1. 确认 grass_date 和 Hive 数据

对每个 region 检查：

- Hive 表是否有目标 `grass_date` 分区。
- 该分区数据量是否符合预期。
- 字段是否能映射为 pipeline 标准字段。
- `region` 字段是否为大写：`ID`、`MY`、`TH`、`VN`、`PH`、`SG`、`TW`、`BR`。
- `source_id` / `id` 是否唯一。

### 2. 确认或创建 ES index

根据 `pipeline 3.0 - ES 注入` 页：

1. 打开 Kibana 管理入口：
   `http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management`
2. 进入 Dev Tools。
3. 整理 mapping json。
4. 创建 ES index。

如果使用“ES 特定版本数据”工具页的离线 index 方式，则 index 由任务按照以下规则生成：

```text
es_index = es_index_prefix + '_' + grass_date
```

任务执行后可在 Kibana index management 查看：

```text
http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management/data/index_management/indices
```

### 3. 在 DataSuite / Scheduler / DI 平台选择 region 对应任务

根据 wiki 原文：

- “针对不同 region，分别选择对应后缀的任务即可”。
- “将脚本上传到 DI 平台，创建 DI 平台手动任务，设置参数并启动任务”。
- 页面截图/任务名没有完整 OCR，所以任务名需要你在平台上人工确认。

对每个 region 单独跑对应后缀任务，不建议一个任务里混多个 region，除非平台任务本身明确支持。

### 4. 配置任务参数

核心参数：

```text
--region <REGION>
--grass_date <目标分区日期>
--es_index_prefix <对应 region 的 index 前缀>
```

示例：

```text
--region PH
--grass_date 2025-05-12
--es_index_prefix offline_index_ph
```

生成：

```text
offline_index_ph_2025-05-12
```

如果是后续“发送数据到 pipeline”步骤，参数会变为：

```text
--region BR
--grass_date ${GRASS_DATE}
--es_index offline_index_br_2025-03-17
--es_recall_num 50
```

但你当前问题是 Hive -> ES 注入，所以重点是第一步的 `--region`、`--grass_date`、`--es_index_prefix`。

### 5. 修改任务代码的数据源

如果任务不是直接读固定表，而是需要读你准备的 Hive 数据，需要在任务代码里配置数据源，并把 Hive 字段转换成标准字段：

```text
source_id
id
raw_address
admin_division_1
admin_division_2
admin_division_3
admin_division_4
zipcode
latitude
longitude
region
```

关键检查：

- `source_id` 必须唯一。
- `id` 可以同 `source_id`。
- admin 信息至少前两级；如果没有 admin，需要给坐标。
- region 必须大写。
- SQL / 代码必须按目标 `grass_date` 过滤，避免注入错分区。

### 6. 提交任务并观察日志

- 提交到 dev 或平台指定环境运行。
- 检查任务状态是否成功。
- 检查日志是否有报错。
- 如果后续接 pipeline 流程，日志里会有类似 `sending version: algo_input_BR_20250722_1710` 的 version；这个 version 是查询 trace 和最终结果的关键。

### 7. 创建 Kibana index pattern

根据 ES 注入页：

1. 打开 Kibana management：
   `http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management`
2. 进入 Stack Management。
3. 点击 Index Pattern。
4. 使用刚刚创建/注入的 ES index 名称创建 Kibana index pattern。

例如：

```text
offline_index_ph_2025-05-12
```

如果想一次匹配多个日期版本，可以考虑 pattern：

```text
offline_index_ph_*
```

是否允许通配符 pattern 取决于 Kibana 管理策略，需要按平台实际情况确认。

## 多 region 执行清单

把 `<GRASS_DATE>` 替换成你选择的分区日期。

| region | 参数示例 | 期望生成 index |
|---|---|---|
| ID | `--region ID --grass_date <GRASS_DATE> --es_index_prefix offline_index_id` | `offline_index_id_<GRASS_DATE>` |
| MY | `--region MY --grass_date <GRASS_DATE> --es_index_prefix offline_index_my` | `offline_index_my_<GRASS_DATE>` |
| TH | `--region TH --grass_date <GRASS_DATE> --es_index_prefix offline_index_th` | `offline_index_th_<GRASS_DATE>` |
| VN | `--region VN --grass_date <GRASS_DATE> --es_index_prefix offline_index_vn` | `offline_index_vn_<GRASS_DATE>` |
| PH | `--region PH --grass_date <GRASS_DATE> --es_index_prefix offline_index_ph` | `offline_index_ph_<GRASS_DATE>` |
| SG | `--region SG --grass_date <GRASS_DATE> --es_index_prefix offline_index_sg` | `offline_index_sg_<GRASS_DATE>` |
| TW | `--region TW --grass_date <GRASS_DATE> --es_index_prefix offline_index_tw` | `offline_index_tw_<GRASS_DATE>` |
| BR | `--region BR --grass_date <GRASS_DATE> --es_index_prefix offline_index_br` | `offline_index_br_<GRASS_DATE>` |

## 验证步骤

1. DataSuite/Scheduler/DI 平台任务状态为成功。
2. Kibana index management 能看到新 index。
3. ES index 文档量符合 Hive 分区数据量预期。
4. 抽样检查 region、raw_address、admin、坐标等字段。
5. 如果创建了 Kibana index pattern，在 Discover 中能查到数据。
6. 如果后续接 pipeline，按日志中的 version 到 trace Kibana 查处理链路。

如果后续跑了 pipeline 召回/落盘，可用 wiki 中的 SQL 验证：

```sql
select *
from dev_map_poi.dwd_aggregate_spx_recall_record_daily
where grass_date = '{grass_date}'
and region = '{region}'
and version = '{version}';

select *
from dev_map_poi.app_aggregate_spx_statics_record_daily
where grass_date = '{grass_date}'
and region = '{region}'
and version = '{version}';
```

## 风险点

- SG、TW 的查询 index 在当前 ES 查询页未采集到，需要人工确认，不要直接套用线上 index 名。
- `offline_index_<region>` 命名中，只有 PH 示例被 raw 明确确认；其他 region 是按页面“对应后缀任务”和示例命名规律整理，执行前请在平台确认任务默认值。
- `grass_date` 配错会把错误分区注入 ES。
- Hive 字段映射错误会导致 ES 中字段缺失或 pipeline 后续召回异常。
- `source_id` 不唯一会影响去重和后续处理。
- ES index 已存在时要确认是覆盖、追加还是失败；wiki 当前没有明确说明覆盖策略。
- Kibana/ES 账号密码需找 pipeline 同学，不要写入文档或聊天。
