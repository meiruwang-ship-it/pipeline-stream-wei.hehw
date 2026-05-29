# SG HBase-Hive Backup Workflow Reference

Use this reference when monitoring or explaining the `map_poi` SG HBase-to-Hive backup and parse workflow.

The seven SG HBase->Hive sync tasks shown in Data Hub are:

- `ods_pipeline_index2index_relationship_daily_sg`
- `ods_pipeline_index2pps_relationship_daily_sg`
- `ods_pipeline_pp2reverseindexids_relationship_daily_sg`
- `ods_pipeline_pp2index_relationship_daily_sg`
- `dwd_map_poi__pp_layer_d_sg`
- `app_map_poi__index_d_sg`
- `tmp_pipeline_ods2pp_relationship_daily_sg`

## Target Date Convention

For the observed run on 2026-05-14:

- Scheduler instance suffix: `20260514_DAY_1`
- Business time shown in Scheduler: `2026-05-14 00:00:00`
- Program argument `today`: `2026-05-14`
- Program argument `grass_date`: `2026-05-13`
- Region: `SG`
- Environment: prod

For future runs, adjust these dates to the run date and previous data date.

## Workflow Tasks

### Seven observed HBase->Hive sync tasks

These seven tasks are the current SG sync layer recorded in Data Hub. They are HBase source to Hive destination tasks and should not be mixed with the later parse tasks.

Path: Data Hub batch ingestion list, filtered by keyword `_sg`, `Source Type=HBase`, `Destination Type=Hive`.

| Task ID | Task | Link | Source Type | Destination Type | Output Hive Table |
|---|---|---|---|---|---|
| `371960` | `ods_pipeline_index2index_relationship_daily_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_index2index_relationship_daily_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_index2index_relationship_daily_sg` |
| `371958` | `ods_pipeline_index2pps_relationship_daily_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_index2pps_relationship_daily_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_index2pps_relationship_daily_sg` |
| `371957` | `ods_pipeline_pp2reverseindexids_relationship_daily_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_pp2reverseindexids_relationship_daily_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_pp2reverseindexids_relationship_daily_sg` |
| `371952` | `ods_pipeline_pp2index_relationship_daily_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_pp2index_relationship_daily_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_pp2index_relationship_daily_sg` |
| `371937` | `dwd_map_poi__pp_layer_d_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=dwd_map_poi__pp_layer_d_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.dwd_map_poi__pp_layer_d_sg` |
| `371936` | `app_map_poi__index_d_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=app_map_poi__index_d_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.app_map_poi__index_d_sg` |
| `371932` | `tmp_pipeline_ods2pp_relationship_daily_sg` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=tmp_pipeline_ods2pp_relationship_daily_sg&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.tmp_pipeline_ods2pp_relationship_daily_sg` |

### Parse workflow tasks

#### Relationship parse tasks

Path: `//Workflows/pipeline_hbase2hive/hbase2hive_relationship_sg/Data Processing/`

| Task | Scheduler code observed | Main Resource | Key args | Input marker | Output marker |
|---|---|---|---|---|---|
| `hbase2hive_ods2pp_etl_sg` | `map_poi.studio_9864284` | `prod_hbase2hive_ods2pp_etl_br.py` | `--dataflowid=10114323` | `map_poi.tmp_pipeline_ods2pp_relationship_daily_sg` | `map_poi.dwd_pipeline_ods2pp_sg_relationship_daily` |
| `index2index_table_etl_sg` | `map_poi.studio_9864285` | `prod_hbase2hive_index2index_etl_br.py` | `--dataflowid=10114321` | `map_poi.ods_pipeline_index2index_relationship_daily_sg` | `map_poi.dwd_pipeline_index2index_sg_relationship_daily` |
| `index2pps_table_etl_sg` | `map_poi.studio_9864286` | `prod_hbase2hive_index2pps_etl_br.py` | `--dataflowid=10114322` | `map_poi.ods_pipeline_index2pps_relationship_daily_sg` | `map_poi.dwd_pipeline_index2pps_sg_relationship_daily` |
| `pp2index_table_etl_sg` | `map_poi.studio_9864287` | `prod_hbase2hive_pp2index_etl_br.py` | `--dataflowid=10114324` | `map_poi.ods_pipeline_pp2index_relationship_daily_sg` | `map_poi.dwd_pipeline_pp2index_sg_relationship_daily` |
| `pp2reverseindexids_table_etl_sg` | `map_poi.studio_9864288` | `prod_hbase2hive_pp2reverseindexids_etl_br.py` | `--dataflowid=10114325` | `map_poi.ods_pipeline_pp2reverseindexids_relationship_daily_sg` | `map_poi.dwd_pipeline_pp2reverseindexids_sg_relationship_daily` |

Purpose: convert upstream relationship data into Hive DWD relationship tables used by later mapping/join tasks.

#### PP and Index parse tasks

Path: `//Workflows/pipeline_hbase2hive/pp_and_index_sg/Data Processing/`

| Task | Scheduler code observed | Main Resource | Key args | Input marker | Output marker |
|---|---|---|---|---|---|
| `parse_index_hbase2hive_sg` | `map_poi.studio_9866716` | `parse_index_hbase2hive_br.py` | `--dataflowid 10114287` | `map_poi.app_map_poi__index_d_sg` | `map_poi.app_pipeline_parse_map_poi__index_d.region=SG` |
| `parse_pp_hbase2hive_sg` | `map_poi.studio_9866715` | `parse_pp_hbase2hive_br.py` | `--dataflowid 10114286` | `map_poi.dwd_map_poi__pp_layer_d_sg` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d.region=SG` |

Purpose: parse PP and index records from synced Hive tables into pipeline-ready app tables.

### Downstream derived output tasks

Path: `//Workflows/pipeline_hbase2hive/pipeline_etl_sg/Data Processing/`

| Task | Scheduler code observed | Main Resource | Input marker | Output marker |
|---|---|---|---|---|
| `ods_pp_index_joinetl_sg` | `map_poi.studio_9866778` | `ods_pp_indx_join_etl_all.py` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d.region=sg`; `map_poi.dwd_pipeline_ods2pp_sg_relationship_daily`; `map_poi.dwd_pipeline_pp2index_sg_relationship_daily` | `map_poi.dwd_pipeline_id_mapping_daily.region=SG` |
| `pipeline_to_search_sg` | `map_poi.studio_9866779` | `pipeline_to_search_all.py` | `map_poi.app_pipeline_parse_map_poi__index_d.region=sg` | `map_poi.app_pipeline_to_search_daily.region=SG` |

Purpose:

- `ods_pp_index_joinetl_sg` joins parsed PP data with ODS-to-PP and PP-to-index relationship tables to build the ID mapping table.
- `pipeline_to_search_sg` transforms parsed index data into the search daily output table.

Known source snippet for `pipeline_to_search_all.py`: it registers a `res` temp table and runs an `insert overwrite table map_poi.app_pipeline_to_search_daily partition (grass_date,region) ... from res`.

## Observed Successful 2026-05-14 Run

| Task | Status | Start | End | Duration |
|---|---|---:|---:|---:|
| `hbase2hive_ods2pp_etl_sg` | Successful | 14:44:15 | 14:48:54 | 00:04:39 |
| `index2index_table_etl_sg` | Successful | 14:42:52 | 14:46:45 | 00:03:53 |
| `index2pps_table_etl_sg` | Successful | 14:46:03 | 14:50:59 | 00:04:56 |
| `pp2index_table_etl_sg` | Successful | 14:45:33 | 14:50:53 | 00:05:20 |
| `pp2reverseindexids_table_etl_sg` | Successful | 14:42:17 | 14:46:10 | 00:03:52 |
| `parse_index_hbase2hive_sg` | Successful | 14:47:10 | 14:58:50 | 00:11:40 |
| `parse_pp_hbase2hive_sg` | Successful | 14:48:27 | 15:00:36 | 00:12:09 |
| `ods_pp_index_joinetl_sg` | Successful | 15:00:48 | 15:05:35 | 00:04:47 |
| `pipeline_to_search_sg` | Successful | 14:59:25 | 15:05:08 | 00:05:43 |

## Useful Log Lines

System Log commonly shows scheduler-level events rather than full business stdout. Important patterns:

- `No data quality check for output marker`
- `Create data quality check for output marker`
- `Prepare output marker for task instance`
- `Send create output marker instance request to marker service`
- `Successfully create marker. name:<marker>, offset:<yyyymmdd>`
- `Create output marker successfully`
- `Task Execution Success`
- `Whole task execution ended`
- `Total Elapse time: [...]ms`

If a task fails, inspect the same tabs and capture concrete lines containing `ERROR`, `Exception`, `Traceback`, `Failed`, `Timeout`, missing marker names, dependency timeout, or Spark/Yarn application failure details.
