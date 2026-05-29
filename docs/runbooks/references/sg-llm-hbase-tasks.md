# SG_LLM HBase-Hive Task Reference

Use this reference when monitoring or explaining the `map_poi` SG_LLM HBase-to-Hive sync, parse, and derived-output layers.

The sync tasks are Data Hub batch ingestion tasks with:

- Source IDC Region: `SG`
- Destination IDC Region: `SG`
- Source Type: `HBase`
- Destination Type: `Hive`
- Status in the observed screenshots: `Successful`

## Sync Tasks

Path: Data Hub batch ingestion list, filtered by exact task name or keyword.

| Task ID | Task | Link | Source Type | Destination Type | Output Hive Table |
|---|---|---|---|---|---|
| `139062` | `ods_pipeline_index2index_relationship_daily` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_index2index_relationship_daily&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_index2index_relationship_daily` |
| `138689` | `ods_pipeline_index2pps_relationship_daily` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_index2pps_relationship_daily&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_index2pps_relationship_daily` |
| `138729` | `ods_pipeline_pp2reverseindexids_relationship_daily` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_pp2reverseindexids_relationship_daily&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_pp2reverseindexids_relationship_daily` |
| `137955` | `ods_pipeline_pp2index_relationship_daily` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=ods_pipeline_pp2index_relationship_daily&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.ods_pipeline_pp2index_relationship_daily` |
| `135202` | `dwd_map_poi__pp_layer_d` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=dwd_map_poi__pp_layer_d&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.dwd_map_poi__pp_layer_d` |
| `135201` | `app_map_poi__index_d` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=app_map_poi__index_d&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.app_map_poi__index_d` |
| `139258` | `tmp_pipeline_ods2pp_relationship_daily` | [Data Hub](https://datasuite.shopee.io/datahub/normal/ingestion?keywords=tmp_pipeline_ods2pp_relationship_daily&showDrawer=false&ingestionType=BATCH&project_code=map_poi) | HBase | Hive | `map_poi.tmp_pipeline_ods2pp_relationship_daily` |

## Boundary

The sync tasks above are Data Hub HBase->Hive tasks. The parse tasks below are Data Studio/Scheduler PySpark tasks under `pipeline_hbase2hive`.

## Parse Tasks

### Relationship parse tasks

Path: `//Workflows/pipeline_hbase2hive/hbase2hive_relationship/Data Processing/`

| Task | Input marker | Output marker | Output Hive Table |
|---|---|---|---|
| `hbase2hive_ods2pp_etl` | `map_poi.tmp_pipeline_ods2pp_relationship_daily` | `map_poi.dwd_pipeline_ods2pp_relationship_daily` | `map_poi.dwd_pipeline_ods2pp_relationship_daily` |
| `index2index_table_etl` | `map_poi.ods_pipeline_index2index_relationship_daily` | `map_poi.dwd_pipeline_index2index_relationship_daily` | `map_poi.dwd_pipeline_index2index_relationship_daily` |
| `index2pps_table_etl` | `map_poi.ods_pipeline_index2pps_relationship_daily` | `map_poi.dwd_pipeline_index2pps_relationship_daily` | `map_poi.dwd_pipeline_index2pps_relationship_daily` |
| `pp2index_table_etl` | `map_poi.ods_pipeline_pp2index_relationship_daily` | `map_poi.dwd_pipeline_pp2index_relationship_daily` | `map_poi.dwd_pipeline_pp2index_relationship_daily` |
| `pp2reverseindexids_table_etl` | `map_poi.ods_pipeline_pp2reverseindexids_relationship_daily` | `map_poi.dwd_pipeline_pp2reverseindexids_relationship_daily` | `map_poi.dwd_pipeline_pp2reverseindexids_relationship_daily` |

### PP and Index parse tasks

Path: `//Workflows/pipeline_hbase2hive/pp_and_index/Data Processing/`

| Task | Input marker | Output marker | Output Hive Table |
|---|---|---|---|
| `parse_index_hbase2hive` | `map_poi.app_map_poi__index_d` | `map_poi.app_pipeline_parse_map_poi__index_d` | `map_poi.app_pipeline_parse_map_poi__index_d` |
| `parse_pp_hbase2hive` | `map_poi.dwd_map_poi__pp_layer_d` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d` |

## Boundary Notes

Do not mix these generic SG_LLM tasks with SG region-suffixed tasks such as `hbase2hive_ods2pp_etl_sg`, `index2index_table_etl_sg`, or `parse_pp_hbase2hive_sg`.

## Derived Output Tasks

Path: `//Workflows/pipeline_hbase2hive/pipeline_etl/Data Processing/`

| Task | Input marker | Output marker | Output Hive Table | Role |
|---|---|---|---|---|
| `ods_pp_index_joinetl` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d`; `map_poi.dwd_pipeline_ods2pp_relationship_daily`; `map_poi.dwd_pipeline_pp2index_relationship_daily` | `map_poi.dwd_pipeline_id_mapping_daily` | `map_poi.dwd_pipeline_id_mapping_daily` | id-mapping |
| `pipeline_to_search` | `map_poi.app_pipeline_parse_map_poi__index_d` | `map_poi.app_pipeline_to_search_daily` | `map_poi.app_pipeline_to_search_daily` | distribution/search output |
