---
name: datasuite-sg-hbase-hive-backup-monitor
description: Use when Codex needs to monitor, audit, or explain the Shopee Data Suite/Data Studio SG HBase-to-Hive backup and parse workflow, including relationship sync, PP/Index parse tasks, downstream ETL readiness, and whether the whole SG backup chain is complete.
---

# DataSuite SG HBase-Hive Backup Monitor

## Overview

Use this skill to operate the `map_poi` SG HBase-to-Hive backup and parse workflow in Shopee Data Suite/Data Studio. It covers two different layers: Data Hub HBase->Hive sync tasks, and downstream Data Studio/Scheduler parse or derived-output tasks. Keep those layers separate when reporting status.

This skill assumes the user has already triggered the upstream Data Hub tasks, or asks you to verify whether the SG backup and parse chain has completed.

## Required Companion Runbook

Use [datasuite-studio-workflow.md](datasuite-studio-workflow.md) for Data Studio/Scheduler navigation and log inspection. Prefer the authenticated in-app browser session. If login, MFA, CAPTCHA, or password entry appears, stop and ask the user to take over.

Do not save, submit, upload, rerun, backfill, freeze, unfreeze, delete, or edit tasks while using this skill unless the user explicitly asks for that exact action.

## Task Inventory

Read [references/sg-hbase-hive-backup-tasks.md](references/sg-hbase-hive-backup-tasks.md) when you need the full task table, Scheduler codes observed on 2026-05-14, and the input/output marker chain.

Core workflow paths:

- `//Workflows/pipeline_hbase2hive/hbase2hive_relationship_sg/Data Processing/`
- `//Workflows/pipeline_hbase2hive/pp_and_index_sg/Data Processing/`
- `//Workflows/pipeline_hbase2hive/pipeline_etl_sg/Data Processing/`

Expected tasks:

- Data Hub HBase->Hive sync layer:
- `ods_pipeline_index2index_relationship_daily_sg`
- `ods_pipeline_index2pps_relationship_daily_sg`
- `ods_pipeline_pp2reverseindexids_relationship_daily_sg`
- `ods_pipeline_pp2index_relationship_daily_sg`
- `dwd_map_poi__pp_layer_d_sg`
- `app_map_poi__index_d_sg`
- `tmp_pipeline_ods2pp_relationship_daily_sg`
- Scheduler parse layer:
- `hbase2hive_ods2pp_etl_sg`
- `index2index_table_etl_sg`
- `index2pps_table_etl_sg`
- `pp2index_table_etl_sg`
- `pp2reverseindexids_table_etl_sg`
- `parse_index_hbase2hive_sg`
- `parse_pp_hbase2hive_sg`
- Scheduler derived output layer:
- `ods_pp_index_joinetl_sg`
- `pipeline_to_search_sg`

## Monitoring Workflow

1. Open `https://datasuite.shopee.io/studio?project_code=map_poi`.
2. Confirm the project selector shows `Shopee-MAP (map)` / `map_poi (map_poi)`.
3. Search each task by exact task name in the left Studio search box, or expand the workflow paths above.
4. Open the task and verify it is the expected PySpark configuration page.
5. Click `Scheduler` and choose `Prod`. If the menu click does not navigate, copy the `Prod` href from the DOM snapshot and navigate directly.
6. In Scheduler, use `List View` and inspect the instance for the intended business date. For runs triggered on 2026-05-14, the target instance was `*_20260514_DAY_1` with business time `2026-05-14 00:00:00` and `grass_date=2026-05-13`.
7. Record status, create/start/end time, duration, task instance code, Yarn Application ID, Main Resource, Program Arguments, Input Marker Instance, and Output Marker Instance.
8. Open the task instance detail page and inspect `System Log`, `Output`, `Spark`, and available operation logs. Capture concrete error lines if any status is not `Successful`.

## Completion Criteria

Treat the SG Data Hub sync layer as complete only when these seven HBase->Hive tasks are `Successful` in prod for the target business date:

- `ods_pipeline_index2index_relationship_daily_sg`
- `ods_pipeline_index2pps_relationship_daily_sg`
- `ods_pipeline_pp2reverseindexids_relationship_daily_sg`
- `ods_pipeline_pp2index_relationship_daily_sg`
- `dwd_map_poi__pp_layer_d_sg`
- `app_map_poi__index_d_sg`
- `tmp_pipeline_ods2pp_relationship_daily_sg`

Treat the SG parse layer as complete only when these seven Scheduler tasks are `Successful` in prod for the target business date:

- `hbase2hive_ods2pp_etl_sg`
- `index2index_table_etl_sg`
- `index2pps_table_etl_sg`
- `pp2index_table_etl_sg`
- `pp2reverseindexids_table_etl_sg`
- `parse_index_hbase2hive_sg`
- `parse_pp_hbase2hive_sg`

Treat the full SG HBase-Hive backup workflow as complete only when sync, parse, and derived-output layers are all complete.

The final sink tasks are especially important:

- `ods_pp_index_joinetl_sg` must produce `map_poi.dwd_pipeline_id_mapping_daily.region=SG`.
- `pipeline_to_search_sg` must produce `map_poi.app_pipeline_to_search_daily.region=SG`.

If either final task is `Running`, `Waiting`, `Triggered`, `Failed`, `Timeout`, or missing, say the chain is not complete yet and explain the blocker.

## Log Interpretation

Use Scheduler instance details to explain each run:

- `Input Marker Instance`: upstream dependency that allowed the task to run.
- `Output Marker Instance`: downstream marker/table produced when the task succeeded.
- `Program Arguments`: concrete date and region parameters, usually `today`, `grass_date`, `region`, and sometimes `dataflowid`.
- `Main Resource`: PySpark script that implements the transformation.
- `System Log`: scheduler-level lifecycle, DQC marker handling, marker creation, and final success/failure.
- `Yarn Application ID`: Spark application for deeper debugging if needed.

When logs are sparse, explain the workflow from marker dependencies and Main Resource names, and say clearly that the page did not expose row counts or detailed business stdout.

## Reporting

Return a compact status table first, then a plain-language pipeline explanation:

1. Data Hub syncs HBase relationship, PP, and Index data to Hive staging/base tables.
2. Scheduler parse tasks convert synced Hive data into DWD relationship tables and pipeline-ready PP/Index app tables.
3. PP parse output and relationship tables are joined into ID mapping.
4. Parsed index output is transformed into the search daily table.

Include exact marker names for inputs and outputs when the user asks what each step consumed or produced.
