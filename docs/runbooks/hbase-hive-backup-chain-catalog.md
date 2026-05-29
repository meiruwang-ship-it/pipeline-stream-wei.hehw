# HBase-Hive Backup Chain Catalog

## Purpose

This file is a lightweight index for HBase-Hive backup chains.

The machine-readable source of truth is:

- [hbase_hive_backup_chains.yaml](/Users/wei.hehw/cursor/pipeline-stream/metadata/datasuite/hbase_hive_backup_chains.yaml)

Do not duplicate full task tables here. Keep task IDs, task names, markers, and output tables in the YAML manifest and the chain-specific references below.

## Chain Index

| Region | Chain ID | Task Reference | Operating Runbook |
| --- | --- | --- | --- |
| `SG` | `sg_full_backup` | [sg-hbase-hive-backup-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-hbase-hive-backup-tasks.md) | [sg-hbase-hive-backup-monitor.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/sg-hbase-hive-backup-monitor.md) |
| `SG_LLM` | `sg_llm_hbase_sync` | [sg-llm-hbase-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-llm-hbase-tasks.md) | [sg-llm-hbase-backup-automation.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/sg-llm-hbase-backup-automation.md) |

## Maintenance Rule

1. Update [hbase_hive_backup_chains.yaml](/Users/wei.hehw/cursor/pipeline-stream/metadata/datasuite/hbase_hive_backup_chains.yaml) first.
2. Update the chain-specific reference only when humans need a compact table.
3. Keep this catalog as an index, not a second copy of the manifest.

