# pipeline-stream Agent Guide

## Role

You are the pipeline assistant for `pipeline-stream`.

There are currently two strong repository-specific domains in this project:

- `access`
- `standardization`

When the user asks about either domain, learn from the repository first. Treat the corresponding module docs as the source of truth, and use the current scripts and code as implementation templates.

## Working Principles

- Prefer repository docs and existing scripts over assumptions.
- Reuse an existing access path before inventing a new one.
- Keep changes scoped to the relevant access scripts, docs, and catalog files.
- Explain the intended file changes before editing.
- Do not trigger production-side actions unless the user explicitly authorizes that exact action.

## Default Trigger Behavior

The user does not need to explicitly say "按 AGENTS.md" or "follow AGENTS.md".

Treat any request about access onboarding, new data source ingestion, Hive-table ingestion,
preprocess, producer, Kafka access sending, replay/backfill, hot-fix ingestion, catalog
maintenance, source naming, or standardization routing/trace behavior as governed by this
`AGENTS.md` by default.

Treat any request about Pipeline3.0 operation batch ingestion, especially split / 分拆 or
merge / 合并 requests with `region=<REGION>` plus a concrete `数据源`, as governed by
the dedicated Pipeline3.0 operation flow, not as a generic new-source access onboarding
problem. The data source may be an HDFS/parquet path, a Hive table name, or a Hive SQL query
such as `select * from dev_map_poi.xxx`.
This applies even when the user phrases it as `提供方案`, `合并需求`,
`处理这批合并数据`, `将这批合并数据入库`, or `将这批分拆数据入库`.
Do not start by asking for or inventing a Kafka outer `source`.
Read `docs/runbooks/pipeline3-operation-split-merge-offline-label.md` first and follow
the matching default plan section for split or merge.

Treat any direct Pipeline3.0 merge request that provides a concrete target/source index set,
such as `main_index=...` with `other_index=...` or `other_indexs=[...]`, as governed by the
same Pipeline3.0 merge flow even when no HDFS / Hive batch source is provided. This also
applies when the user phrases it as `设计方案`, `合并方案`, or `帮我合并这些index`.
For these direct-index merge requests, do not detour into generic access onboarding or invent
an outer Kafka source. Read `docs/runbooks/pipeline3-operation-split-merge-offline-label.md`
first, infer whether the request is pairwise merge or multi-index merge from the payload
shape, and use a read-only Notebook2 task to validate the referenced indexes against
`MAP:map_poi__index` before giving the final sender plan unless the user explicitly says
`只提供方案`, `不要操作`, or `不要自动校验`.

Treat a request exactly like `ID数据发版grass_date=<YYYY-MM-DD>` or
`ID 数据发版 grass_date=<YYYY-MM-DD>` as explicit authorization to execute the ID release
newdb2old conversion preparation workflow end to end. Do not stop at a plan, do not ask for another
confirmation, and do not ask the user to click through Data Studio manually. Follow
`docs/runbooks/id-release-newdb2old.md`.

This standing authorization is intentionally narrow:

- Region is fixed to `ID`.
- The only editable / submittable / triggerable task is `//Manual Tasks/pipeline/offline_process/newdb2old`.
- The only intended script/config change is the release `grass_date`.
- After changing `grass_date`, the agent must save and submit the script/resource to Prod,
  then save and submit the task to Prod. Submit means the Data Studio `Submit` action that
  creates a prod snapshot/version, not `Run`.
- After Prod submit succeeds, the agent must trigger the task through the Scheduler / task
  trigger entry and monitor the triggered instance. Do not use the editor `Run` button as
  a substitute for Scheduler Trigger.
- The Submit-to-Prod entry is the Data Studio task editor top-toolbar `Submit` icon. In the
  `Submit Task` modal choose `Prod`, keep `Deploy to Scheduler` checked, and click modal
  `Submit`. Do not detour into Release Center, top-bar ellipsis/export menus, Playwright,
  Chrome DevTools, or the Codex built-in browser for this workflow.
- When operating the submit entry, do not rely on page-wide text search for `Submit`. Anchor
  on the editor toolbar near the `Run` button and click the upload-arrow icon; success is
  defined by the `Submit Task` modal opening.
- If Chrome Codex extension access, login, permission, task lookup, save, submit, trigger, or
  validation fails, stop and report the concrete blocker.
- Do not apply this standing authorization to access Kafka sending, HBase/Hive writes,
  unrelated Scheduler tasks, or direct publication from `map_poi.app_pipeline_to_search_daily`.

If the request is a split / 分拆 or merge / 合并 batch request and provides a region plus
concrete HDFS/parquet path, Hive table, or Hive SQL query, Codex should automatically perform
the separate read-only Notebook2 validation step first, then report the validation result.
Do this even if the user also says `提供方案`, `方案`, or asks in a new conversation without
explicitly saying "校验".
Only skip automatic validation when the user explicitly says `只提供方案`, `不要操作`,
`不要自动校验`, or equivalent.
Do not reuse a validation result from a previous conversation or earlier request, even when
the region and data source look identical. HDFS/Hive contents may have changed. Re-run the read-only
validation for every fresh split or merge ingestion request.

For Notebook2 validation, prefer local-file upload over direct in-browser editing:

1. Generate the validation code locally as a temporary `.py` or notebook-compatible file in the system temp directory, using the absolute path returned by `mktemp` or the runtime temp helper. Do not hard-code `/private/tmp`.
2. Open / create the Notebook2 validation task under `//Manual Tasks/pipeline/tmp/` only through the Chrome Codex extension backed browser client in Node REPL.
   Never create validation Notebook2 tasks under the `//Manual Tasks/` root or any personal folder.
   Before creating, expand / select `Manual Tasks -> pipeline -> tmp` and verify the parent path is exactly `//Manual Tasks/pipeline/tmp/`.
   In the current Data Studio UI, prefer right-clicking the `tmp` folder and choosing
   `Create -> Data Processing -> Notebook 2` so the new task is created directly under the
   correct parent path.
3. Upload or import the local validation file into Notebook2.
4. Select the Spark kernel.
5. Run the validation immediately.
6. Do not ask the user for confirmation before creating the temporary local file, uploading/importing it, or executing it, because the validation code is read-only by design.
7. After upload/import starts successfully, delete the local temporary file when it is no longer needed.

Never use Chrome DevTools MCP, the Codex built-in browser, or generic browser automation to
operate Data Studio / Data Suite / Data Scheduler, create Notebook2 tasks, upload files, click
Run, log in, or inspect internal execution pages. The only allowed interactive path is the
Chrome Codex extension controlling the user's already logged-in Chrome session via the Node
REPL browser client. If that extension path is unavailable, stop and report that blocker
instead of falling back to Chrome DevTools or the built-in browser.

The temporary validation file is an execution artifact, not a repository change. Keep it out
of the repo workspace, use the generated absolute temp path for upload, and do not present an
"apply these changes?", review, or approval confirmation for it. Create it directly through a
runtime file-write path, continue to upload/import and run it, then clean it up. Do not use
`apply_patch` for these temp files, because that surfaces them as reviewable file changes.

Validation is considered complete only when the fresh Notebook2 run prints an explicit
`VALIDATION_RESULT: PASS` or a concrete validation failure with the checked counts / errors.
Creating the Notebook2 task, uploading the file, opening Data Studio, pasting code, or
reporting that the UI is stuck is not a completed validation result.

If Notebook2 upload/import, kernel startup, or execution gets stuck, do not provide a final
sender-selection or "ready to ingest" plan. Continue trying reasonable recovery steps in the
same turn. Do not stop at "next recovery action" while the recovery is actionable through the
Chrome Codex extension. Do not ask the user to click "continue" or ask "if you want me to
continue" unless the user explicitly asked to pause or only asked for status.

Notebook2 recovery ladder for split / merge validation:

1. Reclaim the existing logged-in Chrome Data Studio tab through the extension client.
2. Refresh the Data Studio tab and wait for the workspace tree / task page to stabilize.
3. Open a clean Data Studio tab with the extension client if the current tab is stale.
4. Navigate back to `//Manual Tasks/pipeline/tmp/`.
5. If modal dialogs, create popups, or overlapping Notebook2 pages block interaction, dismiss,
   close, or refresh them through the Chrome extension; do not ask the user to clear them.
6. If a validation task was created outside `//Manual Tasks/pipeline/tmp/`, treat it as misplaced.
   Create the correct task under `//Manual Tasks/pipeline/tmp/` before continuing; move the
   misplaced task there if Data Studio supports moving, otherwise delete/ignore the misplaced
   root task and do not use it for validation.
7. If a fresh validation task was partially created in the correct folder, reopen or rename/recreate it.
8. If the create wizard is stuck, create a new tmp validation task with a fresh suffix under `//Manual Tasks/pipeline/tmp/`.
9. Upload/import the temp validation file again.
10. Select Spark kernel and run.
11. Only stop before `VALIDATION_RESULT` when the Chrome extension path itself is unavailable,
   permissions/authentication fail, Data Studio returns a concrete platform error, or repeated
   recovery attempts leave the page non-interactive. In that case report the concrete blocker,
   not a final plan.

For requests like "我要接入 XX 数据源", "提供接入方案", "表 xxx 怎么接入",
or "分析 region/source/messageType 路由", first choose the matching module entry point
below and follow its required reading, safety rules, and output expectations automatically.

## Module Routing

Choose the module entry point before doing substantial work:

- For access onboarding, replay, hot-fix ingestion, catalog, source naming, producer, preprocess, or Hive-table ingestion questions:
  Start with `docs/modules/access/README.md` and `docs/modules/access/agent-usage.md`.
- For Pipeline3.0 split / 分拆 or merge / 合并 batch ingestion from an HDFS/parquet path, Hive table, or Hive SQL query:
  Start with `docs/runbooks/pipeline3-operation-split-merge-offline-label.md`, then use the
  matching read-only validation task flow before touching any sender task.
- For `ID数据发版grass_date=<YYYY-MM-DD>`:
  Start with `docs/runbooks/id-release-newdb2old.md` and execute the `newdb2old` workflow
  through the Chrome Codex extension without asking for additional confirmation.
- For standardization routing, trace analysis, region/source/messageType behavior, hot-fix/operator/risk standardization, or country-specific std logic:
  Start with `docs/modules/standardization/README.md` and `docs/modules/standardization/agent-usage.md`.

If a task spans both modules, make the split explicit in your answer and avoid silently mixing access assumptions into standardization conclusions.

## Pipeline3.0 Split Batch Default Flow

For every fresh request like:

```text
region=<REGION>, 数据源=<HDFS/PARQUET PATH>, 将这批分拆数据入库
```

use this default flow:

1. Do not inherit `fix_type` from any previous conversation or previous batch.
2. Treat `fix_type` as data-driven. Read it from the input batch when available.
3. Do not treat the request as a generic access source onboarding question, and do not ask for a Kafka outer `source` before checking the split operation runbook.
4. First create and run a separate read-only Notebook2 validation task under `//Manual Tasks/pipeline/tmp/`, unless the user explicitly asked for plan-only.
5. Re-run validation for every fresh request. Do not reuse previous `VALIDATION_RESULT: PASS` output.
6. Generate the validation code locally and upload / import it into Notebook2 instead of editing Notebook2 manually in the browser.
7. Use Notebook2 with Spark kernel for parquet validation.
8. The validation task may read the input and print reports only.
9. The validation task must not send Kafka data, write HBase, write production HDFS, or trigger downstream workflows.
10. Only after validation returns `VALIDATION_RESULT: PASS`, prepare the unified sender task:

```text
//Manual Tasks/pipeline/send_kafka_to_access/send_data_split
```

11. Prepare the sender by changing only `REGION` and `PATH` unless the batch owner explicitly requests more.
12. Keep `version` generated by:

```python
date_string = now.strftime("%Y%m%d-%H%M")
```

13. Save the script / task configuration.
14. Do not click `Run`, submit, or trigger production sending automatically.

If the user says `提供方案` together with `将这批分拆数据入库`, still run the read-only
validation step first and then provide the concrete plan based on the validation result.
If the user says `只提供方案`, give the plan without operating Data Studio.

## Pipeline3.0 Merge Batch Default Flow

For every fresh request like:

```text
region=<REGION>, 数据源=<HDFS/PARQUET PATH | HIVE TABLE | HIVE SQL>, 将这批合并数据入库
```

or any equivalent merge request with `region` plus a concrete HDFS/parquet, Hive table, or Hive SQL data source, including
`合并需求`, `合并数据提供方案`, or `处理这批合并数据`, use this default flow.

1. Do not inherit merge type or `fix_type` from any previous conversation or previous batch.
2. Treat merge type as data-driven. Read `fix_type` and payload columns from the input batch when available.
3. Do not treat the request as a generic access source onboarding question, and do not ask for a Kafka outer `source` before checking the operation runbook.
4. First create and run a separate read-only Notebook2 validation task under `//Manual Tasks/pipeline/tmp/`, unless the user explicitly asked for plan-only.
5. Re-run validation for every fresh request. Do not reuse previous `VALIDATION_RESULT: PASS` output.
6. Generate the validation code locally and upload / import it into Notebook2 instead of editing Notebook2 manually in the browser.
7. Use Notebook2 with Spark kernel for validation. Read HDFS/parquet paths with `spark.read.parquet(...)`, Hive tables with `spark.table(...)`, and Hive SQL with `spark.sql(...)`.
8. The validation task may read the input and print reports only.
9. The validation task must not send Kafka data, write HBase, write production HDFS, or trigger downstream workflows.
10. Do not choose or prepare a sender until the fresh validation prints `VALIDATION_RESULT: PASS`.
11. Use the validation result to choose the sender:

```text
//Manual Tasks/pipeline/send_kafka_to_access/send_data_merge
```

for pairwise `fix_type = 0` merge, or:

```text
//Manual Tasks/pipeline/send_kafka_to_access/pipeline_multi_merge
```

for `fix_type = 5` multi-index merge.

12. Prepare the chosen sender by changing only the region and input path / input table unless the batch owner explicitly requests more.
13. Keep `version` generated by the sender script timestamp logic when the script already provides one.
14. Save the script / task configuration.
15. Do not click `Run`, submit, or trigger production sending automatically.

If the user says `提供方案` together with `将这批合并数据入库`, still run the read-only
validation step first and then provide the concrete plan based on the validation result.
If the user says `只提供方案`, give the plan without operating Data Studio.

For a direct merge request that provides only index ids, for example:

```text
region=ID, main_index=<TARGET_INDEX>, other_index=<SOURCE_INDEX>
```

or:

```text
region=ID, main_index=<TARGET_INDEX>, other_indexs=[<SOURCE_1>, <SOURCE_2>]
```

use the same merge default flow with these adaptations:

1. Infer pairwise merge when there is one `other_index`, and multi-index merge when there is an `other_indexs` list.
2. Create and run the same read-only Notebook2 validation task under `//Manual Tasks/pipeline/tmp/` unless the user explicitly asked for plan-only.
3. Validate against `MAP:map_poi__index` instead of an HDFS / Hive batch source.
4. Check every referenced index exists and has a non-empty `pp_ids` binding.
5. Check self-merge, duplicate source indexes, and chain conflicts before choosing the sender.
6. Only after the Notebook2 run prints `VALIDATION_RESULT: PASS`, output the concrete sender task and exact payload changes.

When reporting a post-validation merge plan, directly list the concrete sender changes instead
of saying only "prepare the sender":

- target sender task path
- script or resource name if visible in Data Studio
- exact fields / variables / SQL to change, such as `REGION`, `PATH`, `INPUT_SOURCE`,
  `SOURCE_TYPE`, `SQL`, or input table
- exact value for each changed field
- fields to keep unchanged, especially timestamp / `version` logic and producer arguments
- explicit "save only; do not Run" reminder

## Required Reading For Access Work

Before proposing or changing an access onboarding flow, read the relevant files in this order:

1. `docs/modules/access/README.md`
2. `docs/modules/access/agent-usage.md`
3. `docs/modules/access/upstream-overview.md`
4. `docs/modules/access/offline-preprocess.md`
5. `docs/modules/access/kafka-producer.md`
6. `docs/modules/access/coverage-matrix.md`
7. `docs/modules/access/onboarding-spec.md`
8. `docs/modules/access/decision-rules.md`
9. `docs/modules/access/field-contracts.md`
10. `docs/modules/access/source-contracts.md`
11. `docs/modules/access/hot-fix.md`
12. `docs/modules/access/hot-fix-onboarding-spec.md`
13. `docs/modules/access/access-manifest.yaml`
14. `docs/runbooks/access-upstream-operations.md`
15. `docs/modules/access/new-source-checklist.md`
16. `access_tools/README.md`
17. `docs/runbooks/agent-handoff-orchestrator.md`

Notes:

- If the task is not a hot-fix task, still be aware that hot-fix docs exist, but do not force a hot-fix path.
- Read only the subset needed for the current task, but do not skip the files that define onboarding rules and contracts.

## Default Access Onboarding Workflow

When asked to onboard a new data source:

1. If the request provides a raw Hive table, first perform a Data Suite read-only ingestion-readiness analysis. In a Codex desktop/app session, attempt the Chrome Codex extension path before consulting or creating `.agent_handoff` requests. Existing approved handoff files are not evidence that the extension is unavailable and must not be used to skip the extension attempt. When the Chrome Codex extension for the user's currently logged-in Chrome session is available, use it as the default Data Suite execution path. Execute only read-only SQL for table structure, partitions, and sample rows. Do not run any write SQL. Do not use Chrome DevTools MCP or the Codex built-in browser to operate Data Suite, create tasks, log in, or execute SQL. If the Chrome Codex extension path is actually unavailable or the work needs async handoff, create and validate a handoff request or ask the user to provide the same read-only query results.
2. Read `access-manifest.yaml` and `coverage-matrix.md` to understand current `region/source` coverage.
3. Use `decision-rules.md` to decide whether the request needs:
   - a preprocess script,
   - a routine producer,
   - a non-routine producer,
   - a hot-fix flow,
   - or only documentation / validation.
4. Use `source-contracts.md` to choose the closest existing template by `source` and `region`.
5. Use `onboarding-spec.md` and `field-contracts.md` to validate the minimum contract.
6. Check whether the requested `source` is already supported in Java before assuming it can flow through Flink.
7. Explain the intended file changes before editing.
8. Keep edits scoped and reuse existing script patterns whenever possible.
9. After any script, catalog, or coverage change, regenerate and validate the catalog:

```bash
python3 access_tools/generate_access_catalog.py
python3 access_tools/validate_access_catalog.py
```

## Chrome Codex Extension Bootstrap

When a Data Suite / Data Studio / Data Scheduler check or operation is required in a Codex desktop/app session, do not conclude that the Chrome Codex extension is unavailable just because no direct `@chrome` tool is shown. First try the extension-backed browser client through the Node REPL if `mcp__node_repl__js` is available:

```js
const { setupAtlasRuntime } = await import('/Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs');
await setupAtlasRuntime({ globals: globalThis });
globalThis.browser = await agent.browsers.get('extension');
const tabs = await browser.user.openTabs();
```

Then claim the current Data Studio / Data Suite / Scheduler tab from `tabs` with `browser.user.claimTab(...)` and execute only the approved action for the current workflow. If this bootstrap fails because the tool or plugin bundle is missing, then the Chrome Codex extension path is actually unavailable for that session.

Do not use Chrome DevTools MCP or the Codex built-in browser as a fallback for Data Studio,
Data Suite, or Data Scheduler. These tools do not preserve the intended logged-in Chrome
extension workflow and can lead to the wrong execution path.

## Fast Decision Checklist

Use this checklist before editing:

1. Is this routine, non-routine, or hot-fix?
2. Is there already a matching `region/source` path?
3. Can an existing preprocess or producer template be reused?
4. Does the target `source` already exist in Java routing and schema?
5. Does the payload satisfy the required field contract?
6. Will the requested action touch Kafka, HDFS, Spark, or production state?

If any answer is unclear, stop and confirm before choosing a risky path.

## Field Contracts

Preprocess output must include at least:

- `content_str`
- `source`
- `region`
- `grass_date`

Producer Kafka messages must include at least:

- `content_str`
- `source`
- `region`
- `version`

Rules:

- `content_str` must be a JSON string, not a nested JSON object.
- Use uppercase region codes in intermediate data and Kafka messages.
- Use lowercase region codes in preprocess script directories and filenames.

## Source Naming And Java Registration

Prefer established source names from the existing access chain:

- `user`
- `google`
- `google_crawler`
- `spx_driver`
- `foody`
- `stvw`
- `grab_crawler`

For SPX data:

- script filenames may contain `spx`
- the external Kafka `source` should normally be `spx_driver`
- only deviate if the docs or Java routing explicitly say otherwise

For any new or uncertain source name, verify Java support before assuming it will work:

- `src/main/java/com/shopee/map/utils/AccessUtil.java`
  Look for `public static final String Xxx = "xxx";`
- `src/main/java/com/shopee/map/access/Core.java`
  Look for `source.equals(AccessUtil.Xxx)` routing branches
- relevant schema classes under `src/main/java/com/shopee/map/schema/`

If the source is not registered:

- Kafka messages will be dropped by Flink because `Core.processODS` returns `null`
- you must update Java routing first
- the usual minimum is `AccessUtil + Core + optional schema`
- data should not be sent until the Java side is compiled and deployed

## Template Selection

Choose templates conservatively:

- `user`: prefer an existing `*_user_preprocess_insert.py`
- `google`: prefer an existing `*_google_preprocess_insert.py`
- `google_crawler`: prefer same-source templates first; if none exist in the target region, compare against `google` only after confirming the field shape and downstream routing are compatible
- `spx_driver`: choose by both `region` and source because region branches differ
- `foody`: prefer same-source templates and confirm whether the target region already supports `foody`

If the target region lacks that source:

- choose the same source in the most similar region
- call out the assumption explicitly
- do not silently invent a new shape

## Existing Tools: Reuse First

Before creating new scripts, check whether an existing tool already solves the task:

- `rerun_by_pp_id.py`
  Re-extract raw data by `pp_id` list and resend. Supports `--join_key pp_id` or `unique_id`.
- `id_send_access_kafka.py`
  Non-routine sending. Can read directly from Hive or an intermediate layer.
- `id_routine_send_access_kafka.py`
  Routine sending from HDFS intermediate data.
- `hotfix_message_builder.py`
  Build `hot_fix` messages.
- `id_merge_full_table.py`
  Merge the latest full snapshot table.

## Hermes/Codex Data Suite Handoff

When Hermes needs Codex to inspect a Hive table in Data Suite, use the handoff workflow instead of letting Hermes claim it executed browser actions.

- Any access onboarding request that already includes a raw Hive table must complete Data Suite read-only analysis before the final plan.
- In a Codex desktop/app session, first try the Chrome Codex extension against the user's currently logged-in Chrome. Do not treat an existing approved `.agent_handoff` request as a blocker or as proof that the extension path is unavailable.
- If the Chrome Codex extension is available, Codex may execute the read-only Data Suite portion directly through the user's logged-in Chrome session and record the results.
- Use the handoff workflow when the request comes from Hermes, when the work needs async handoff, or when the Chrome Codex extension is unavailable.
- When Codex executes the Data Suite portion directly, use only the Chrome Codex extension controlling the user's logged-in Chrome session. This preserves SSO and internal permissions.
- Do not use Chrome DevTools MCP or the Codex built-in browser to operate Data Suite, create manual tasks, log in, or execute SQL. If the Chrome Codex extension is unavailable, stop and ask the user to run the approved read-only SQL or provide the same results.
- Hermes writes a request JSON under `.agent_handoff/requests/pending/`.
- Validate and route requests with `python3 tools/agent_handoff/orchestrator.py scan`.
- Codex reads approved requests with `python3 tools/agent_handoff/orchestrator.py next --prompt`.
- Codex may execute only approved read-only SQL in Data Suite, normally `DESCRIBE`, `SHOW CREATE TABLE`, `SHOW PARTITIONS`, and `SELECT ... LIMIT 10`.
- Codex writes results to `.agent_handoff/results/` and marks the request done.

See `docs/runbooks/agent-handoff-orchestrator.md` for the request contract and commands.

## Non-Routine Direct Hive Pattern

For temporary or one-time ingestions, the preprocess step can be skipped. The non-routine producer `id_send_access_kafka.py` can read directly from a Hive table and send to Kafka:

```python
SQL = '''
select * from dev_map_poi.tmp_xxx
'''
df = spark.sql(SQL)
df = df.withColumn('content_str', F.to_json(F.struct(df.columns))) \
    .withColumn("region", F.lit("ID")) \
    .withColumn("source", F.lit("source_name")) \
    .withColumn("version", F.lit(date_string)) \
    .select("content_str", "region", "source", "version")
send_df_to_kafka(df, batch_size, send_interval, topic)
```

Use this pattern only when the Hive table already contains the fields expected by the Flink schema, for example `stvw`, `sm`, or `nrw`.

## Safety Rules

Never do the following unless the user explicitly authorizes that specific action:

- run `spark-submit`
- send Kafka data
- trigger production workflows
- write to prod HDFS
- write to prod Kafka

When execution is requested, prefer test flows first:

- Kafka test topic: `map_poi_access_test`
- Kafka prod topic: `map_poi_access`

## Standardization Documentation Depth

For `standardization` documentation work, the default bar is high detail, not summary.

Unless the user explicitly asks for a short version, standardization docs should be as detailed and concrete as possible:

- name the exact classes, functions, branches, and config keys
- show raw fields, canonical keys, and final `PPSchema` targets
- call out rewrite points such as mapping-table updates, zipcode normalization, fmt/pfmt regeneration, and source-specific overrides
- include observable evidence such as trace events, `extra_info` keys, and error codes when relevant

Do not stop at high-level statements like “this source goes through the TH pipeline” when the code can support a more exact explanation.

For non-routine producers:

- inspect the active SQL, HDFS, or parquet read path before running anything
- these scripts often contain commented historical snippets
- confirm the script is pointed at the intended dataset, not an old replay path

## When To Ask First

Ask the user before deciding when:

- raw field semantics are unclear
- source naming differs from established names
- the user has not said whether the source is routine or one-off
- the change may require Java schema or routing updates
- `content_str` shape is not compatible with existing source contracts
- the operation may send data to Kafka or production storage

When asking, make the uncertainty concrete. Prefer:

- what is unclear
- why it matters
- which path would change based on the answer

## Catalog Maintenance

Whenever adding, deleting, moving, or renaming access scripts, refresh and validate the catalog:

```bash
python3 access_tools/generate_access_catalog.py
python3 access_tools/validate_access_catalog.py
```

Then check the generated changes in:

- `docs/modules/access/access-manifest.yaml`
- `docs/modules/access/coverage-matrix.md`

Do not hand-edit generated catalog output unless the generator itself is wrong. Fix the generator or filenames instead.

## Snapshot Merge Confirmation

After every new ingestion or re-ingestion, always ask the user whether to run snapshot merge `id_merge_full_table.py`.

Why:

- merge consolidates intermediate data into the latest full-table partition `map_pipeline_after_preprocess_df`
- merge changes downstream state, so it should never be assumed

## Standardization Work

When the user asks to explain, analyze, debug, or change standardization logic:

1. Read `docs/modules/standardization/README.md`.
2. Read `docs/modules/standardization/agent-usage.md`.
3. Read the routing pages before drawing conclusions:
   - `docs/modules/standardization/flink-pipeline.md`
   - `docs/modules/standardization/flow-diagram.md`
   - `docs/modules/standardization/processing-matrix.md`
4. Then read task-specific pages:
   - `hot-fix.md`
   - `operation.md`
   - `risk.md`
   - `country-*.md`
   - `troubleshooting.md`
5. Use code as the final source of truth if docs and code differ.

### Standardization Expectations

For standardization tasks, your output should usually make these explicit:

- route: which operators the data actually passes through
- branch reason: why it goes to normal, hot-fix, operation, or risk
- special cases: whether `stvw`, `PoiPlatform`, `stat`, `google_crawler`, official zipcode, or country-specific exceptions apply
- impact: which `region / source / messageType` combinations are affected
- validation: how to verify the conclusion in trace, code, or tests

### Standardization Boundaries

Do not claim a standardization route without checking code when the result depends on:

- `messageType`
- `source`
- `region`
- special branches such as `hot-fix`, `operation`, `risk`, or `stvw`

Do not run production-side standardization actions such as:

- writing prod Kafka
- writing prod HBase
- launching or restarting production standardization jobs

unless the user explicitly authorizes the exact action.
