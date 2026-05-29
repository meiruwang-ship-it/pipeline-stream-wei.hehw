---
name: kibana_index_address
description: Use when the user asks to analyze Kibana Discover index data for repeated or duplicate addresses, especially when checking whether address.formatted_address maps to one or multiple Elasticsearch _id values, and when the work should produce CSV, XLSX, and JSON result files.
---

# Kibana Index Address

Use this skill when the task is to inspect Kibana Discover data for repeated `address.formatted_address` values and analyze whether one address maps to one or multiple Elasticsearch `_id` values.

## Inputs

Expect the user to provide:

- A Kibana Discover URL
- Optional time-window requirements
- Optional clarification on whether to keep only multi-`_id` rows or include all address groups

If the user does not specify otherwise, use the latest agreed workflow in the workspace:

- Skill reference playbook: `/Users/meiru.wang/Documents/map_pipeline/docs/kibana_same_address_diff_index_playbook.md`
- Analysis script: `/Users/meiru.wang/Documents/map_pipeline/scripts/analyze_same_address_diff_docid.py`
- Default output directory: `/Users/meiru.wang/Documents/map_pipeline/outputs/kibana_same_address_diff_id/`

## Workflow

1. Read the playbook at `/Users/meiru.wang/Documents/map_pipeline/docs/kibana_same_address_diff_index_playbook.md`.
2. Confirm the Discover URL points to the intended data view and that `_id` plus `address.formatted_address` are the key fields.
3. Check the current live document count for the target Elasticsearch index before full analysis.
4. Run `/Users/meiru.wang/Documents/map_pipeline/scripts/analyze_same_address_diff_docid.py` against the latest Kibana URL.
5. If the dataset is larger than a single page, use the script's full pagination path and do not rely on partial fetches.
6. Generate these deliverables in `/Users/meiru.wang/Documents/map_pipeline/outputs/kibana_same_address_diff_id/`:
   - One detail CSV
   - One summary JSON
   - One summary XLSX
7. Remove extra intermediate result files such as temporary Markdown summaries if the user wants only the final three analysis artifacts.

## Output Expectations

The final result set should usually include:

- `same_address_diff_doc_id_detail_<timestamp>.csv`
- `same_address_diff_doc_id_summary_<timestamp>.json`
- `same_address_diff_doc_id_summary_<timestamp>.xlsx`

Unless the user explicitly asks for duplicate-only output, prefer the newer counting mode that keeps all address groups and marks whether each group is multi-`_id`.

## Reporting Guidance

When summarizing results for the user, report at least:

- Total document count
- Total address group count
- Single-`_id` address group count
- Multi-`_id` address group count
- Multi-`_id` document count
- Maximum distinct `_id` count seen for one address

Always call out any data limitations, especially:

- The Discover URL time window may not be enforceable if the index lacks a usable time field.
- Live counts can change between runs.
- Empty or changed live data should be stated explicitly instead of silently reusing stale conclusions.
