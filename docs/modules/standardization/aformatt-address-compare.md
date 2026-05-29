---
name: aformatt_ddress_compare
description: Use this skill when the user wants to compare original standardized addresses with LLM standardized addresses using a CSV sample file and a Kibana trace URL, then export a detail CSV, summary JSON, and Excel workbook.
---

# Aformatt Address Compare

Use this skill when the user provides:

- a CSV sample file
- a Kibana discover URL
- optionally a `region`
- optionally a time window

The goal is to compare the original standardized address in the sample against the latest LLM standardized address found in Kibana, then export:

- detail CSV
- summary JSON
- Excel workbook

## Required Inputs

The CSV must contain:

- `ods_id`
- `pp_id`
- `raw_address`
- `formatted_address`

Treat:

- `raw_address` as the original raw address from the sample
- `formatted_address` as the old standardized address
- `ods_id` as the exact lookup key for trace search

## Query Rules

Use these filters:

- `producer = standard_module`
- `region = <user-provided region>`
- `version = <user-provided version if present>`
- `ods_id.keyword = <ods_id from CSV>`

Important:

- Always use `ods_id.keyword` for exact matching
- Do not add `message_type = write_event_list` unless the user explicitly requests it
- Use the latest matching trace for each `ods_id`, sorted by `@timestamp desc`
- Prefer the top-level `_source.formatted_address` as the final LLM standardized address
- Also extract top-level `_source.trace_id`

## Time Window Rules

If the user gives:

- `latest`: do not add a time filter
- `now-2h`, `now-1d`, `now-7d`, or another relative window: query that window and take the latest hit
- an absolute start timestamp: use it as `gte` and query up to `now`

If the Kibana URL includes a clear time range and the user does not separately override it, use that time range.

## Cache Hit Rule

Mark `cache_hit = 是` only when the latest matching trace has an `event_list` item whose `msg` contains:

- `hit, skip llm call`

Otherwise:

- if a latest trace exists, set `cache_hit = 否`
- if no trace is found, leave `cache_hit` empty

Do not use `sg_llm_std_cache_hit`, `type`, or `message_type` as the cache-hit source unless the user explicitly changes the rule again.

## Comparison Categories

Each row must be classified into one of:

- `完全一致`
- `格式差异`
- `邮编差异`
- `内容差异`
- `未命中`

### 完全一致

The old standardized address and the LLM standardized address are exactly the same.

### 格式差异

The address content is effectively the same, but formatting differs.

When writing `analysis`:

- do not mix case, punctuation, and abbreviation differences into one vague sentence
- say clearly which side has the issue
- if multiple formatting issues exist, describe them in separate short sentences

### 邮编差异

The address body is the same, but:

- postal code differs
- or the LLM address is missing the postal code

### 内容差异

The addresses differ in order, extra information, POI content, or meaningful address composition.

Typical examples:

- POI name and road order change
- duplicated address fragments
- extra building, estate, or alias information
- clearly different address body

### 未命中

No result is found for the current query scope.

## Output Files

Always export at least:

1. detail CSV
2. summary JSON
3. Excel workbook

The detail CSV should include:

- `ods_id`
- `pp_id`
- `raw_address`
- `old_formatted_address`
- `llm_formatted_address`
- `trace_id`
- `cache_hit`
- `llm_timestamp`
- `llm_region`
- `llm_pp_id`
- `llm_hit_count`
- `comparison_result`
- `analysis`

## Workflow

1. Confirm the sample file path, Kibana URL, region, version, time window, and output directory.
2. Read the CSV and collect `ods_id`, `pp_id`, `raw_address`, and `formatted_address`.
3. Batch query Kibana by `ods_id.keyword`.
4. For each `ods_id`, take the latest matching trace.
5. Extract `formatted_address`, `trace_id`, `@timestamp`, `region`, `pp_id`, hit count, and cache-hit status.
6. Compare old vs. LLM standardized addresses and assign category plus Chinese analysis.
7. Export detail CSV, summary JSON, and Excel workbook.

## Execution Notes

- The user may provide a Kibana discover URL mainly as context for index, filters, version, and time range. Do not mechanically reuse every parameter in the URL.
- If the user provides a new CSV and URL but omits region, infer it only when the surrounding context is strong enough; otherwise ask briefly.
- Prefer existing local scripts when available rather than rewriting the workflow each time.
- Keep outputs in a dated or versioned folder to avoid overwriting previous runs unless the user explicitly wants a rerun in place.
