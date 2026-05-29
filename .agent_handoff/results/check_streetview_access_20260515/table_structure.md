# check_streetview_access_20260515 表结构结果

## Data Suite Task

- Folder: `Manual Tasks/wei.hehw/hermes/`
- Task: `check_streetview_access_20260515`
- Table: `dev_map_poi.tmp_vincent_streetview_online_version_202603013`
- Executor: Codex in-app browser
- Check date: `2026-05-15`

## DESCRIBE SQL

```sql
DESCRIBE dev_map_poi.tmp_vincent_streetview_online_version_202603013;
```

## DESCRIBE Result

| Column | Type | Extra | Comment |
| --- | --- | --- | --- |
| `unique_id` | `varchar` |  |  |
| `index_id` | `varchar` |  |  |
| `pp_schema` | Data Suite visible result did not render type |  |  |

Notes:
- `DESCRIBE` succeeded and returned 3 rows.
- Data Suite showed successful fetch times around `2026-05-15 10:10` and `10:12` UTC+8.
- The table does not expose `grass_date` in the visible schema.

## Sample SQL Attempts

```sql
SELECT *
FROM dev_map_poi.tmp_vincent_streetview_online_version_202603013
WHERE grass_date = '2026-03-13'
LIMIT 10;
```

Result:
- Failed because `grass_date` is not a column.
- Error class observed: `PRESTO_COLUMN_NOT_FOUND`.
- Error detail observed: `Column 'grass_date' cannot be resolved`.

Authorized retry without `grass_date`:

```sql
SELECT *
FROM dev_map_poi.tmp_vincent_streetview_online_version_202603013
LIMIT 10;
```

Result:
- Submitted at `2026-05-15 10:15:38` UTC+8.
- Syntax and table access check succeeded.
- Data Suite still showed `Waiting...` during the observation window.
- No `Result [3]` tab was available when Codex stopped polling, so no sample rows were copied.
