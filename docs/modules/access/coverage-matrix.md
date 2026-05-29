# Access Coverage Matrix

## Purpose
汇总 `access` 上游接入链路当前已落地的脚本覆盖情况，帮助快速识别哪些国家和 source 已支持，哪些还缺失。

## Scope
覆盖：
- 离线预处理脚本
- Kafka producer 脚本
- routine / non-routine 差异

不覆盖：
- Java/Flink `access` 主链路
- `standardization` 国家处理细节

## Region Coverage

| Region | Preprocess | Routine Producer | Non-Routine Producer | Notes |
| --- | --- | --- | --- | --- |
| `BR` | Yes | Yes | Yes | preprocess 有 `google/spx/user` |
| `ID` | Yes | Yes | Yes | preprocess 有 `foody/google/spx/user` |
| `MY` | Yes | Yes | Yes | preprocess 有 `foody/google/spx/user` |
| `PH` | Yes | Yes | Yes | preprocess 有 `google/spx/user` |
| `SG` | No | No | Yes | 当前只看到 `sg_send_access_kafka.py` |
| `TH` | Yes | Yes | Yes | preprocess 有 `foody/google/spx/user` |
| `TW` | No | No | Yes | 当前只看到 `tw_send_access_kafka.py` |
| `VN` | Yes | Yes | Yes | preprocess 有 `foody/google/spx/user` |

## Preprocess Coverage By Region And Source

| Region | `user` | `google` | `spx` | `foody` |
| --- | --- | --- | --- | --- |
| `BR` | Yes | Yes | Yes | No |
| `ID` | Yes | Yes | Yes | Yes |
| `MY` | Yes | Yes | Yes | Yes |
| `PH` | Yes | Yes | Yes | No |
| `SG` | No | No | No | No |
| `TH` | Yes | Yes | Yes | Yes |
| `TW` | No | No | No | No |
| `VN` | Yes | Yes | Yes | Yes |

## Routine Producer Coverage
- `br_routine_send_access_kafka.py`
- `id_routine_send_access_kafka.py`
- `my_routine_send_access_kafka.py`
- `ph_routine_send_access_kafka.py`
- `th_routine_send_access_kafka.py`
- `vn_routine_send_access_kafka.py`

缺失：
- `SG`
- `TW`

## Non-Routine Producer Coverage
- `br_send_access_kafka.py`
- `id_send_access_kafka.py`
- `my_send_access_kafka.py`
- `ph_send_access_kafka.py`
- `sg_send_access_kafka.py`
- `th_send_access_kafka.py`
- `tw_send_access_kafka.py`
- `vn_send_access_kafka.py`

## Naming Notes
当前已知的明显命名问题已经清理，后续新增脚本建议统一遵循：
- `<region>_<source>_preprocess_insert.py`
- `<region>_routine_send_access_kafka.py`
- `<region>_send_access_kafka.py`

## Gap Summary
- `SG` 和 `TW` 目前没有看到 preprocess 脚本目录内的正式实现
- `SG` 和 `TW` 目前没有看到 routine producer
- `BR` 和 `PH` 的 preprocess 未覆盖 `foody`

## Suggested Next Actions
1. 先确认 `SG` / `TW` 是否本来就不走 preprocess，而是只做专题或临时投递。
2. 如果 `SG` / `TW` 需要纳入例行接入，优先补 `routine producer`。
3. 如果后续脚本还会继续增长，建议补一层 manifest 或统一入口，避免继续靠文件名发现能力。

## Related Code
- `access_tools/preprocess/src/access_preprocess`
- `access_tools/producer/src/access_producer/routine`
- `access_tools/producer/src/access_producer/non_routine`
