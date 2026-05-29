#!/usr/bin/env python3
"""Generate access manifest and coverage matrix from repo state."""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from pathlib import Path
import re


ROOT = Path(__file__).resolve().parent.parent
PREPROCESS_ROOT = ROOT / "access_tools/preprocess/src/access_preprocess"
PRODUCER_ROOT = ROOT / "access_tools/producer/src/access_producer"
MANIFEST_PATH = ROOT / "docs/modules/access/access-manifest.yaml"
COVERAGE_PATH = ROOT / "docs/modules/access/coverage-matrix.md"

REGIONS = ["BR", "ID", "MY", "PH", "SG", "TH", "TW", "VN"]
SOURCE_ORDER = ["user", "google", "spx_driver", "foody"]
SOURCE_DISPLAY = {"user": "user", "google": "google", "spx_driver": "spx", "foody": "foody"}
EXCLUDED_PREPROCESS_SOURCES = {"hot_fix"}
ROUTINE_MISSING_NOTES = {
    "SG": "No routine producer currently present",
    "TW": "No routine producer currently present",
}
PREPROCESS_MISSING_NOTES = {
    "SG": "No preprocess script currently present",
    "TW": "No preprocess script currently present",
}


def rel(path: Path) -> str:
    return str(path.relative_to(ROOT))


def discover_preprocess() -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {region: {} for region in REGIONS}
    pattern = re.compile(r"^(?P<region>[a-z]{2})_(?P<source>.+)_preprocess_insert\.py$")
    for path in sorted(PREPROCESS_ROOT.glob("*/*.py")):
        match = pattern.match(path.name)
        if not match:
            continue
        region = match.group("region").upper()
        if region not in result:
            continue
        raw_source = match.group("source")
        source = "spx_driver" if raw_source == "spx" else raw_source
        if source in EXCLUDED_PREPROCESS_SOURCES:
            continue
        result[region][source] = rel(path)
    return result


def discover_producers() -> tuple[dict[str, str], dict[str, str]]:
    routine: dict[str, str] = {}
    non_routine: dict[str, str] = {}

    routine_pattern = re.compile(r"^(?P<region>[a-z]{2})_routine_send_access_kafka\.py$")
    for path in sorted((PRODUCER_ROOT / "routine").glob("*.py")):
        match = routine_pattern.match(path.name)
        if match:
            routine[match.group("region").upper()] = rel(path)

    non_pattern = re.compile(r"^(?P<region>[a-z]{2})_send_access_kafka\.py$")
    for path in sorted((PRODUCER_ROOT / "non_routine").glob("*.py")):
        match = non_pattern.match(path.name)
        if match:
            non_routine[match.group("region").upper()] = rel(path)

    return routine, non_routine


def build_manifest(preprocess: dict[str, dict[str, str]], routine: dict[str, str], non_routine: dict[str, str]) -> str:
    lines: list[str] = []
    lines.extend(
        [
            "version: 1",
            f'generated_from_repo_state: "{date.today().isoformat()}"',
            "intermediate_layer:",
            '  path_template: "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=<REGION>/source=<SOURCE>/grass_date=<DATE>"',
            "  required_fields:",
            "    - content_str",
            "    - source",
            "    - region",
            "    - grass_date",
            "  optional_fields:",
            "    - full_raw_address",
            "    - unique_id",
            "kafka:",
            "  test_topic: map_poi_access_test",
            "  prod_topic: map_poi_access",
            "producer_modes:",
            "  routine:",
            '    description: "Formal scheduled producer for recurring sends"',
            "  non_routine:",
            '    description: "Ad-hoc or special replay / repair producer"',
            "regions:",
        ]
    )

    for region in REGIONS:
        lines.append(f"  {region}:")
        region_pre = preprocess.get(region, {})
        if region_pre:
            lines.append("    preprocess:")
            for source in SOURCE_ORDER:
                if source in region_pre:
                    lines.append(f"      {source}: {region_pre[source]}")
        else:
            lines.append("    preprocess: {}")

        producer_lines = []
        if region in routine:
            producer_lines.append(f"      routine: {routine[region]}")
        if region in non_routine:
            producer_lines.append(f"      non_routine: {non_routine[region]}")
        if producer_lines:
            lines.append("    producer:")
            lines.extend(producer_lines)
        else:
            lines.append("    producer: {}")

        formal = region in routine and bool(region_pre)
        lines.append("    status:")
        lines.append(f"      formal_pipeline: {'true' if formal else 'false'}")

        notes = []
        if region in {"BR", "PH"} and "foody" not in region_pre:
            notes.append("No foody preprocess currently present")
        if region in PREPROCESS_MISSING_NOTES and not region_pre:
            notes.append(PREPROCESS_MISSING_NOTES[region])
        if region in ROUTINE_MISSING_NOTES and region not in routine:
            notes.append(ROUTINE_MISSING_NOTES[region])
        if notes:
            lines.append("      notes:")
            for note in notes:
                lines.append(f'        - "{note}"')

    return "\n".join(lines) + "\n"


def build_coverage(preprocess: dict[str, dict[str, str]], routine: dict[str, str], non_routine: dict[str, str]) -> str:
    lines: list[str] = [
        "# Access Coverage Matrix",
        "",
        "## Purpose",
        "汇总 `access` 上游接入链路当前已落地的脚本覆盖情况，帮助快速识别哪些国家和 source 已支持，哪些还缺失。",
        "",
        "## Scope",
        "覆盖：",
        "- 离线预处理脚本",
        "- Kafka producer 脚本",
        "- routine / non-routine 差异",
        "",
        "不覆盖：",
        "- Java/Flink `access` 主链路",
        "- `standardization` 国家处理细节",
        "",
        "## Region Coverage",
        "",
        "| Region | Preprocess | Routine Producer | Non-Routine Producer | Notes |",
        "| --- | --- | --- | --- | --- |",
    ]

    for region in REGIONS:
        region_pre = preprocess.get(region, {})
        pre_yes = "Yes" if region_pre else "No"
        routine_yes = "Yes" if region in routine else "No"
        non_yes = "Yes" if region in non_routine else "No"
        if region_pre:
            sources = "/".join(sorted(SOURCE_DISPLAY[s] for s in region_pre))
            note = f"preprocess 有 `{sources}`"
        elif region in non_routine:
            note = f"当前只看到 `{Path(non_routine[region]).name}`"
        else:
            note = ""
        lines.append(f"| `{region}` | {pre_yes} | {routine_yes} | {non_yes} | {note} |")

    lines.extend(
        [
            "",
            "## Preprocess Coverage By Region And Source",
            "",
            "| Region | `user` | `google` | `spx` | `foody` |",
            "| --- | --- | --- | --- | --- |",
        ]
    )
    for region in REGIONS:
        region_pre = preprocess.get(region, {})
        vals = []
        for source in SOURCE_ORDER:
            vals.append("Yes" if source in region_pre else "No")
        lines.append(f"| `{region}` | {vals[0]} | {vals[1]} | {vals[2]} | {vals[3]} |")

    lines.extend(["", "## Routine Producer Coverage"])
    for region in REGIONS:
        if region in routine:
            lines.append(f"- `{Path(routine[region]).name}`")
    missing_routine = [region for region in REGIONS if region not in routine]
    lines.extend(["", "缺失："])
    for region in missing_routine:
        lines.append(f"- `{region}`")

    lines.extend(["", "## Non-Routine Producer Coverage"])
    for region in REGIONS:
        if region in non_routine:
            lines.append(f"- `{Path(non_routine[region]).name}`")

    lines.extend(
        [
            "",
            "## Naming Notes",
            "当前已知的明显命名问题已经清理，后续新增脚本建议统一遵循：",
            "- `<region>_<source>_preprocess_insert.py`",
            "- `<region>_routine_send_access_kafka.py`",
            "- `<region>_send_access_kafka.py`",
            "",
            "## Gap Summary",
            "- `SG` 和 `TW` 目前没有看到 preprocess 脚本目录内的正式实现",
            "- `SG` 和 `TW` 目前没有看到 routine producer",
            "- `BR` 和 `PH` 的 preprocess 未覆盖 `foody`",
            "",
            "## Suggested Next Actions",
            "1. 先确认 `SG` / `TW` 是否本来就不走 preprocess，而是只做专题或临时投递。",
            "2. 如果 `SG` / `TW` 需要纳入例行接入，优先补 `routine producer`。",
            "3. 如果后续脚本还会继续增长，建议补一层 manifest 或统一入口，避免继续靠文件名发现能力。",
            "",
            "## Related Code",
            "- `access_tools/preprocess/src/access_preprocess`",
            "- `access_tools/producer/src/access_producer/routine`",
            "- `access_tools/producer/src/access_producer/non_routine`",
        ]
    )
    return "\n".join(lines) + "\n"


def main() -> int:
    preprocess = discover_preprocess()
    routine, non_routine = discover_producers()
    MANIFEST_PATH.write_text(build_manifest(preprocess, routine, non_routine), encoding="utf-8")
    COVERAGE_PATH.write_text(build_coverage(preprocess, routine, non_routine), encoding="utf-8")
    print(f"Updated {MANIFEST_PATH.relative_to(ROOT)}")
    print(f"Updated {COVERAGE_PATH.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
