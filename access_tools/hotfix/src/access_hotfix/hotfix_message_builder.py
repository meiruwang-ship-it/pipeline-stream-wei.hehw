#!/usr/bin/env python3
"""Build validated hot_fix Kafka messages from raw JSONL input.

Supports several common modes out of the box:
- update
- delete
- address_std
- data_mining

You can still customize `build_payload_from_raw` for project-specific fields.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


VALID_FIX_TYPES = {0, 1, 2}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        required=True,
        choices=["update", "delete", "address_std", "data_mining", "custom"],
        help="hot_fix payload mode",
    )
    parser.add_argument("--region", required=True, help="Target region, e.g. TH/ID")
    parser.add_argument("--version", required=True, help="Version string for access trace/debug")
    parser.add_argument("--input", required=True, help="Raw input JSONL file")
    parser.add_argument("--success-output", required=True, help="Validated hot_fix JSONL output")
    parser.add_argument("--failure-output", required=True, help="Rejected JSONL output")
    return parser.parse_args()


def build_payload_from_raw(raw: dict[str, Any], region: str, mode: str) -> dict[str, Any]:
    """Map raw record to HotFixOdsSchema-like payload."""
    if mode == "update":
        return build_update_payload(raw)
    if mode == "delete":
        return build_delete_payload(raw)
    if mode == "address_std":
        return build_address_std_payload(raw)
    if mode == "data_mining":
        return build_data_mining_payload(raw)
    return build_custom_payload(raw, region)


def build_update_payload(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "index_id": raw.get("index_id", ""),
        "fix_type": raw.get("fix_type", 1),
        "id_info": raw.get("id_info"),
        "hotfix_info": raw.get("hotfix_info", {}),
        "location_info": None,
        "address_info": None,
        "pp_info": None,
        "polygon": None,
        "polygon_data": None,
    }


def build_delete_payload(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "index_id": raw.get("index_id", ""),
        "fix_type": raw.get("fix_type", 2),
        "id_info": raw.get("id_info"),
        "hotfix_info": raw.get("hotfix_info"),
        "location_info": None,
        "address_info": None,
        "pp_info": None,
        "polygon": None,
        "polygon_data": None,
    }


def build_address_std_payload(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "index_id": raw.get("index_id", raw.get("address_info", {}).get("index_id", "")),
        # address_std via hotfix is typically an update-like action.
        "fix_type": raw.get("fix_type", 1),
        "id_info": raw.get("id_info"),
        "hotfix_info": None,
        "location_info": None,
        "address_info": raw.get("address_info", {
            "index_id": raw.get("index_id", ""),
            "admin_division_1": raw.get("admin_division_1"),
            "admin_division_2": raw.get("admin_division_2"),
            "admin_division_3": raw.get("admin_division_3"),
            "zipcode": raw.get("zipcode"),
            "confidence": raw.get("confidence", 99),
            "is_need_distribute": raw.get("is_need_distribute"),
        }),
        "pp_info": None,
        "polygon": None,
        "polygon_data": None,
    }


def build_data_mining_payload(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "index_id": raw.get("index_id", raw.get("location_info", {}).get("index_id", "")),
        # data_mining via hotfix is typically an update-like action.
        "fix_type": raw.get("fix_type", 1),
        "id_info": raw.get("id_info"),
        "hotfix_info": None,
        "location_info": raw.get("location_info", {
            "index_id": raw.get("index_id", ""),
            "lat": raw.get("lat"),
            "lon": raw.get("lon"),
            "confidence": raw.get("confidence", 99),
        }),
        "address_info": None,
        "pp_info": None,
        "polygon": None,
        "polygon_data": None,
    }


def build_custom_payload(raw: dict[str, Any], region: str) -> dict[str, Any]:
    """Replace this function with your real field mapping if built-in modes do not fit."""
    payload = {
        "index_id": raw.get("index_id", ""),
        "fix_type": raw.get("fix_type"),
        "id_info": raw.get("id_info"),
        "hotfix_info": raw.get("hotfix_info"),
        "location_info": raw.get("location_info"),
        "address_info": raw.get("address_info"),
        "pp_info": raw.get("pp_info"),
        "polygon": raw.get("polygon"),
        "polygon_data": raw.get("polygon_data"),
    }
    return payload


def validate_payload(payload: dict[str, Any]) -> list[str]:
    errors: list[str] = []

    fix_type = payload.get("fix_type")
    if fix_type not in VALID_FIX_TYPES:
        errors.append("invalid_fix_type")

    active_blocks = [
        name
        for name in [
            "hotfix_info",
            "location_info",
            "address_info",
            "pp_info",
            "polygon",
            "polygon_data",
        ]
        if payload.get(name)
    ]
    if not active_blocks and fix_type != 2:
        errors.append("no_active_hotfix_block")

    if fix_type in {1, 2} and not payload.get("index_id"):
        errors.append("missing_index_id_for_update_or_delete")

    if payload.get("polygon") and not nested_value(payload, "id_info", "pp_id"):
        errors.append("missing_id_info_pp_id_for_polygon")

    if payload.get("polygon_data") and not nested_value(payload, "id_info", "pp_id"):
        errors.append("missing_id_info_pp_id_for_polygon_data")

    if payload.get("location_info"):
        if not nested_value(payload, "location_info", "index_id"):
            errors.append("missing_location_info_index_id")
        if nested_value(payload, "location_info", "lat") is None:
            errors.append("missing_location_info_lat")
        if nested_value(payload, "location_info", "lon") is None:
            errors.append("missing_location_info_lon")

    if payload.get("address_info") and not nested_value(payload, "address_info", "index_id"):
        errors.append("missing_address_info_index_id")

    if payload.get("hotfix_info") is not None and not isinstance(payload.get("hotfix_info"), dict):
        errors.append("hotfix_info_must_be_object")

    return errors


def nested_value(obj: dict[str, Any], *keys: str) -> Any:
    cur: Any = obj
    for key in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return cur


def build_outer_message(region: str, version: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "source": "hot_fix",
        "region": region,
        "version": version,
        "content_str": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
    }


def process_file(input_path: Path, success_path: Path, failure_path: Path, region: str, version: str, mode: str) -> tuple[int, int]:
    success_count = 0
    failure_count = 0

    with input_path.open("r", encoding="utf-8") as fin, \
            success_path.open("w", encoding="utf-8") as success_out, \
            failure_path.open("w", encoding="utf-8") as failure_out:
        for line_no, line in enumerate(fin, start=1):
            text = line.strip()
            if not text:
                continue

            try:
                raw = json.loads(text)
            except json.JSONDecodeError as exc:
                failure_out.write(json.dumps({
                    "line_no": line_no,
                    "error_codes": ["invalid_input_json"],
                    "raw_line": text,
                    "detail": str(exc),
                }, ensure_ascii=False) + "\n")
                failure_count += 1
                continue

            payload = build_payload_from_raw(raw, region, mode)
            errors = validate_payload(payload)
            if errors:
                failure_out.write(json.dumps({
                    "line_no": line_no,
                    "mode": mode,
                    "error_codes": errors,
                    "raw_record": raw,
                    "payload_preview": payload,
                }, ensure_ascii=False) + "\n")
                failure_count += 1
                continue

            outer = build_outer_message(region, version, payload)
            success_out.write(json.dumps(outer, ensure_ascii=False) + "\n")
            success_count += 1

    return success_count, failure_count


def main() -> None:
    args = parse_args()
    success_count, failure_count = process_file(
        input_path=Path(args.input),
        success_path=Path(args.success_output),
        failure_path=Path(args.failure_output),
        region=args.region,
        version=args.version,
        mode=args.mode,
    )
    print(f"hot_fix mode={args.mode} success={success_count} failure={failure_count}")


if __name__ == "__main__":
    main()
