#!/usr/bin/env python3
"""Validate Data Suite Presto handoff requests before Codex executes them."""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any


EXPECTED_TASK_TYPE = "datasuite_presto_readonly_check"
DEFAULT_TARGET_URL = "https://datasuite.shopee.io/studio"
DEFAULT_FOLDER = "Manual Tasks/wei.hehw/hermes/"

FORBIDDEN_KEYWORDS = (
    "ALTER",
    "CALL",
    "CREATE",
    "DELETE",
    "DROP",
    "EXECUTE",
    "GRANT",
    "INSERT",
    "MERGE",
    "OVERWRITE",
    "REFRESH",
    "REPLACE",
    "REVOKE",
    "TRUNCATE",
    "UPDATE",
)

TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){1,2}$")
TASK_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{2,127}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass
class ValidationResult:
    ok: bool
    errors: list[str]
    warnings: list[str]


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError("request must be a JSON object")
    return data


def _normalize_identifier(value: str) -> str:
    return value.strip().strip(";").replace("`", "").lower()


def _strip_sql_comments(sql: str) -> str:
    without_block = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    return re.sub(r"--.*?$", " ", without_block, flags=re.MULTILINE)


def _sql_keyword_text(sql: str) -> str:
    return re.sub(r"\s+", " ", _strip_sql_comments(sql)).strip()


def _extract_queries(data: dict[str, Any]) -> list[tuple[str, str]]:
    queries = data.get("queries")
    if not isinstance(queries, list) or not queries:
        return []

    extracted: list[tuple[str, str]] = []
    for idx, item in enumerate(queries, start=1):
        if isinstance(item, str):
            name = f"query_{idx}"
            sql = item
        elif isinstance(item, dict):
            name_value = item.get("name", f"query_{idx}")
            sql_value = item.get("sql")
            if not isinstance(name_value, str) or not isinstance(sql_value, str):
                extracted.append((f"query_{idx}", ""))
                continue
            name = name_value
            sql = sql_value
        else:
            extracted.append((f"query_{idx}", ""))
            continue
        extracted.append((name, sql))
    return extracted


def _validate_sql(
    *,
    name: str,
    sql: str,
    table_name: str,
    region: str | None,
    grass_date: str,
) -> list[str]:
    errors: list[str] = []
    clean = _sql_keyword_text(sql)
    upper = clean.upper()
    table_norm = _normalize_identifier(table_name)

    if not clean:
        return [f"{name}: sql is empty or invalid"]

    raw_statement_count = [part.strip() for part in clean.split(";") if part.strip()]
    if len(raw_statement_count) > 1:
        errors.append(f"{name}: only one SQL statement is allowed per query item")

    for keyword in FORBIDDEN_KEYWORDS:
        if re.search(rf"\b{keyword}\b", upper):
            errors.append(f"{name}: forbidden keyword {keyword}")

    if upper.startswith("DESCRIBE "):
        if table_norm not in _normalize_identifier(clean):
            errors.append(f"{name}: DESCRIBE must target table_name {table_name}")
        return errors

    if upper.startswith("SELECT "):
        if table_norm not in _normalize_identifier(clean):
            errors.append(f"{name}: SELECT must read from table_name {table_name}")
        if not re.search(r"\bLIMIT\s+\d+\b", upper):
            errors.append(f"{name}: SELECT must include a numeric LIMIT")
        if "GRASS_DATE" not in upper:
            errors.append(f"{name}: SELECT must include grass_date partition filter")
        if grass_date not in clean:
            errors.append(f"{name}: SELECT must include grass_date value {grass_date}")
        if region and "REGION" not in upper:
            errors.append(f"{name}: SELECT must include region partition filter")
        if region and region.upper() not in upper:
            errors.append(f"{name}: SELECT must include region value {region}")
        return errors

    errors.append(f"{name}: SQL must start with DESCRIBE or SELECT")
    return errors


def validate_request(data: dict[str, Any]) -> ValidationResult:
    errors: list[str] = []
    warnings: list[str] = []

    task_type = data.get("task_type")
    if task_type != EXPECTED_TASK_TYPE:
        errors.append(f"task_type must be {EXPECTED_TASK_TYPE}")

    target_url = data.get("target_url")
    if target_url != DEFAULT_TARGET_URL:
        errors.append(f"target_url must be {DEFAULT_TARGET_URL}")

    folder = data.get("folder")
    if folder != DEFAULT_FOLDER:
        errors.append(f"folder must be {DEFAULT_FOLDER}")

    task_name = data.get("task_name")
    if not isinstance(task_name, str) or not TASK_NAME_RE.match(task_name):
        errors.append("task_name must use only letters, digits, dot, dash, and underscore")

    table_name = data.get("table_name")
    if not isinstance(table_name, str) or not TABLE_RE.match(table_name):
        errors.append("table_name must look like database.table or catalog.database.table")

    region_value = data.get("region")
    region = None
    if region_value is not None:
        if not isinstance(region_value, str) or not region_value or region_value != region_value.upper():
            errors.append("region must be an uppercase string when provided")
        else:
            region = region_value

    grass_date = data.get("grass_date")
    if not isinstance(grass_date, str) or not DATE_RE.match(grass_date):
        errors.append("grass_date must use YYYY-MM-DD")

    sample_limit = data.get("sample_limit")
    if not isinstance(sample_limit, int) or not 1 <= sample_limit <= 1000:
        errors.append("sample_limit must be an integer from 1 to 1000")

    allow_execute = data.get("allow_execute")
    if allow_execute is not True:
        warnings.append("allow_execute is not true; Codex should create/fill the task but not run it")

    queries = _extract_queries(data)
    if not queries:
        errors.append("queries must be a non-empty list of SQL strings or {name, sql} objects")

    if isinstance(table_name, str) and isinstance(grass_date, str):
        for name, sql in queries:
            errors.extend(
                _validate_sql(
                    name=name,
                    sql=sql,
                    table_name=table_name,
                    region=region,
                    grass_date=grass_date,
                )
            )

    return ValidationResult(ok=not errors, errors=errors, warnings=warnings)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate a Data Suite Presto handoff request.")
    parser.add_argument("request", type=Path)
    parser.add_argument("--json", action="store_true", help="Print machine-readable validation output.")
    args = parser.parse_args(argv)

    try:
        data = _load_json(args.request)
        result = validate_request(data)
    except Exception as exc:  # noqa: BLE001
        result = ValidationResult(ok=False, errors=[str(exc)], warnings=[])

    payload = {
        "ok": result.ok,
        "errors": result.errors,
        "warnings": result.warnings,
    }
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        status = "OK" if result.ok else "FAILED"
        print(f"validation: {status}")
        for warning in result.warnings:
            print(f"warning: {warning}")
        for error in result.errors:
            print(f"error: {error}")

    return 0 if result.ok else 1


if __name__ == "__main__":
    sys.exit(main())
