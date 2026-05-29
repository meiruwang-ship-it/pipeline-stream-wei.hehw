#!/usr/bin/env python3
"""Validate access docs/catalog consistency without external dependencies."""

from __future__ import annotations

import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "docs/modules/access/access-manifest.yaml"
COVERAGE = ROOT / "docs/modules/access/coverage-matrix.md"
README = ROOT / "docs/modules/access/README.md"
GENERATOR = ROOT / "access_tools/generate_access_catalog.py"


def load_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def extract_manifest_paths(text: str) -> list[str]:
    paths: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if ": " not in line:
            continue
        _, value = line.split(": ", 1)
        value = value.strip().strip('"')
        if value.startswith("access_tools/"):
            paths.append(value)
    return paths


def extract_markdown_links(text: str) -> list[str]:
    return re.findall(r"\[[^\]]+\]\((/Users/[^)]+)\)", text)


def main() -> int:
    errors: list[str] = []
    warnings: list[str] = []

    if not MANIFEST.exists():
        errors.append(f"Missing manifest: {MANIFEST}")
        print_report(errors, warnings)
        return 1

    manifest_text = load_text(MANIFEST)
    manifest_paths = extract_manifest_paths(manifest_text)

    if not manifest_paths:
        errors.append("No access_tools paths found in manifest.")

    for rel_path in manifest_paths:
        abs_path = ROOT / rel_path
        if not abs_path.exists():
            errors.append(f"Manifest path does not exist: {rel_path}")

    coverage_text = load_text(COVERAGE) if COVERAGE.exists() else ""
    for region in ["BR", "ID", "MY", "PH", "SG", "TH", "TW", "VN"]:
        if region not in manifest_text:
            errors.append(f"Region missing from manifest: {region}")
        if COVERAGE.exists() and region not in coverage_text:
            warnings.append(f"Region not mentioned in coverage matrix: {region}")

    if README.exists():
        readme_text = load_text(README)
        for required in [
            "coverage-matrix.md",
            "onboarding-spec.md",
            "decision-rules.md",
            "field-contracts.md",
            "source-contracts.md",
            "examples.md",
            "access-manifest.yaml",
        ]:
            if required not in readme_text:
                errors.append(f"README is missing link/reference to: {required}")

    if not GENERATOR.exists():
        errors.append("Missing generator script: access_tools/generate_access_catalog.py")

    for doc in [README, COVERAGE]:
        if not doc.exists():
            continue
        doc_text = load_text(doc)
        for match in re.findall(r"`(access_tools/[^`]+\\.py)`", doc_text):
            if not (ROOT / match).exists():
                errors.append(f"Doc references missing script: {match} in {doc.relative_to(ROOT)}")

    print_report(errors, warnings)
    return 1 if errors else 0


def print_report(errors: list[str], warnings: list[str]) -> None:
    if not errors and not warnings:
        print("OK: access catalog/doc consistency checks passed.")
        return

    if errors:
        print("Errors:")
        for item in errors:
            print(f"- {item}")

    if warnings:
        print("Warnings:")
        for item in warnings:
            print(f"- {item}")


if __name__ == "__main__":
    sys.exit(main())
