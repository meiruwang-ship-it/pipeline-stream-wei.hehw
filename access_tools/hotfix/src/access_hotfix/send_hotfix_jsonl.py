#!/usr/bin/env python3
"""Send built hot_fix JSONL messages to Kafka, or dry-run validate them."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Built hot_fix JSONL file")
    parser.add_argument("--topic", default="map_poi_access_test", help="Kafka topic")
    parser.add_argument("--bootstrap-servers", default="", help="Comma-separated Kafka bootstrap servers")
    parser.add_argument("--dry-run", action="store_true", help="Validate and print summary without sending")
    parser.add_argument("--limit", type=int, default=0, help="Optional max number of messages to process")
    return parser.parse_args()


def load_messages(path: Path, limit: int) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fin:
        for line_no, line in enumerate(fin, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                payload = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON at line {line_no}: {exc}") from exc
            messages.append(payload)
            if limit and len(messages) >= limit:
                break
    return messages


def validate_outer_message(msg: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if msg.get("source") != "hot_fix":
        errors.append("source_must_be_hot_fix")
    if not msg.get("region"):
        errors.append("missing_region")
    if not msg.get("version"):
        errors.append("missing_version")
    content = msg.get("content_str")
    if not isinstance(content, str):
        errors.append("content_str_must_be_string")
    else:
        try:
            json.loads(content)
        except json.JSONDecodeError:
            errors.append("content_str_not_valid_json")
    return errors


def dry_run(messages: list[dict[str, Any]]) -> int:
    bad = 0
    for idx, msg in enumerate(messages, start=1):
        errors = validate_outer_message(msg)
        if errors:
            bad += 1
            print(f"message[{idx}] invalid: {errors}")
    print(f"dry-run checked={len(messages)} invalid={bad}")
    return 1 if bad else 0


def send(messages: list[dict[str, Any]], bootstrap_servers: str, topic: str) -> int:
    try:
        from kafka import KafkaProducer  # type: ignore
    except Exception as exc:
        raise SystemExit(f"kafka-python is required for sending: {exc}")

    if not bootstrap_servers:
        raise SystemExit("--bootstrap-servers is required when not using --dry-run")

    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )
    sent = 0
    try:
        for msg in messages:
            errors = validate_outer_message(msg)
            if errors:
                raise SystemExit(f"Refusing to send invalid message: {errors}")
            producer.send(topic, value=msg)
            sent += 1
        producer.flush()
    finally:
        producer.close()
    print(f"sent={sent} topic={topic}")
    return 0


def main() -> None:
    args = parse_args()
    messages = load_messages(Path(args.input), args.limit)
    if args.dry_run:
        raise SystemExit(dry_run(messages))
    raise SystemExit(send(messages, args.bootstrap_servers, args.topic))


if __name__ == "__main__":
    main()
