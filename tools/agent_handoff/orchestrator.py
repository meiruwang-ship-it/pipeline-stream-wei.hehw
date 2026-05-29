#!/usr/bin/env python3
"""Stateful file handoff orchestrator for Hermes -> Codex tasks."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

from validate_datasuite_request import DEFAULT_FOLDER, DEFAULT_TARGET_URL, validate_request


REPO_ROOT = Path(__file__).resolve().parents[2]
HANDOFF_ROOT = REPO_ROOT / ".agent_handoff"
REQUESTS_ROOT = HANDOFF_ROOT / "requests"
RESULTS_ROOT = HANDOFF_ROOT / "results"

STATUS_DIRS = {
    "pending": REQUESTS_ROOT / "pending",
    "approved": REQUESTS_ROOT / "approved",
    "rejected": REQUESTS_ROOT / "rejected",
    "done": REQUESTS_ROOT / "done",
}


def ensure_layout() -> None:
    for path in [HANDOFF_ROOT, RESULTS_ROOT, HANDOFF_ROOT / "schema", *STATUS_DIRS.values()]:
        path.mkdir(parents=True, exist_ok=True)
        gitkeep = path / ".gitkeep"
        if not gitkeep.exists():
            gitkeep.touch()


def load_request(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError("request must be a JSON object")
    return data


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def unique_destination(directory: Path, name: str) -> Path:
    candidate = directory / name
    if not candidate.exists():
        return candidate
    stem = Path(name).stem
    suffix = Path(name).suffix
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return directory / f"{stem}_{timestamp}{suffix}"


def move_request(source: Path, status: str) -> Path:
    destination = unique_destination(STATUS_DIRS[status], source.name)
    shutil.move(str(source), str(destination))
    return destination


def format_queries(data: dict[str, Any]) -> str:
    lines: list[str] = []
    for idx, item in enumerate(data.get("queries", []), start=1):
        if isinstance(item, str):
            name = f"query_{idx}"
            sql = item
        else:
            name = str(item.get("name", f"query_{idx}"))
            sql = str(item.get("sql", ""))
        lines.append(f"-- {name}\n{sql.strip()}")
    return "\n\n".join(lines)


def result_path_for(request_path: Path, data: dict[str, Any]) -> Path:
    configured = data.get("result_path")
    if isinstance(configured, str) and configured:
        path = Path(configured)
        if not path.is_absolute():
            path = REPO_ROOT / path
        return path
    return RESULTS_ROOT / f"{request_path.stem}_result.md"


def render_codex_prompt(request_path: Path, data: dict[str, Any]) -> str:
    result_path = result_path_for(request_path, data)
    task_name = data.get("task_name", request_path.stem)
    table_name = data.get("table_name", "")
    region = data.get("region", "")
    grass_date = data.get("grass_date", "")
    sample_limit = data.get("sample_limit", "")
    sql = format_queries(data)

    return f"""读取并执行 Hermes handoff request:
{request_path}

目标:
- 打开 {DEFAULT_TARGET_URL}
- 在 {DEFAULT_FOLDER} 下创建 PrestoSQL manual task
- task_name: {task_name}
- table_name: {table_name}
- region: {region}
- grass_date: {grass_date}
- sample_limit: {sample_limit}

安全边界:
- 如果当前是 Codex 桌面/应用会话，先尝试 Chrome Codex 插件控制用户当前已登录 Chrome；不要因为 approved request 已存在就跳过插件尝试
- 如果没有现成的 Chrome 工具但 mcp__node_repl__js 可用，先通过 /Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs bootstrap 插件客户端，再判断是否可用
- 只允许执行 DESCRIBE 和 SELECT ... LIMIT
- 禁止使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite、登录、创建任务或执行 SQL
- 禁止 INSERT/CREATE/DROP/ALTER/DELETE/OVERWRITE/TRUNCATE/MERGE/UPDATE 等写操作
- 如果页面要求二次确认执行，只确认这些只读 SQL
- 不要修改代码，不要触发生产接入任务，不要发送 Kafka

PrestoSQL:
```sql
{sql}
```

执行后请把结果写入:
{result_path}

结果内容至少包括:
1. Data Suite task 链接或任务名
2. 每条 SQL 是否执行成功
3. DESCRIBE 字段结果
4. 样例数据摘要，不要贴过多敏感原文
5. 空值、唯一 ID、region/source/grass_date、地址、名称、经纬度等接入字段判断
6. 是否符合 pipeline 新数据源接入标准，以及缺失项
"""


def scan_pending() -> int:
    ensure_layout()
    processed = 0
    for request_path in sorted(STATUS_DIRS["pending"].glob("*.json")):
        data = load_request(request_path)
        result = validate_request(data)
        if result.ok:
            destination = move_request(request_path, "approved")
            print(f"approved: {destination}")
        else:
            destination = move_request(request_path, "rejected")
            error_path = destination.with_suffix(destination.suffix + ".errors.txt")
            write_text(error_path, "\n".join(result.errors) + "\n")
            print(f"rejected: {destination}")
            print(f"errors: {error_path}")
        processed += 1
    if processed == 0:
        print("no pending requests")
    return 0


def next_approved(print_prompt: bool) -> int:
    ensure_layout()
    requests = sorted(STATUS_DIRS["approved"].glob("*.json"))
    if not requests:
        print("no approved requests")
        return 1
    request_path = requests[0]
    print(request_path)
    if print_prompt:
        print()
        print(render_codex_prompt(request_path, load_request(request_path)))
    return 0


def prompt_for(path: Path) -> int:
    data = load_request(path)
    result = validate_request(data)
    if not result.ok:
        print("request is invalid; refusing to render execution prompt")
        for error in result.errors:
            print(f"error: {error}")
        return 1
    print(render_codex_prompt(path, data))
    return 0


def complete_request(name: str, result: Path | None) -> int:
    ensure_layout()
    candidates = list(STATUS_DIRS["approved"].glob(name))
    if not candidates and not name.endswith(".json"):
        candidates = list(STATUS_DIRS["approved"].glob(f"{name}.json"))
    if not candidates:
        print(f"approved request not found: {name}")
        return 1
    if len(candidates) > 1:
        print(f"multiple approved requests match: {name}")
        for candidate in candidates:
            print(candidate)
        return 1
    if result and not result.exists():
        print(f"result file does not exist: {result}")
        return 1
    destination = move_request(candidates[0], "done")
    print(f"done: {destination}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Hermes/Codex handoff orchestrator.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init", help="Create the handoff directory layout.")
    subparsers.add_parser("scan", help="Validate pending requests and move them to approved/rejected.")

    next_parser = subparsers.add_parser("next", help="Show the next approved request.")
    next_parser.add_argument("--prompt", action="store_true", help="Print the Codex execution prompt.")

    prompt_parser = subparsers.add_parser("prompt", help="Render a Codex prompt for a request file.")
    prompt_parser.add_argument("request", type=Path)

    complete_parser = subparsers.add_parser("complete", help="Move an approved request to done.")
    complete_parser.add_argument("name", help="Approved request filename or stem.")
    complete_parser.add_argument("--result", type=Path, help="Result markdown file written by Codex.")

    args = parser.parse_args(argv)

    if args.command == "init":
        ensure_layout()
        print(f"initialized: {HANDOFF_ROOT}")
        return 0
    if args.command == "scan":
        return scan_pending()
    if args.command == "next":
        return next_approved(args.prompt)
    if args.command == "prompt":
        return prompt_for(args.request)
    if args.command == "complete":
        return complete_request(args.name, args.result)

    return 1


if __name__ == "__main__":
    sys.exit(main())
