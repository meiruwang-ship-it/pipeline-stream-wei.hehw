#!/usr/bin/env python3
"""
Map POI HBase 查询工具 (fixed Accept header)

原版脚本 406 根因：MCP server 要求 Accept 同时包含
application/json 和 text/event-stream。

用法:
  python3 mcp_hbase_get_fixed.py get \
    --table MAP:map_poi__pp_layer_id \
    --row-key a2IDQM9VRjTVrL0ad7 \
    --family s \
    --qualifier info

  python3 mcp_hbase_get_fixed.py sg-zipcode --zipcode 751362
  python3 mcp_hbase_get_fixed.py list-tools
"""

import argparse
import json
import sys
from typing import Dict, Any

try:
    import requests
except ImportError:
    print("Error: requests not found. pip install requests")
    sys.exit(1)

MCP_ENDPOINT = "http://filter.poi.map.shopee.io/mcp/"

ACCEPT_BOTH = "application/json, text/event-stream"


def _parse_sse_body(text: str) -> Any:
    """Extract JSON from SSE 'data:' lines."""
    for line in text.split("\n"):
        if line.startswith("data:"):
            data = line[5:].strip()
            try:
                return json.loads(data)
            except json.JSONDecodeError:
                continue
    return None


def mcp_call(session: requests.Session, method: str, params: dict = None,
             session_id: str = None, req_id: int = 1) -> Any:
    """Send one MCP JSON-RPC request and return parsed result."""
    headers = {
        "Content-Type": "application/json",
        "Accept": ACCEPT_BOTH,
    }
    if session_id:
        headers["Mcp-Session-Id"] = session_id

    payload = {"jsonrpc": "2.0", "method": method, "id": req_id}
    if params is not None:
        payload["params"] = params

    resp = session.post(MCP_ENDPOINT, json=payload, headers=headers, timeout=30, stream=True)

    # Capture session from response headers
    sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")

    if resp.status_code != 200:
        body = resp.text[:300]
        resp.close()
        return {"_error": f"HTTP {resp.status_code}: {body}", "_session_id": sid}

    ct = resp.headers.get("Content-Type", "")

    if "text/event-stream" in ct:
        body = resp.text
        resp.close()
        parsed = _parse_sse_body(body)
        if parsed:
            parsed["_session_id"] = sid
            return parsed
        return {"_error": "No JSON in SSE response", "_session_id": sid}

    # JSON response
    try:
        result = resp.json()
        resp.close()
        result["_session_id"] = sid
        return result
    except Exception as e:
        resp.close()
        return {"_error": str(e), "_session_id": sid}


def do_get(table: str, row_key: str, family: str, qualifier: str):
    s = requests.Session()

    # 1. Initialize
    init = mcp_call(s, "initialize", {
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "clientInfo": {"name": "mcp_hbase_fixed", "version": "1.0.0"},
    }, req_id=0)

    if "_error" in init:
        print(json.dumps({"status_code": -1, "data": "", "error_msg": init["_error"]}, indent=2))
        return

    sid = init.get("_session_id")
    print(f"Session: {sid}")

    # 2. Send notifications/initialized
    try:
        notif_headers = {"Content-Type": "application/json", "Accept": ACCEPT_BOTH}
        if sid:
            notif_headers["Mcp-Session-Id"] = sid
        s.post(MCP_ENDPOINT, json={"jsonrpc": "2.0", "method": "notifications/initialized"},
               headers=notif_headers, timeout=5)
    except Exception:
        pass

    # 3. Call hbase_get_data via tools/call
    result = mcp_call(s, "tools/call", {
        "name": "hbase_get_data",
        "arguments": {"table": table, "row_key": row_key, "family": family, "qualifier": qualifier},
    }, session_id=sid, req_id=1)

    # Extract result
    if "_error" in result:
        print(json.dumps({"status_code": -1, "data": "", "error_msg": result["_error"]}, indent=2))
        return

    r = result.get("result", result)
    if isinstance(r, dict) and "content" in r:
        for item in r["content"]:
            if item.get("type") == "text":
                try:
                    print(json.dumps(json.loads(item["text"]), indent=2, ensure_ascii=False))
                    return
                except json.JSONDecodeError:
                    print(item["text"])
                    return
    print(json.dumps(r, indent=2, ensure_ascii=False))


def do_list_tools():
    s = requests.Session()
    init = mcp_call(s, "initialize", {
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "clientInfo": {"name": "mcp_hbase_fixed", "version": "1.0.0"},
    }, req_id=0)
    sid = init.get("_session_id")

    result = mcp_call(s, "tools/list", {}, session_id=sid, req_id=1)
    print(json.dumps(result, indent=2, ensure_ascii=False))


def do_zipcode(zipcode: int):
    s = requests.Session()
    init = mcp_call(s, "initialize", {
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "clientInfo": {"name": "mcp_hbase_fixed", "version": "1.0.0"},
    }, req_id=0)
    sid = init.get("_session_id")

    result = mcp_call(s, "tools/call", {
        "name": "is_sg_zipcode_official",
        "arguments": {"zipcode": zipcode},
    }, session_id=sid, req_id=1)
    print(json.dumps(result, indent=2, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description="Map POI HBase query (fixed)")
    sub = parser.add_subparsers(dest="command")

    p = sub.add_parser("get")
    p.add_argument("--table", required=True)
    p.add_argument("--row-key", required=True)
    p.add_argument("--family", required=True)
    p.add_argument("--qualifier", required=True)

    p2 = sub.add_parser("sg-zipcode")
    p2.add_argument("--zipcode", type=int, required=True)

    sub.add_parser("list-tools")

    args = parser.parse_args()
    if args.command == "get":
        do_get(args.table, args.row_key, args.family, args.qualifier)
    elif args.command == "sg-zipcode":
        do_zipcode(args.zipcode)
    elif args.command == "list-tools":
        do_list_tools()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
