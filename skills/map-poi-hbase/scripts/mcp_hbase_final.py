#!/usr/bin/env python3
"""
Map POI HBase 查询工具 (fixed params)

修复点:
1. Accept header 同时包含 application/json 和 text/event-stream
2. 参数名用 hbase_table (非 table)

用法:
  python3 mcp_hbase_final.py get --table MAP:map_poi__index_id --row-key XXX --family s --qualifier info
  python3 mcp_hbase_final.py sg-zipcode --zipcode 751362
"""

import argparse
import json
import sys
import requests

MCP_ENDPOINT = "http://filter.poi.map.shopee.io/mcp/"
ACCEPT = "application/json, text/event-stream"


def _sse_json(text):
    for line in text.split("\n"):
        if line.startswith("data:"):
            try:
                return json.loads(line[5:].strip())
            except json.JSONDecodeError:
                continue
    return None


def call_mcp(session, method, params, req_id=1, session_id=None):
    headers = {"Content-Type": "application/json", "Accept": ACCEPT}
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    payload = {"jsonrpc": "2.0", "method": method, "params": params, "id": req_id}
    resp = session.post(MCP_ENDPOINT, json=payload, headers=headers, timeout=30, stream=True)
    sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
    if resp.status_code != 200:
        err = resp.text[:300]
        resp.close()
        return {"error": f"HTTP {resp.status_code}: {err}"}, sid
    ct = resp.headers.get("Content-Type", "")
    if "text/event-stream" in ct:
        evt = _sse_json(resp.text)
        resp.close()
        return (evt or {"error": "no SSE data"}), sid
    try:
        result = resp.json()
        resp.close()
        return result, sid
    except:
        resp.close()
        return {"error": "parse fail"}, sid


def do_hbase(table, row_key, family, qualifier):
    s = requests.Session()
    # init
    init_result, sid = call_mcp(s, "initialize", {
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "clientInfo": {"name": "mcp_hbase_final", "version": "1.0.0"},
    }, req_id=0)
    if "error" in init_result:
        return {"status_code": -1, "data": "", "error_msg": init_result["error"]}

    # notify
    try:
        h = {"Content-Type": "application/json", "Accept": ACCEPT}
        if sid: h["Mcp-Session-Id"] = sid
        s.post(MCP_ENDPOINT, json={"jsonrpc": "2.0", "method": "notifications/initialized"}, headers=h, timeout=5)
    except: pass

    # tool call - use hbase_table!
    result, _ = call_mcp(s, "tools/call", {
        "name": "hbase_get_data",
        "arguments": {"hbase_table": table, "row_key": row_key, "family": family, "qualifier": qualifier},
    }, req_id=1, session_id=sid)

    if "error" in result:
        return {"status_code": -1, "data": "", "error_msg": result["error"]}

    # extract from MCP content wrapper
    r = result.get("result", result)
    if isinstance(r, dict) and "content" in r:
        for item in r["content"]:
            if item.get("type") == "text":
                try: return json.loads(item["text"])
                except: return {"data": item["text"]}
    return r


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd")
    p = sub.add_parser("get")
    p.add_argument("--table", required=True)
    p.add_argument("--row-key", required=True)
    p.add_argument("--family", required=True)
    p.add_argument("--qualifier", required=True)
    args = parser.parse_args()

    if args.cmd == "get":
        print(json.dumps(do_hbase(args.table, args.row_key, args.family, args.qualifier), indent=2, ensure_ascii=False))
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
