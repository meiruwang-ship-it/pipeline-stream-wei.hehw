#!/usr/bin/env python3
"""
Map POI HBase 查询工具 (StreamableHTTP transport)

修复原版脚本的 406 问题：
- MCP HTTP transport 需要 initialize 握手建立 session
- Accept header 必须同时包含 application/json 和 text/event-stream
- 使用 MCP StreamableHTTP 协议 (单连接多请求)

用法:
  python3 mcp_hbase_get_sse.py get \
    --table MAP:map_poi__pp_layer_id \
    --row-key a2IDQM9VRjTVrL0ad7 \
    --family s \
    --qualifier info

  python3 mcp_hbase_get_sse.py sg-zipcode --zipcode 751362
"""

import argparse
import json
import sys
from typing import Optional, Dict, Any

try:
    import requests
except ImportError:
    print("Error: requests library not found. Install with: pip install requests")
    sys.exit(1)

MCP_ENDPOINT = "http://filter.poi.map.shopee.io/mcp/"


class MCPClient:
    """MCP StreamableHTTP client - each request is a separate POST."""

    def __init__(self, endpoint: str, timeout: int = 30):
        self.endpoint = endpoint
        self.timeout = timeout
        self.session_id: Optional[str] = None
        self._req_id = 0
        self._http = requests.Session()

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    def _headers(self) -> Dict[str, str]:
        h = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        return h

    def _post(self, payload: dict) -> Any:
        """POST JSON-RPC, parse SSE or JSON response."""
        # Append session ID to URL path if available
        url = self.endpoint
        if self.session_id:
            url = self.endpoint.rstrip("/") + "/" + self.session_id
        resp = self._http.post(
            url, json=payload, headers=self._headers(),
            timeout=self.timeout, stream=True,
        )

        # Capture session ID from response headers
        sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
        if sid:
            self.session_id = sid

        if resp.status_code != 200:
            body = resp.text[:300]
            resp.close()
            raise RuntimeError(f"HTTP {resp.status_code}: {body}")

        content_type = resp.headers.get("Content-Type", "")

        # Parse SSE stream
        if "text/event-stream" in content_type:
            for line in resp.iter_lines(decode_unicode=True):
                if line and line.startswith("data:"):
                    data = line[5:].strip()
                    try:
                        evt = json.loads(data)
                        resp.close()
                        return evt
                    except json.JSONDecodeError:
                        continue
            resp.close()
            raise RuntimeError("No valid JSON data in SSE response")

        # Parse JSON response
        try:
            result = resp.json()
            resp.close()
            return result
        except Exception as e:
            resp.close()
            raise RuntimeError(f"Failed to parse response: {e}")

    def initialize(self) -> dict:
        """Send initialize request and capture session."""
        payload = {
            "jsonrpc": "2.0",
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "mcp_hbase_client", "version": "1.0.0"},
            },
            "id": self._next_id(),
        }
        result = self._post(payload)
        if "error" in result:
            raise RuntimeError(f"Initialize error: {result['error']}")
        # Send notifications/initialized (no response expected)
        try:
            notif = {
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
            }
            notif_url = self.endpoint
            if self.session_id:
                notif_url = self.endpoint.rstrip("/") + "/" + self.session_id
            self._http.post(
                notif_url, json=notif, headers=self._headers(),
                timeout=5,
            )
        except Exception:
            pass  # notification may not get a response
        return result.get("result", {})

    def call_tool(self, tool_name: str, arguments: dict) -> Any:
        """Call an MCP tool via tools/call."""
        payload = {
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
            "id": self._next_id(),
        }
        result = self._post(payload)
        if "error" in result:
            return {"status_code": -1, "data": "", "error_msg": result["error"].get("message", str(result["error"]))}
        # tools/call result has content array
        r = result.get("result", result)
        if isinstance(r, dict) and "content" in r:
            # Extract text content
            for item in r["content"]:
                if item.get("type") == "text":
                    try:
                        return json.loads(item["text"])
                    except json.JSONDecodeError:
                        return {"data": item["text"]}
        return r

    def list_tools(self) -> Any:
        """List available tools."""
        payload = {
            "jsonrpc": "2.0",
            "method": "tools/list",
            "params": {},
            "id": self._next_id(),
        }
        result = self._post(payload)
        return result.get("result", result)


def hbase_get_data(table: str, row_key: str, family: str, qualifier: str) -> Dict[str, Any]:
    client = MCPClient(MCP_ENDPOINT)
    try:
        client.initialize()
        return client.call_tool("hbase_get_data", {
            "table": table, "row_key": row_key,
            "family": family, "qualifier": qualifier,
        })
    except Exception as e:
        return {"status_code": -1, "data": "", "error_msg": str(e)}


def is_sg_zipcode_official(zipcode: int) -> Dict[str, Any]:
    client = MCPClient(MCP_ENDPOINT)
    try:
        client.initialize()
        return client.call_tool("is_sg_zipcode_official", {"zipcode": zipcode})
    except Exception as e:
        return {"error": str(e)}


def main():
    parser = argparse.ArgumentParser(description="Map POI HBase query (MCP StreamableHTTP)")
    sub = parser.add_subparsers(dest="command")

    p_get = sub.add_parser("get", help="Read HBase single cell")
    p_get.add_argument("--table", required=True)
    p_get.add_argument("--row-key", required=True)
    p_get.add_argument("--family", required=True)
    p_get.add_argument("--qualifier", required=True)

    p_zip = sub.add_parser("sg-zipcode", help="Check SG official zipcode")
    p_zip.add_argument("--zipcode", type=int, required=True)

    p_tools = sub.add_parser("list-tools", help="List available MCP tools")

    args = parser.parse_args()

    if args.command == "get":
        result = hbase_get_data(args.table, args.row_key, args.family, args.qualifier)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    elif args.command == "sg-zipcode":
        result = is_sg_zipcode_official(args.zipcode)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    elif args.command == "list-tools":
        client = MCPClient(MCP_ENDPOINT)
        client.initialize()
        result = client.list_tools()
        print(json.dumps(result, indent=2, ensure_ascii=False))
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
