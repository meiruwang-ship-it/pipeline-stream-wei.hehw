#!/usr/bin/env python3
"""MCP HBase client - persistent SSE stream approach."""

import argparse
import json
import sys
import threading
import queue
import time
import http.client
from urllib.parse import urlparse
from typing import Any, Dict

MCP_URL = "http://filter.poi.map.shopee.io/mcp/"


class MCPStreamClient:
    """Maintains a persistent SSE stream to the MCP server."""

    def __init__(self, endpoint: str):
        self.endpoint = endpoint
        parsed = urlparse(endpoint)
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.path = parsed.path or "/"
        self.session_id = None
        self._conn = None
        self._responses = {}  # req_id -> queue
        self._lock = threading.Lock()
        self._stream_thread = None
        self._running = False

    def connect(self):
        """Open persistent SSE connection and initialize session."""
        self._conn = http.client.HTTPConnection(self.host, self.port, timeout=30)

        # Send POST with SSE accept to open persistent stream
        init_body = json.dumps({
            "jsonrpc": "2.0",
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "mcp_stream", "version": "1.0.0"},
            },
            "id": 0,
        })

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Content-Length": str(len(init_body)),
        }

        self._conn.request("POST", self.path, body=init_body, headers=headers)
        resp = self._conn.getresponse()

        # Get session ID from headers
        self.session_id = resp.getheader("Mcp-Session-Id") or resp.getheader("mcp-session-id")
        print(f"Connected. Session: {self.session_id}, Status: {resp.status}")

        if resp.status != 200:
            print(f"Error: {resp.read().decode()[:300]}")
            return False

        # Read init response from stream
        ct = resp.getheader("Content-Type", "")
        if "text/event-stream" in ct:
            # Read lines until we get the initialize response
            for line in self._read_sse_lines(resp):
                if line.startswith("data:"):
                    data = line[5:].strip()
                    try:
                        evt = json.loads(data)
                        if evt.get("id") == 0:
                            print(f"Init complete: server={evt.get('result', {}).get('serverInfo', {})}")
                            break
                    except json.JSONDecodeError:
                        pass

        # Start background thread to read responses
        self._running = True
        self._stream_thread = threading.Thread(target=self._read_loop, args=(resp,), daemon=True)
        self._stream_thread.start()

        # Send notifications/initialized
        time.sleep(0.1)
        self._send_raw({"jsonrpc": "2.0", "method": "notifications/initialized"})

        return True

    def _read_sse_lines(self, resp):
        """Yield SSE lines from response."""
        buf = b""
        while True:
            chunk = resp.read(1)
            if not chunk:
                break
            buf += chunk
            if buf.endswith(b"\n"):
                yield buf.decode("utf-8", errors="replace").strip()
                buf = b""

    def _read_loop(self, resp):
        """Background loop reading SSE events from the stream."""
        buf = b""
        while self._running:
            try:
                chunk = resp.read(1)
                if not chunk:
                    break
                buf += chunk
                if buf.endswith(b"\n"):
                    line = buf.decode("utf-8", errors="replace").strip()
                    buf = b""
                    if line.startswith("data:"):
                        data = line[5:].strip()
                        try:
                            evt = json.loads(data)
                            req_id = evt.get("id")
                            if req_id is not None:
                                with self._lock:
                                    q = self._responses.get(req_id)
                                    if q:
                                        q.put(evt)
                                    else:
                                        self._responses[req_id] = queue.Queue()
                                        self._responses[req_id].put(evt)
                        except json.JSONDecodeError:
                            pass
            except Exception as e:
                print(f"Stream error: {e}")
                break

    def _send_raw(self, payload: dict):
        """Send a JSON-RPC message over a NEW HTTP connection (same session)."""
        # We can't write to the existing stream easily with http.client
        # So we open a new connection with the session ID
        conn = http.client.HTTPConnection(self.host, self.port, timeout=30)
        body = json.dumps(payload)
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Content-Length": str(len(body)),
        }
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        try:
            conn.request("POST", self.path, body=body, headers=headers)
            resp = conn.getresponse()
            # Read response but don't keep this connection
            data = resp.read()
            conn.close()
            return resp.status, data.decode("utf-8", errors="replace")
        except Exception as e:
            conn.close()
            return -1, str(e)

    def call_tool(self, name: str, arguments: dict, req_id: int = 1) -> Any:
        """Call an MCP tool."""
        payload = {
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
            "id": req_id,
        }

        # Check if we have a queued response for this ID (from the SSE stream)
        status, body = self._send_raw(payload)

        if status != 200:
            return {"status_code": -1, "data": "", "error_msg": f"HTTP {status}: {body[:300]}"}

        # Parse response (could be SSE or JSON)
        if "text/event-stream" in body or body.startswith("event:"):
            for line in body.split("\n"):
                if line.startswith("data:"):
                    data = line[5:].strip()
                    try:
                        evt = json.loads(data)
                        if "result" in evt:
                            r = evt["result"]
                            if isinstance(r, dict) and "content" in r:
                                for item in r["content"]:
                                    if item.get("type") == "text":
                                        try:
                                            return json.loads(item["text"])
                                        except json.JSONDecodeError:
                                            return {"data": item["text"]}
                            return r
                        elif "error" in evt:
                            return {"status_code": -1, "data": "",
                                    "error_msg": evt["error"].get("message", str(evt["error"]))}
                    except json.JSONDecodeError:
                        continue
            return {"status_code": -1, "data": "", "error_msg": "No valid data in SSE"}

        try:
            result = json.loads(body)
            if "result" in result:
                r = result["result"]
                if isinstance(r, dict) and "content" in r:
                    for item in r["content"]:
                        if item.get("type") == "text":
                            try:
                                return json.loads(item["text"])
                            except json.JSONDecodeError:
                                return {"data": item["text"]}
                return r
            elif "error" in result:
                return {"status_code": -1, "data": "",
                        "error_msg": result["error"].get("message", str(result["error"]))}
        except json.JSONDecodeError:
            pass
        return {"status_code": -1, "data": "", "error_msg": f"Unexpected: {body[:300]}"}

    def close(self):
        self._running = False
        if self._conn:
            try:
                self._conn.close()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd")

    p = sub.add_parser("get")
    p.add_argument("--table", required=True)
    p.add_argument("--row-key", required=True)
    p.add_argument("--family", required=True)
    p.add_argument("--qualifier", required=True)

    sub.add_parser("list-tools")

    args = parser.parse_args()

    client = MCPStreamClient(MCP_URL)
    try:
        if not client.connect():
            sys.exit(1)
        time.sleep(0.5)  # let stream stabilize

        if args.cmd == "get":
            result = client.call_tool("hbase_get_data", {
                "table": args.table, "row_key": args.row_key,
                "family": args.family, "qualifier": args.qualifier,
            }, req_id=1)
            print(json.dumps(result, indent=2, ensure_ascii=False))
        elif args.cmd == "list-tools":
            result = client.call_tool("tools_list", {}, req_id=1)
            print(json.dumps(result, indent=2, ensure_ascii=False))
        else:
            parser.print_help()
    finally:
        client.close()


if __name__ == "__main__":
    main()
