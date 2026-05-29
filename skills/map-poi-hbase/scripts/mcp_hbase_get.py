#!/usr/bin/env python3
"""
Map POI HBase 查询工具

通过 filter-poi-map MCP server 查询 Shopee map_poi HBase 数据。

用法:
  # 查询 HBase 单 cell
  python3 mcp_hbase_get.py get \
    --table MAP:map_poi__pp_layer_id \
    --row-key a2IDQM9VRjTVrL0ad7 \
    --family s \
    --qualifier info

  # 检查 SG official zipcode
  python3 mcp_hbase_get.py sg-zipcode --zipcode 751362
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


def hbase_get_data(table: str, row_key: str, family: str, qualifier: str) -> Dict[str, Any]:
    """
    读取 HBase 单 cell 数据
    
    Args:
        table: HBase 表名，如 MAP:map_poi__pp_layer_id
        row_key: 行键
        family: 列族，如 s, r, o
        qualifier: 列限定符，如 info
    
    Returns:
        dict: 包含 status_code, data, error_msg 的结果
    """
    payload = {
        "jsonrpc": "2.0",
        "method": "hbase_get_data",
        "params": {
            "table": table,
            "row_key": row_key,
            "family": family,
            "qualifier": qualifier
        },
        "id": 1
    }
    
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json"
    }
    
    try:
        response = requests.post(MCP_ENDPOINT, json=payload, headers=headers, timeout=10)
        response.raise_for_status()
        result = response.json()
        
        if "result" in result:
            return result["result"]
        elif "error" in result:
            return {
                "status_code": -1,
                "data": "",
                "error_msg": result["error"].get("message", "Unknown error")
            }
        else:
            return {
                "status_code": -1,
                "data": "",
                "error_msg": "Invalid response format"
            }
    except requests.exceptions.RequestException as e:
        return {
            "status_code": -1,
            "data": "",
            "error_msg": f"Request failed: {str(e)}"
        }


def is_sg_zipcode_official(zipcode: int) -> Dict[str, Any]:
    """
    检查 SG zipcode 是否为 official
    
    Args:
        zipcode: SG zipcode（整数）
    
    Returns:
        dict: 包含 is_zipcode_official 和其他状态字段的结果
    """
    payload = {
        "jsonrpc": "2.0",
        "method": "is_sg_zipcode_official",
        "params": {
            "zipcode": zipcode
        },
        "id": 2
    }
    
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json"
    }
    
    try:
        response = requests.post(MCP_ENDPOINT, json=payload, headers=headers, timeout=10)
        response.raise_for_status()
        result = response.json()
        
        if "result" in result:
            return result["result"]
        elif "error" in result:
            return {
                "error": result["error"].get("message", "Unknown error")
            }
        else:
            return {
                "error": "Invalid response format"
            }
    except requests.exceptions.RequestException as e:
        return {
            "error": f"Request failed: {str(e)}"
        }


def main():
    parser = argparse.ArgumentParser(description="Map POI HBase 查询工具")
    subparsers = parser.add_subparsers(dest="command", help="可用命令")
    
    # get 命令
    get_parser = subparsers.add_parser("get", help="读取 HBase 单 cell")
    get_parser.add_argument("--table", required=True, help="HBase 表名")
    get_parser.add_argument("--row-key", required=True, help="行键")
    get_parser.add_argument("--family", required=True, help="列族")
    get_parser.add_argument("--qualifier", required=True, help="列限定符")
    
    # sg-zipcode 命令
    zipcode_parser = subparsers.add_parser("sg-zipcode", help="检查 SG official zipcode")
    zipcode_parser.add_argument("--zipcode", type=int, required=True, help="SG zipcode")
    
    args = parser.parse_args()
    
    if args.command == "get":
        result = hbase_get_data(args.table, args.row_key, args.family, args.qualifier)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    elif args.command == "sg-zipcode":
        result = is_sg_zipcode_official(args.zipcode)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
