# PPSchema Examples

## Purpose

给 `PPSchema` 提供几种典型形态的示例，方便快速对照：

- 普通标准化 PP
- `stvw` 嵌套 PP
- 带 hot-fix / polygon / extra_info 标记的 PP

说明：

- 这些示例是按真实结构整理的可读样例
- 不是直接从线上复制的完整生产数据
- 重点是看 shape，不是看每个值

## Example 1: Standard User-Like PP

```json
{
  "pp_id": "01IDabc123",
  "is_deleted": false,
  "place_type": 0,
  "extra_info": {
    "completeness_type": "2"
  },
  "common_info": {
    "confidence": 90,
    "copyright": false,
    "source_name": "user",
    "source_version": "20260518-1200_user"
  },
  "poi_info": {
    "name_info": {
      "name": {
        "id": ""
      },
      "alias_name": []
    },
    "category": {
      "value": "",
      "code": ""
    }
  },
  "address_info": {
    "formatted_address": {
      "id": "Jalan Contoh No. 1, Jakarta Selatan, DKI Jakarta, Indonesia"
    },
    "partial_formatted_address": {
      "id": "Jalan Contoh No. 1"
    },
    "alias_formatted_address": [],
    "address_component": {
      "area_info": {
        "area_1": {
          "id": {
            "value": "RT 01",
            "lang_code": "id",
            "area_number": "01",
            "tag": "rt"
          }
        }
      },
      "street_info": {
        "street_1": {
          "id": {
            "street_name": "Jalan Contoh",
            "lang_code": "id",
            "street_number": "",
            "tag": "street",
            "value": "Jalan Contoh"
          }
        }
      },
      "building_number": "",
      "house_number": "1",
      "floor_number": "",
      "room_number": "",
      "others": {}
    },
    "raw_address": [
      {
        "value": "jalan contoh no 1 jakarta selatan",
        "lang_code": "id"
      }
    ]
  },
  "admin_info": {
    "zipcode": [
      "12345"
    ],
    "admin_division": {
      "region": "ID",
      "admin_division_1": {
        "value": "DKI Jakarta"
      },
      "admin_division_2": {
        "value": "Jakarta Selatan"
      },
      "admin_division_3": {
        "value": ""
      },
      "admin_division_4": {
        "value": ""
      },
      "admin_division_5": {
        "value": ""
      },
      "admin_division_6": {
        "value": ""
      },
      "admin_division_7": {
        "value": ""
      },
      "admin_division_8": {
        "value": ""
      }
    }
  },
  "location_info": {
    "center": {
      "confidence": 90,
      "lat": -6.2,
      "lon": 106.8
    },
    "geometry": ""
  },
  "debug_info": {
    "trace_id": [
      "trace-1"
    ],
    "health_check": [],
    "ctime": 1716000000000,
    "mtime": 1716000000000,
    "message_type": "new_poi",
    "version": "20260518-1200_user"
  }
}
```

适合对照：

- 普通 `FillPPSchema*` 产物
- `user / google / here / spx_driver` 这类普通地址型 source

## Example 2: `stvw`-Style PP

`stvw` 的重点不是字段更多，而是：

- 上游直接提供嵌套 `pp_schema` / `pp`
- 标准化可能直接复用它
- `extra_info` 里常带 `stvw_index_id` 或算法侧标记

```json
{
  "pp_id": "01IDstvw001",
  "is_deleted": false,
  "place_type": 0,
  "extra_info": {
    "stvw_index_id": "IDX_STVW_001",
    "stvw_algo_tag": "streetview_online"
  },
  "common_info": {
    "confidence": 99,
    "copyright": false,
    "source_name": "stvw",
    "source_version": "20260518-1330_stvw"
  },
  "poi_info": {
    "name_info": {
      "name": {
        "id": "Street View Point"
      },
      "alias_name": []
    },
    "category": {
      "value": "",
      "code": ""
    }
  },
  "address_info": {
    "formatted_address": {
      "id": "Jl. Contoh Raya No. 8, Bandung, Indonesia"
    },
    "partial_formatted_address": {
      "id": "Jl. Contoh Raya No. 8"
    },
    "alias_formatted_address": [],
    "address_component": {
      "area_info": {},
      "street_info": {
        "street_1": {
          "id": {
            "street_name": "Jl. Contoh Raya",
            "lang_code": "id",
            "street_number": "",
            "tag": "street",
            "value": "Jl. Contoh Raya"
          }
        }
      },
      "building_number": "",
      "house_number": "8",
      "floor_number": "",
      "room_number": "",
      "others": {}
    },
    "raw_address": [
      {
        "value": "jl contoh raya no 8 bandung",
        "lang_code": "id"
      }
    ]
  },
  "admin_info": {
    "zipcode": [
      "40123"
    ],
    "admin_division": {
      "region": "ID",
      "admin_division_1": {
        "value": "JAWA BARAT"
      },
      "admin_division_2": {
        "value": "KOTA BANDUNG"
      },
      "admin_division_3": {
        "value": ""
      },
      "admin_division_4": {
        "value": ""
      },
      "admin_division_5": {
        "value": ""
      },
      "admin_division_6": {
        "value": ""
      },
      "admin_division_7": {
        "value": ""
      },
      "admin_division_8": {
        "value": ""
      }
    }
  },
  "location_info": {
    "center": {
      "confidence": 99,
      "lat": -6.91,
      "lon": 107.61
    },
    "geometry": ""
  },
  "debug_info": {
    "trace_id": [
      "trace-stvw-1"
    ],
    "health_check": [],
    "ctime": 1716000000000,
    "mtime": 1716000000000,
    "message_type": "hot_fix_update",
    "version": "20260518-1330_stvw"
  }
}
```

适合对照：

- `ODSStvwSchema.pp_schema`
- `GetODSContentID` / `FillPPSchemaID` / `HotFix.stvwProcess`

## Example 3: Hot-Fix / Polygon / Extra-Info Heavy PP

这个例子强调：

- `extra_info` 往往承载大量业务标记
- 主结构不一定变化很多，但行为会变

```json
{
  "pp_id": "01PHhotfix001",
  "is_deleted": false,
  "place_type": 0,
  "extra_info": {
    "polygon": "POLYGON((...))",
    "filtered": "ok",
    "zipcode_std_updated": "old zipcode: 1200, update pp zipcode to: 1201",
    "copy_from_pp_id": "old_pp_123"
  },
  "common_info": {
    "confidence": 99,
    "copyright": false,
    "source_name": "hot_fix",
    "source_version": "20260518-1500_hot_fix"
  },
  "poi_info": {
    "name_info": {
      "name": {
        "ph": "Updated POI Name"
      },
      "alias_name": []
    },
    "category": {
      "value": "",
      "code": ""
    }
  },
  "address_info": {
    "formatted_address": {
      "ph": "No. 12 Example Street, Manila, Philippines"
    },
    "partial_formatted_address": {
      "ph": "No. 12 Example Street"
    },
    "alias_formatted_address": [],
    "address_component": {
      "area_info": {},
      "street_info": {},
      "building_number": "",
      "house_number": "12",
      "floor_number": "5",
      "room_number": "501",
      "others": {}
    },
    "raw_address": [
      {
        "value": "no 12 example street manila",
        "lang_code": "ph"
      }
    ]
  },
  "admin_info": {
    "zipcode": [
      "1201"
    ],
    "admin_division": {
      "region": "PH",
      "admin_division_1": {
        "value": "Metro Manila"
      },
      "admin_division_2": {
        "value": "Manila"
      },
      "admin_division_3": {
        "value": ""
      },
      "admin_division_4": {
        "value": ""
      },
      "admin_division_5": {
        "value": ""
      },
      "admin_division_6": {
        "value": ""
      },
      "admin_division_7": {
        "value": ""
      },
      "admin_division_8": {
        "value": ""
      }
    }
  },
  "location_info": {
    "center": {
      "confidence": 99,
      "lat": 14.59,
      "lon": 120.98
    },
    "geometry": ""
  },
  "debug_info": {
    "trace_id": [
      "trace-hotfix-1"
    ],
    "health_check": [
      "updated by hot_fix"
    ],
    "ctime": 1716000000000,
    "mtime": 1716000000000,
    "message_type": "hot_fix_update",
    "version": "20260518-1500_hot_fix"
  }
}
```

适合对照：

- `HotFix`
- `polygon_fill / polygonData`
- zipcode 修正类逻辑

## What To Compare Between Examples

看不同来源时，通常重点比较：

1. `common_info.source_name`
2. `debug_info.message_type`
3. `address_info.formatted_address`
4. `admin_info`
5. `location_info.center`
6. `extra_info`

很多链路差异并不在主结构“长得不一样”，而在：

- `extra_info` 标记不同
- `message_type` 不同
- 某些字段是否被复用/覆盖
