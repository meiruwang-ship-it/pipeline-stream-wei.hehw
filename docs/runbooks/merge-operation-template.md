# Merge操作通用方案

## 概述

本文档定义Pipeline3.0 merge操作的标准流程。当用户提供merge需求时，按照此流程执行。

## 标准流程

```
用户提供merge需求
    │
    ▼
┌─────────────────────────────────────────────────────────┐
│  Step 1: 自动校验                                        │
│  - 生成验证代码                                          │
│  - 在Notebook2中执行                                     │
│  - 输出 VALIDATION_RESULT: PASS/FAIL                     │
└───────────────────────┬─────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────────┐
│  Step 2: 输出校验结果                                    │
│  - 显示每个index的存在状态                               │
│  - 显示PP关联情况                                        │
│  - 显示校验结论                                          │
└───────────────────────┬─────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────────┐
│  Step 3: 告知发数改动                                    │
│  - 告知使用哪个sender任务                                │
│  - 告知需要修改的配置项                                  │
│  - 告知具体修改值                                        │
└───────────────────────┬─────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────────┐
│  Step 4: 告知执行方式                                    │
│  - 告知执行前检查清单                                    │
│  - 告知执行方式（手动Run）                               │
│  - 告知执行后验证方法                                    │
└─────────────────────────────────────────────────────────┘
```

## 触发条件

当用户说以下内容时，按此流程执行：
- "设计方案" + merge相关信息
- "合并方案" + region + index信息
- "merge方案" + 具体数据
- "帮我合并这些index"

默认也适用于直接给出 `main_index` + `other_index` / `other_indexs` 的请求，即使用户没有提供
HDFS / Hive 数据源。这种情况下，先把请求识别为 pairwise merge 或 multi-index merge，再对
`MAP:map_poi__index` 做只读校验，而不是跳到通用接入方案。

## Step 1: 自动校验

### 收集信息

从用户输入中提取：

| 信息项 | 说明 | 示例 |
|--------|------|------|
| Region | 区域代码 | ID, SG, TH |
| Main Index | 目标index（合并后保留） | ID_01 |
| Other Index(s) | 源index（被合并） | ID_02 或 [ID_02, ID_03] |
| HBase表 | index库表名 | MAP:map_poi__index |

### 判断合并类型

```python
# 两两合并：1个source → 1个target
# fix_type = 0
main_index = "ID_01"
other_index = "ID_02"

# 多合并：N个source → 1个target
# fix_type = 5
main_index = "ID_01"
other_indexs = ["ID_02", "ID_03", "ID_04"]
```

### 生成验证命令

**表名规则**：

| 表名格式 | 说明 |
|----------|------|
| `MAP:map_poi__index_<region>` | 各地区表（如 `MAP:map_poi__index_id`） |
| `MAP:map_poi__index` | SG_LLM 表（不带地区后缀） |

**两两合并验证命令**：

```bash
# 验证 main_index
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index_<region> \
  --row-key <MAIN_INDEX> \
  --family s \
  --qualifier info

# 验证 other_index
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index_<region> \
  --row-key <OTHER_INDEX> \
  --family s \
  --qualifier info
```

**多合并验证命令**：

```bash
# 验证 main_index
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index_<region> \
  --row-key <MAIN_INDEX> \
  --family s \
  --qualifier info

# 验证 each other_index
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index_<region> \
  --row-key <INDEX_1> \
  --family s \
  --qualifier info

python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index_<region> \
  --row-key <INDEX_2> \
  --family s \
  --qualifier info

# ... 重复每个 other_index
```

**SG_LLM 验证命令**（不带地区后缀）：

```bash
# 验证 main_index
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index \
  --row-key <MAIN_INDEX> \
  --family s \
  --qualifier info

# 验证 other_index
python3 skills/map-poi-hbase/scripts/mcp_hbase_get.py get \
  --table MAP:map_poi__index \
  --row-key <OTHER_INDEX> \
  --family s \
  --qualifier info
```

### 验证逻辑

读取 `MAP:map_poi__index_<region>` 表的 `s:info` 列：

| status_code | data | 含义 |
|-------------|------|------|
| 0 | 非空 | Index 存在 |
| 0 | 空字符串 | Index 不存在或已删除 |
| 非0 | - | 读取失败 |

### 执行验证

**自动执行**：

Hermes会自动调用MCP脚本验证每个index，输出结果：

```
=== Index Validation ===
Region: ID
Table: MAP:map_poi__index_id

Checking main_index: 20IDA9RGpPIQwnwbb2
  status_code: 0, data: {...} → EXISTS

Checking other_index: ID100003YS69
  status_code: 0, data: {...} → EXISTS

Checking other_index: 9dIDzQLVeAf8d7xRZA
  status_code: 0, data: {...} → EXISTS

...

VALIDATION_RESULT: PASS
```
5. 运行

## Step 2: 输出校验结果

### 校验通过

```
=== Per-Index Status ===
OK: <MAIN_INDEX> -> N PPs
OK: <OTHER_INDEX_1> -> N PPs
OK: <OTHER_INDEX_2> -> N PPs
...

VALIDATION_RESULT: PASS
```

**下一步**：准备sender脚本

### 校验失败

```
=== Per-Index Status ===
MISSING: <INDEX_X>
EMPTY_PP: <INDEX_Y>
OK: <MAIN_INDEX> -> N PPs
...

VALIDATION_RESULT: FAIL - Missing indexes: [<INDEX_X>]
```

**下一步**：分析问题，确认index是否正确

## Step 3: 告知发数改动

### 两两合并（fix_type=0）

**Sender任务**：`//Manual Tasks/pipeline/send_kafka_to_access/send_data_merge`

**需要修改的配置**：

| 配置项 | 修改值 |
|--------|--------|
| REGION | '<REGION>' |
| 数据源 | 内联数据（见下方） |

**内联数据格式**：
```python
data = [{
    "pp_id": "",
    "index_id": "<MAIN_INDEX>",
    "fix_type": 0,
    "merge_info": {
        "main_index": "<MAIN_INDEX>",
        "other_index": "<OTHER_INDEX>"
    }
}]
```

**保持不变**：
- version时间戳逻辑
- 其他配置项

### 多合并（fix_type=5）

**Sender任务**：`//Manual Tasks/pipeline/send_kafka_to_access/pipeline_multi_merge`

**需要修改的配置**：

| 配置项 | 修改值 |
|--------|--------|
| REGION | '<REGION>' |
| 数据源 | 内联数据（见下方） |

**内联数据格式**：
```python
data = [{
    "pp_id": "",
    "index_id": "<MAIN_INDEX>",
    "fix_type": 5,
    "multi_merge_info": {
        "main_index": "<MAIN_INDEX>",
        "other_indexs": ["<INDEX_1>", "<INDEX_2>", "<INDEX_3>"]
    }
}]
```

**保持不变**：
- version时间戳逻辑
- 其他配置项

## Step 4: 告知执行方式

### 执行前检查清单

- [ ] Control/Fusion任务正在运行
- [ ] 验证任务返回 `VALIDATION_RESULT: PASS`
- [ ] 确认index确实需要合并
- [ ] 已了解合并操作不可逆
- [ ] 已通知相关业务方

### 执行方式

1. 打开sender任务
2. 点击 **Run**
3. 监控执行日志
4. 确认无错误信息

### 执行后验证

```python
# 验证合并结果
df = spark.read \
    .format("org.apache.spark.sql.execution.datasources.hbase") \
    .option("hbase.table", "MAP:map_poi__index") \
    .option("hbase.columns.mapping", "index:index_id STRING :key STRING, index:pp_ids STRING cf:index") \
    .load()

main_row = df.filter(F.col("index:index_id") == "<MAIN_INDEX>").first()
if main_row:
    pp_ids = main_row["index:pp_ids"]
    print("Main index PP count:", len(pp_ids.split(",")) if pp_ids else 0)
```

## 输出模板

### 校验结果输出

```
=== Merge Validation Result ===
Region: <REGION>
Main Index: <MAIN_INDEX>
Other Index(s): <OTHER_INDEXS>

=== Per-Index Status ===
OK: <MAIN_INDEX> -> N PPs
OK: <OTHER_INDEX_1> -> N PPs
OK: <OTHER_INDEX_2> -> N PPs
...

VALIDATION_RESULT: PASS
```

### 发数改动输出

```
=== Next Step: Configure Sender ===

Sender Task: //Manual Tasks/pipeline/send_kafka_to_access/<sender_name>

Changes:
1. REGION = '<REGION>'
2. data = [{
    "pp_id": "",
    "index_id": "<MAIN_INDEX>",
    "fix_type": <0|5>,
    "<merge_info|multi_merge_info>": {
        "main_index": "<MAIN_INDEX>",
        "<other_index|other_indexs>": <value>
    }
}]

Keep unchanged:
- version timestamp logic
- other configurations

Action: Save only, do not click Run
```

### 执行方式输出

```
=== Execution Instructions ===

Before execution:
- [ ] Control/Fusion tasks are running
- [ ] Validation passed (VALIDATION_RESULT: PASS)
- [ ] Confirmed indexes need to be merged
- [ ] Understand merge is irreversible
- [ ] Notified relevant stakeholders

Execution:
1. Open sender task
2. Click Run
3. Monitor execution log
4. Verify no errors

Post-execution verification:
- Check sender task logs
- Verify merge result in HBase
```

## 示例

### 示例1：ID region 5个index合并

**用户输入**：
```
ID提供的5个index_id要合并
main_index=20IDA9RGpPIQwnwbb2
other_indexs=[ID100003YS69,9dIDzQLVeAf8d7xRZA,5eIDak9PajHW4dxp4a,ID00000BIR51]
```

**Step 1: 自动校验**

生成验证代码：`/tmp/validate_ID_merge_5indexes.py`

**Step 2: 输出校验结果**

```
=== Merge Validation Result ===
Region: ID
Main Index: 20IDA9RGpPIQwnwbb2
Other Index(s): ['ID100003YS69', '9dIDzQLVeAf8d7xRZA', '5eIDak9PajHW4dxp4a', 'ID00000BIR51']

=== Per-Index Status ===
OK: 20IDA9RGpPIQwnwbb2 -> 5 PPs
OK: ID100003YS69 -> 3 PPs
OK: 9dIDzQLVeAf8d7xRZA -> 2 PPs
OK: 5eIDak9PajHW4dxp4a -> 4 PPs
OK: ID00000BIR51 -> 1 PPs

VALIDATION_RESULT: PASS
```

**Step 3: 告知发数改动**

```
=== Next Step: Configure Sender ===

Sender Task: //Manual Tasks/pipeline/send_kafka_to_access/pipeline_multi_merge

Changes:
1. REGION = 'ID'
2. data = [{
    "pp_id": "",
    "index_id": "20IDA9RGpPIQwnwbb2",
    "fix_type": 5,
    "multi_merge_info": {
        "main_index": "20IDA9RGpPIQwnwbb2",
        "other_indexs": ["ID100003YS69", "9dIDzQLVeAf8d7xRZA", "5eIDak9PajHW4dxp4a", "ID00000BIR51"]
    }
}]

Keep unchanged:
- version timestamp logic
- other configurations

Action: Save only, do not click Run
```

**Step 4: 告知执行方式**

```
=== Execution Instructions ===

Before execution:
- [ ] Control/Fusion tasks are running
- [ ] Validation passed (VALIDATION_RESULT: PASS)
- [ ] Confirmed indexes need to be merged
- [ ] Understand merge is irreversible
- [ ] Notified relevant stakeholders

Execution:
1. Open sender task
2. Click Run
3. Monitor execution log
4. Verify no errors
```

---

## 相关文档

- [Pipeline3.0 Split, Merge, Offline, And Label Operations](pipeline3-operation-split-merge-offline-label.md)
- [ID region Merge操作记录](ID_multi_merge_10indexes.md)
