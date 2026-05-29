# ID region Merge操作记录

## 概述

本文档记录ID region的merge操作。详细流程请参考 [Merge操作通用方案](merge-operation-template.md)。

---

## 操作1：10个Index合并（示例）

| 项目 | 值 |
|------|-----|
| Region | ID |
| Main Index | ID_01 |
| Other Indexs | ID_02, ID_03, ID_04, ID_05, ID_06, ID_07, ID_08, ID_09, ID_10 |
| Fix Type | 5 |
| 验证代码 | /tmp/validate_index_merge.py |
| Sender | pipeline_multi_merge |

### 操作记录

| 时间 | 操作 | 结果 | 备注 |
|------|------|------|------|
| - | 生成验证代码 | ✅ | /tmp/validate_index_merge.py |
| - | 执行验证 | - | 待执行 |
| - | 配置sender | - | 待验证通过后 |

---

## 操作2：5个Index合并

| 项目 | 值 |
|------|-----|
| Region | ID |
| Main Index | 20IDA9RGpPIQwnwbb2 |
| Other Indexs | ID100003YS69, 9dIDzQLVeAf8d7xRZA, 5eIDak9PajHW4dxp4a, ID00000BIR51 |
| Fix Type | 5 |
| 验证代码 | /tmp/validate_ID_merge_5indexes.py |
| Sender | pipeline_multi_merge |

### 发数配置

```python
# pipeline_multi_merge 配置
REGION = 'ID'

data = [{
    "pp_id": "",
    "index_id": "20IDA9RGpPIQwnwbb2",
    "fix_type": 5,
    "multi_merge_info": {
        "main_index": "20IDA9RGpPIQwnwbb2",
        "other_indexs": ["ID100003YS69", "9dIDzQLVeAf8d7xRZA", "5eIDak9PajHW4dxp4a", "ID00000BIR51"]
    }
}]
```

### 操作记录

| 时间 | 操作 | 结果 | 备注 |
|------|------|------|------|
| 2026-05-27 | 生成验证代码 | ✅ | /tmp/validate_ID_merge_5indexes.py |
| 2026-05-27 | 设计方案 | ✅ | 按通用模板输出4步流程 |
| - | 执行验证 | - | 待执行 |
| - | 配置sender | - | 待验证通过后 |

---

## 相关文档

- [Merge操作通用方案](merge-operation-template.md)
- [Pipeline3.0 Split, Merge, Offline, And Label Operations](pipeline3-operation-split-merge-offline-label.md)
