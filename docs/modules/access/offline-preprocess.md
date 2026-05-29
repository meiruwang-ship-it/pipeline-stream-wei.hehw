# Access Offline Preprocess

## Purpose
沉淀 `access` 上游离线预处理脚本的输入、输出、转换规则和调试方式。

## Scope
主要针对 Python 或脚本型预处理任务。

## Current Code Layout
代码位于 `access_tools/preprocess/src/access_preprocess/`，当前按国家拆目录：
- `br`
- `id`
- `my`
- `ph`
- `th`
- `vn`

各目录下继续按 source 拆脚本，例如：
- `my_google_preprocess_insert.py`
- `my_user_preprocess_insert.py`
- `th_user_preprocess_insert.py`
- `vn_foody_preprocess_insert.py`

## Common Processing Pattern
从现有脚本看，预处理普遍遵循下面模式：

1. 用 PySpark + Hive 读取原始表或原始 HDFS 分区
2. 解析原始字段，补齐经纬度、地址组成、唯一键等
3. 做 region/source 特定过滤
4. 按地址或管理区组合去重
5. 与历史临时层数据比对，只保留增量
6. 统一封装为 `content_str + source + region + grass_date`
7. 追加写入 `stream_pipeline_ods_tmp_3`

## Example: MY Google
参考 `access_tools/preprocess/src/access_preprocess/my/my_google_preprocess_insert.py`：
- 读取多个 Google 来源分区，包括 geocoding、reverse geocoding、ac 请求结果
- 解析 `google_result` JSON，展开 `results`
- 过滤出 `region == 'MY'`
- 提取 `latitude` / `longitude`
- 根据 `formatted_address` 构造 `hash_key`
- 将结果统一映射到 ODS 中间结构
- 使用 `full_raw_address` 做去重
- 与历史 `stream_pipeline_ods_tmp_3/region=MY/source=google` 做 diff
- 将新增数据写回临时层

## Example: TH User
参考 `access_tools/preprocess/src/access_preprocess/th/th_user_preprocess_insert.py`：
- 从 Hive 表 `map_poi.ods_user_address_dim_tab_df_v3` 读取 TH 用户地址
- 从 `_decoded_extinfo` 解析经纬度
- 过滤非泰文地址
- 使用 `city + state + address` 组合生成 `unique_id`
- 按 `state + city + address` 去重，优先保留有坐标的记录
- 使用候选库补齐缺失坐标
- 与历史临时层数据比对后写入 `stream_pipeline_ods_tmp_3`

## Output Contract
预处理输出通常包含这些字段：
- `content_str`: JSON 字符串，封装 source 真实业务字段
- `source`
- `region`
- `grass_date`

部分脚本还会保留用于去重或回查的辅助字段，例如：
- `full_raw_address`
- `unique_id`

## Unique ID 生成规范

**默认规则**：使用**行政区划+地址**去重，而非经纬度或用户ID。

### 标准模式
```python
import hashlib

def generate_unique_id(addr, ad1, ad2, region, source):
    """生成基于行政区划+地址的唯一标识"""
    # 标准化处理
    addr_clean = str(addr).strip().lower() if addr else ""
    ad1_clean = str(ad1).strip().lower() if ad1 else ""
    ad2_clean = str(ad2).strip().lower() if ad2 else ""
    
    # 组合字符串：ad1 + ad2 + addr + region
    full_raw_address = f"{ad1_clean},{ad2_clean},{addr_clean},{region}"
    hash_value = hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
    unique_id = f"{source}_{hash_value}"
    
    return unique_id, full_raw_address
```

### 字段说明
- `unique_id`: `{source}_{sha256_hash}`，用于唯一标识
- `full_raw_address`: `ad1,ad2,addr,region`，用于去重比较

### 去重逻辑
```python
# 基于 full_raw_address 去重，优先保留经纬度不为空的记录
df_rdd = df_rdd \
    .map(lambda record: (record['full_raw_address'], record)) \
    .reduceByKey(filter_duplicates) \
    .map(lambda x: x[1])
```

### 特殊情况处理
1. **无行政区划字段**：使用 `addr,region` 组合
2. **地址拼接**：部分 source 使用 `formatted_address`（如 google）
3. **buyer/seller 拆行**：unique_id 需包含行类型标识

### 参考示例
- `my_foody_preprocess_insert.py`: `delivery_address + delivery_state + delivery_city + delivery_district + region`
- `my_google_preprocess_insert.py`: `formatted_address`（直接使用）
- `th_user_preprocess_insert.py`: `city + state + address`

## Runtime Shape
常见运行参数：
- `--grass_date`

脚本通常自带 Spark/Yarn 配置，例如：
- Python 运行环境归档
- `map-dev` 队列
- executor 资源
- dynamic allocation

## Risks And Notes
- 目前脚本是按国家和 source 分散维护，字段口径容易漂移
- 历史上存在过脚本命名不统一问题，后续新增脚本建议统一命名规范
- 中间层高度依赖历史分区做 diff，回灌或补数时要确认历史口径
- 预处理输出依赖 `content_str` 统一封装，字段改动会直接影响 producer 和 Flink 输入

## Related Code
- `access_tools/preprocess`
- `scripts`
- `examples/standardization-local-mock`

## Related Config
- 补充对应的作业参数、环境变量和外部依赖
