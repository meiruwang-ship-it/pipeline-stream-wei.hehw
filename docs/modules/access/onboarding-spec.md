# Access Onboarding Spec

## Purpose
定义新增 `access` 上游接入时必须满足的最小规范，供人和 Agent 统一执行。

## Scope
覆盖：
- preprocess 输出要求
- producer 输入与发送要求
- 目录、命名和文档更新要求

不覆盖：
- `standardization` 下游业务逻辑
- Flink 作业部署细节

## Target Outcome
一个新的 `region/source` 接入完成后，应满足：
1. 原始数据能被 preprocess 消化
2. preprocess 产物能落到统一 HDFS 中间层
3. producer 能把中间层数据发到 `access` Kafka
4. `access` Flink 能消费并解析
5. 文档和 manifest 已同步更新

## Required Directory Conventions

### Preprocess
- 代码目录：`access_tools/preprocess/src/access_preprocess/<region>/`
- 文件命名：`<region>_<source>_preprocess_insert.py`
- `region` 用小写目录，文件名前缀也使用小写国家码

示例：
- `access_tools/preprocess/src/access_preprocess/th/th_user_preprocess_insert.py`
- `access_tools/preprocess/src/access_preprocess/vn/vn_google_preprocess_insert.py`

### Producer
- 例行投递：`access_tools/producer/src/access_producer/routine/<region>_routine_send_access_kafka.py`
- 非例行投递：`access_tools/producer/src/access_producer/non_routine/<region>_send_access_kafka.py`

## Required Preprocess Output
preprocess 产物至少应包含：
- `content_str`
- `source`
- `region`
- `grass_date`

建议保留的辅助字段：
- `full_raw_address`
- `unique_id`

## Required Preprocess Behavior
新增 preprocess 脚本至少应完成：
1. 从 Hive/HDFS 读取原始数据
2. 解析原始字段
3. 补齐最基本的地址/经纬度/唯一键信息
4. 做 source 自身必要过滤
5. 做去重
6. 与历史中间层做 diff 或明确说明为什么不做
7. 将结果写入统一 HDFS 中间层

## HDFS Intermediate Layer Contract
统一中间层路径：

```text
hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=<REGION>/source=<SOURCE>/grass_date=<DATE>
```

要求：
- `region` 使用大写国家码
- `source` 使用接入方标准 source 名
- `grass_date` 与作业参数保持一致

## Producer Input Contract
producer 默认读取 HDFS 中间层数据，并发送整行 JSON。

发送前至少要确保：
- `content_str` 存在
- `source` 存在
- `region` 存在
- `version` 会在 producer 阶段补齐或生成

## Kafka Contract
- `test` 环境发往 `map_poi_access_test`
- `prod` 环境发往 `map_poi_access`

新增接入时不得绕开这一入口，除非有明确专题方案和文档说明。

## Source Naming Rules
- 推荐使用当前仓库已有 source 口径
- `spx_driver` 这类下游真实 source 名优先于简写 `spx`
- 如果脚本内部使用简写，必须在文档中明确映射关系

## Agent Decision Inputs
为了让 Agent 后续可自动判断，新接入至少需要明确这些输入：
- `region`
- `source`
- 原始数据位置
- 原始数据格式
- 是否需要 routine producer
- 是否只做专题 non-routine 投递
- 是否已有最相近脚本模板

## 必备信息清单 (Required Information Checklist)
设计接入方案前，必须收集以下信息。缺少任何一项都可能导致方案不可执行或存在风险。

### 一、基础标识信息（必填）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **region** | 大写国家码 | `MY`, `ID`, `TH` 等 |
| **source** | 数据源标识 | 必须明确是新命名还是沿用已有命名，检查 `AccessUtil.java` |
| **接入类型** | 决策关键 | 临时一次性（non-routine）<br>正式长期（routine）<br>热修复（hot-fix）<br>回灌/补数（replay/backfill） |

### 二、原始数据信息（必填）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **原始数据位置** | 数据来源 | Hive 表名（如 `dev_map_poi.tmp_xxx`）<br>HDFS 路径<br>其他格式（JSONL, CSV, Parquet） |
| **原始数据格式和样本** | 字段结构 | 至少提供 **1-3 行样本数据**<br>字段名列表和类型<br>特殊字段说明（嵌套结构、数组） |
| **原始数据规模** | 处理量级 | 单次数据量（行数/大小）<br>是否需要分批处理 |

### 原始数据字段要求（必查）
原始数据必须包含以下字段类别才能满足接入要求。缺少任何一类都可能导致接入失败。

#### 最小字段要求
| 字段类别 | 最小要求 | 说明 | 示例 |
|----------|----------|------|------|
| **唯一标识** | 至少一个自然唯一键<br>或可生成 `unique_id` 的字段组合 | 用于记录去重和关联 | `id`, `poI_id`, `order_id`, `ery_id`<br>或 `address` + `state` + `city` 组合 |
| **地址信息** | 至少一个地址字段 | 用于生成 `full_raw_address` 和 `unique_id` | `address`, `formatted_address`, `delivery_address`, `buyer_address` |
| **坐标信息** | 经纬度（数值类型） | POI定位必需，必须是数值类型（double） | `latitude`/`longitude` 或 `lat`/`lon` |
| **区域标识** | 明确的 region | 可从数据内容推断或手动指定 | `MY`, `ID`, `TH` 等大写国家码 |

#### 根据接入类型的额外字段要求
| 接入类型 | 额外字段要求 | 说明 |
|----------|--------------|------|
| **跳过preprocess** | 原始字段名必须与目标Flink Schema字段名**完全一致**<br>必须包含Schema要求的所有必填字段 | 适合字段已对齐的临时数据 |
| **需要preprocess** | 需要行政区划字段（`state`, `city`, `district` 等）用于生成 `unique_id`<br>如果缺少行政区划，至少需要完整的地址字符串 | 适合需要字段映射、生成唯一键的数据 |
| **正式例行接入** | 需要有时间字段（如 `create_time`, `update_time`）用于增量处理<br>需要稳定的唯一标识字段 | 适合长期、定期更新的数据源 |

#### 字段质量要求
| 要求类别 | 具体要求 | 风险说明 |
|----------|----------|----------|
| **数据类型** | 经纬度必须是数值类型（double）<br>地址字段必须是字符串类型 | 类型错误会导致Flink解析失败 |
| **编码格式** | 地址信息必须是UTF-8编码<br>支持多语言字符 | 编码问题会导致乱码或解析错误 |
| **空值处理** | 明确哪些字段允许为空<br>坐标字段不应为空 | 空坐标会导致POI无法定位 |
| **字段命名** | 字段名使用英文小写+下划线<br>避免特殊字符和空格 | 命名不规范可能导致解析问题 |

### 三、Preprocess 决策信息（必填）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **唯一标识情况** | 是否有自然唯一键 | 如有：字段名（如 `ery_id`, `poi_id`）<br>如无：需生成 `unique_id`（必须建 preprocess） |
| **字段对齐情况** | 与 Flink Schema 匹配度 | 原始字段名是否直接匹配？<br>是否需要字段重命名/重组？ |
| **特殊处理需求** | 复杂转换需求 | 是否需要 buyer/seller 拆行？<br>是否需要与历史数据 diff 去重？<br>是否需要嵌套结构拼装（如平铺字段→PPSchema）？<br>是否需要数据清洗/过滤？ |

### 四、Java 注册状态（必查）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **Java 侧支持情况** | 注册检查 | `AccessUtil.java` 中是否有对应常量？<br>`Core.java` 中是否有路由分支？<br>是否存在对应的 Schema 类？ |
| **Schema 字段要求** | 下游解析要求 | 目标 Schema 需要哪些必填字段？<br>字段类型（String, Double, Map, 嵌套结构）？<br>特殊格式要求（经纬度精度、日期格式）？ |

### 五、执行环境和约束（必填）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **执行环境** | 操作范围 | 是否允许 test 环境验证？<br>是否涉及生产环境操作（需明确授权）？ |
| **时间要求** | 截止时间 | 目标 `grass_date` 或日期范围？<br>是否有截止时间压力？ |
| **数据敏感性** | 安全要求 | 是否包含敏感信息（PII, 地理位置）？<br>是否有脱敏要求？ |

### 六、下游依赖和验证（建议）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **下游消费者** | 数据用途 | 数据将被哪些下游模块使用？<br>下游对数据格式有何特殊要求？ |
| **验证标准** | 成功标准 | 如何验证接入成功（Kafka offset 增长、Flink 日志无错误）？<br>是否需要数据质量检查（字段完整性、坐标有效性）？ |

### 七、文档和维护（必填）
| 信息项 | 说明 | 示例/要求 |
|--------|------|-----------|
| **文档更新范围** | 维护要求 | 是否需要更新 `coverage-matrix.md`？<br>是否需要更新 `access-manifest.yaml`？<br>是否需要更新其他相关文档？ |

### 信息收集模板（可直接使用）
```
## 接入需求信息收集

### 基础信息
- region: 
- source: 
- 接入类型: [临时一次性/正式例行/热修复/回灌补数]

### 原始数据
- 数据位置: [Hive表名/HDFS路径/其他]
- 数据格式: [字段列表/样本数据]
- 数据规模: [行数/大小]

### Preprocess 需求
- 是否有自然唯一键: [是/否，字段名]
- 字段是否对齐: [是/否，差异说明]
- 特殊处理: [拆行/去重/嵌套/清洗]

### Java 注册
- AccessUtil.java: [已注册/未注册]
- Core.java: [已注册/未注册]
- Schema 类: [存在/需新建]

### 执行约束
- 执行环境: [test/prod]
- 时间要求: 
- 数据敏感性: 

### 验证标准
- 成功标准: 
- 质量检查: 
```

### 关键风险提醒
1. **缺少样本数据** → 无法判断字段对齐，可能导致 content_str 解析失败
2. **未检查 Java 注册** → 数据发送后被 Flink 静默丢弃
3. **未明确接入类型** → 可能错误修改 routine/merge 脚本
4. **未提供唯一键信息** → 无法决定是否需要 preprocess
5. **未说明数据规模** → 可能导致单次发送超时或内存溢出

## Mandatory Doc Updates
新增一个正式接入后，至少同步更新：
- `docs/modules/access/coverage-matrix.md`
- `docs/modules/access/offline-preprocess.md` 或对应专题文档
- `docs/modules/access/kafka-producer.md` 如有新模式
- `docs/modules/access/access-manifest.yaml`

## Minimum Validation Checklist
1. preprocess 跑通并生成 HDFS 分区
2. HDFS 分区中字段满足最小契约
3. producer 发送成功并有 Kafka offset 增长
4. `access` Flink 无反序列化错误
5. trace 中无明显输入结构异常

## Non-Routine Constraints

非例行接入的改动范围约束：

- 只改 `*_send_access_kafka.py`（追加 SQL 段或注释/激活）
- **不改** `*_routine_send_access_kafka.py`（例行脚本）
- **不改** `*_merge_full_table.py`（除非用户明确要求做全量表合并）
- 预处理需要字段重组、生成唯一键(unique_id)等操作时建独立脚本，不需要时直接读 Hive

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

### 特殊情况处理
1. **无行政区划字段**：使用 `addr,region` 组合
2. **地址拼接**：部分 source 使用 `formatted_address`（如 google）
3. **buyer/seller 拆行**：unique_id 需包含行类型标识

## Common Pitfalls

- `source` 名称与 Flink 注册名不一致（如上游叫 `st`，Flink 注册的是 `stvw`）。接入前必须查 `AccessUtil.java`
- `content_str` 不是 JSON 字符串而是嵌套 JSON 对象
- `grass_date` 格式不一致（YYYY-MM-DD vs YYYYMMDD）
- preprocess 写入路径和 producer 读取路径不一致
- Java 改动后未验证是否持久化到磁盘（需 `grep` 或 `git diff` 确认）
- **stvw 源特殊性**：需要嵌套 `pp_schema` 结构，平铺字段必须拼装后才能反序列化；`unique_id` 由算法侧生成（version_id + link_id + panoid_id + 唯一索引），不是普通 hash；消息类型取决于 `index_id` 是否存在

## Special Source Considerations

### stvw 源注意事项
1. **嵌套结构**：stvw 需要 `pp_schema` 或 `pp` 嵌套结构，不能直接使用平铺字段
2. **unique_id 生成**：由算法侧生成，格式为 `version_id + link_id + panoid_id + 唯一索引`，不是普通 hash
3. **消息类型**：取决于 `index_id` 是否存在
   - `index_id` 不为空 → `hot_fix_update`（绑定指定簇）
   - `index_id` 为空 → `new_poi`（自然入库）
4. **区域限制**：当前仅支持 ID 区域，其他区域接入需确认 Java 路由是否支持
5. **已有示例**：参考 `id_send_access_kafka.py` 中的 SQL 段

## 自动表分析要求（用户强制要求）

**当用户提供 Hive 表名要求接入时，必须先去 Data Suite 完成只读可接入分析，然后再给出接入方案。**

这是一条前置门禁：不能只凭表名、source 名或历史经验直接写方案；也不能只创建 handoff request 后就输出最终方案。最终方案必须引用实际执行过的 Data Suite `DESCRIBE` 和样例查询结果。若当前无法执行 Data Suite，应明确说明阻塞点，并请用户提供查询结果。

### 触发条件
当用户说以下内容时，自动触发表分析：
- "接入XX，原始表XXX"
- "给我接入方案，表名XXX"
- "我要接入XX的一个数据源YYY，表名ZZZ"
- 任何包含具体 Hive 表名的接入请求

### 自动执行流程
1. **在 Codex 桌面/应用会话中先尝试 Chrome Codex 插件控制当前已登录 Chrome**，进入 Data Suite Studio；不得因为存在旧 approved handoff request 就跳过插件尝试
2. **新建 manual task**
3. **执行只读 SQL**（`DESCRIBE` + `SHOW CREATE TABLE` + `SHOW PARTITIONS` + `SELECT ... LIMIT 10`，按表实际分区情况加过滤）
4. **如果 Chrome Codex 插件实际不可用**，创建并校验 handoff request，或请用户在 Data Suite 中执行同一组只读 SQL 并提供结果
5. **禁止使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite**，包括创建 manual task、登录或执行 SQL
6. **记录 Data Suite 执行结果**（成功 SQL、失败 SQL、样例返回情况、结果路径）
7. **检查接入条件**（根据「原始数据字段要求」）：
   - 是否有唯一标识字段
   - 是否有地址信息字段
   - 是否有坐标信息字段
   - 是否有 region 字段
8. **在方案中包含分析结果和证据**

### 输出格式
```
## 自动表分析结果

### 表结构
[DESCRIBE 结果]

### 样例数据分析
[10条数据摘要]

### 接入条件检查
| 检查项 | 状态 | 说明 |
|--------|------|------|
| 唯一标识 | ✅/❌ | [具体字段] |
| 地址信息 | ✅/❌ | [具体字段] |
| 坐标信息 | ✅/❌ | [具体字段] |
| 区域标识 | ✅/❌ | [具体字段] |

### 接入方案
[基于分析结果的完整方案]
```

### 实现方式
- Codex 桌面/应用会话必须先尝试 Chrome Codex 插件操作用户已登录 Chrome 的 Data Suite
- 如果没有现成的 `browser` 变量或显式 `@chrome` 工具，但 `mcp__node_repl__js` 可用，先通过 `/Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs` bootstrap Chrome 插件客户端，再判断插件是否可用
- Chrome Codex 插件实际不可用、需要异步交接或由 Hermes 发起时，使用 Handoff 流程创建 request（参考 `agent-usage.md` 的 Handoff 流程）
- `.agent_handoff/requests/approved/` 中存在旧 request 不能作为跳过 Chrome Codex 插件尝试的依据
- 不使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite
- 通过 Data Suite 执行已确认的只读 SQL，不允许用未确认 SQL、Spark、Kafka 或生产写操作替代
- 如果无法自动进入 Data Suite，则让用户手动执行同一组 SQL 并提供结果；在结果缺失前只输出阻塞说明，不输出最终接入方案

## Related Docs
- [offline-preprocess.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/offline-preprocess.md)
- [kafka-producer.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/kafka-producer.md)
- [coverage-matrix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/coverage-matrix.md)
