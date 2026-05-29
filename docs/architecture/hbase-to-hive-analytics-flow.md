# HBase To Hive Analytics Flow

## Purpose
说明 `pipeline-stream` 主处理链路为什么会把数据沉淀到 HBase，再同步到 Hive，并在 Hive 侧基于解析后的 schema 做统计分析。

## Scope
覆盖这条分析链路：

`预处理 -> access kafka -> access -> standardization -> aggregate -> control -> fusion -> HBase -> Hive -> schema 解析 -> SQL 分析`

这里只讲全链路分析视角，不展开每个模块内部实现细节。

## Why This Is A Separate Architecture Topic
这部分不适合放在单一模块文档里，因为它同时跨越：

- 上游离线预处理
- Flink 主链路
- HBase 在线存储
- Hive 离线分析
- schema 解析与分析视图沉淀

所以它本质上是“跨模块数据分析架构”，更适合放在 `docs/architecture/`。

## End-To-End View
```text
offline raw source
  -> preprocess / clean / reshape
  -> send to access kafka
  -> access
  -> standardization
  -> aggregate
  -> control
  -> fusion
  -> write HBase
  -> HBase to Hive sync
  -> parse raw columns / JSON into schema views
  -> SQL analysis / monitoring / ad-hoc investigation
```

## Processing Layer Vs Analysis Layer

### Processing layer
在线处理主链路是：

- 预处理
- Kafka 投递
- Access
- Standardization
- Aggregate
- Control
- Fusion / Distribute

这一层的目标是：

- 接入原始数据
- 生成标准化 `PP`
- 聚合与控制关系
- 产出最终 `Index`
- 驱动下游在线使用

### Storage layer
链路中的关键中间态和最终态主要沉淀在 HBase：

- `ODS`
- `PP`
- `Index`
- 各类关系表
- 各类缓存/映射表

这一层的目标是：

- 服务在线读写
- 提供状态持久化
- 支撑链路重入、回放、融合和查询

### Analysis layer
为了方便统计分析，HBase 会同步到 Hive。

Hive 层通常分成两步：

1. `hbase2hive`
   把 HBase 原始列同步到 Hive 原表

2. `解析`
   把原始列，尤其是 JSON 大字段，进一步解析成：
   - 明细分析表
   - 轻量视图
   - SQL 可直接使用的字段

最后才是：

3. `基于解析后的表分析`
   做统计、排查、专项分析、监控和 ad-hoc SQL

## Why Not Analyze HBase Directly
直接分析 HBase 有几个问题：

- 不适合复杂聚合和大范围扫描
- JSON 大字段不方便直接做批量统计
- 不适合跨表 join
- 不适合沉淀通用分析 SQL

所以更合理的方式是：

- HBase 负责在线状态
- Hive 负责离线统计与分析

## Recommended Analysis Path
建议把分析链路固定成下面这套习惯：

1. 先确定问题发生在哪一层
- ODS 输入问题
- PP 标准化问题
- Index 融合结果问题
- 关系表问题
- cache / mapping 命中问题

2. 再决定查哪类 HBase/Hive 数据
- 原始接入：查 `ODS`
- 标准化结果：查 `PP`
- 最终簇：查 `Index`
- 绑定关系：查关系表
- 特殊逻辑命中：查 mapping/cache 表

3. 优先查 Hive 解析表，而不是直接查 HBase 原始镜像
- 先用解析表跑统计
- 再在必要时回到原始 JSON 追细节

## Data Layers In Hive
从分析角度，Hive 侧建议至少区分 3 层：

### Layer 1: Raw sync tables
特点：

- 直接由 `hbase2hive` 同步
- 保留 rowkey 和原始列
- 通常只有 `rowkey + info + dt`

用途：

- 兜底排查
- 校验同步是否完整
- 做最原始的 JSON 追查

### Layer 2: Parsed schema views or tables
特点：

- 按 `PPSchema`、`IndexSchema`、`ODSContent` 等逻辑结构解析
- 把高频字段单独抽出来

用途：

- 大部分日常分析
- 统计报表
- 异常排查
- SQL join

### Layer 3: Topic-specific marts
特点：

- 面向具体问题再加工
- 例如：
  - `pp core`
  - `index core`
  - `pp-index relation`
  - `hot-fix analysis`
  - `ad3 correction analysis`

用途：

- 降低重复写 JSON path 的成本
- 提高排查速度

## What Should Live In Architecture
适合放在 `docs/architecture/` 的内容：

- 为什么要 `HBase -> Hive`
- 分析链路怎么接在主处理链路后面
- 原表、解析表、专题表的分层关系
- 什么时候查原始镜像，什么时候查解析表

不适合全塞进这篇里的内容：

- 每张表的具体 rowkey 和 JSON path
- 每类 schema 的详细字段说明
- 每个国家的标准化字段映射

这些更适合放在共享 schema 文档里。

## Related Detailed Docs
- HBase/Hive 表结构、rowkey、JSON path、SQL 模板：
  [hbase-hive.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/hbase-hive.md)
- PP 结构：
  [pp.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/pp.md)
- ODS 结构：
  [ods.md](/Users/wei.hehw/cursor/pipeline-stream/docs/shared/schemas/ods.md)

## Suggested Directory Convention
如果后面继续补这部分文档，建议这样放：

- `docs/architecture/`
  - 放“为什么这样设计”
  - 放“主链路和分析链路怎么衔接”

- `docs/shared/schemas/`
  - 放“HBase/Hive 表结构”
  - 放“schema 解析字段”
  - 放“SQL 模板”

- `docs/runbooks/`
  - 放“怎么跑分析”
  - 放“怎么注册 hbase2hive”
  - 放“怎么排查同步异常”

## Practical Rule
后面遇到分析需求时，建议默认遵循这条：

- 先在 `architecture` 里讲清链路和分层
- 再在 `shared/schemas` 里落表结构和解析口径
- 最后根据具体问题给 SQL

这样文档不会混乱，也最利于后续让 Codex/Hermes 直接基于文档生成分析 SQL。
