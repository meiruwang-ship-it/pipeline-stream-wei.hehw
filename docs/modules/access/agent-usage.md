# Access Agent Usage

## Purpose
说明如何让 Agent / Hermes 基于当前仓库的 `access` 文档和脚本处理新数据接入、预处理、补数、重放和 hot-fix 任务。

这份文档面向两类读者：
- 人：知道怎样把需求描述清楚
- Agent：知道拿到需求后应该按什么边界行动

## Knowledge Layout
当前知识分三层：

| Layer | File | Purpose |
| --- | --- | --- |
| 全局行为边界 | `/Users/wei.hehw/.hermes/SOUL.md` | 约束 Hermes 不跨项目乱套规则，不擅自执行生产动作 |
| 项目级 Agent 规则 | `AGENTS.md` | 固定 `pipeline-stream` 的 access 接入判断流程和安全边界 |
| 业务知识库 | `docs/modules/access/*` + `access_tools/*` | 具体接入规范、字段契约、模板脚本和运维流程 |

原则：
- 项目知识放在 `AGENTS.md` 和 `docs/modules/access`，不要塞进全局 `SOUL.md`
- Agent 先读项目规则，再读具体文档和脚本
- 如果文档和脚本冲突，先指出冲突，不要静默选择

## How To Start Hermes
在项目根目录启动：

```bash
cd /Users/wei.hehw/cursor/pipeline-stream
hermes chat --checkpoints
```

如果已经安装 `pipeline-access` skill，也可以显式预加载：

```bash
cd /Users/wei.hehw/cursor/pipeline-stream
hermes chat -s pipeline-access --checkpoints
```

`--checkpoints` 用于给文件修改留回滚点。首次会话不需要 `--continue`，只有命名过历史 session 后才使用：

```bash
hermes chat --continue pipeline-access --checkpoints
```

## Minimum Inputs For New Data
向 Agent 提接入需求时，必须提供完整信息。完整清单详见 `onboarding-spec.md` 的「必备信息清单」和「原始数据字段要求」章节。

### 必备信息（摘要）
| 类别 | 必填信息 | 说明 |
|------|----------|------|
| **基础标识** | `region`, `source`, 接入类型 | 决定目录、分区、Java路由和改动范围 |
| **原始数据** | 数据位置、格式、样本、规模 | 决定读取和解析方式 |
| **Preprocess** | 唯一标识、字段对齐、特殊处理需求 | 决定是否需要preprocess脚本 |
| **Java注册** | 注册状态、Schema要求 | 决定是否需要修改Java代码 |
| **执行约束** | 环境、时间、敏感性 | 决定执行方式和安全边界 |
| **验证标准** | 成功标准、质量检查 | 决定验证方案 |

### 原始数据最小字段要求
原始数据必须包含以下字段类别才能满足接入要求：

| 字段类别 | 最小要求 | 说明 |
|----------|----------|------|
| **唯一标识** | 至少一个自然唯一键或可生成 `unique_id` 的字段组合 | 用于记录去重和关联 |
| **地址信息** | 至少一个地址字段 | 用于生成 `full_raw_address` 和 `unique_id` |
| **坐标信息** | 经纬度（数值类型） | POI定位必需，必须是数值类型（double） |
| **区域标识** | 明确的 region | 可从数据内容推断或手动指定 |

**详细要求请参考 `onboarding-spec.md` 的「原始数据字段要求」章节。**

### 信息收集模板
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

**如果缺少这些信息，Agent 应该先问，不应直接写脚本。**

## Prompt Template: Plan First
推荐先让 Agent 只出方案：

```text
我要接入一个新数据源，请按 AGENTS.md 和 docs/modules/access 的规则先做方案，不要先改代码。

region=SG
source=xxx
接入类型=正式长期接入 / 一次性补投 / hot-fix / 不确定
原始数据位置=...
原始数据格式=Hive 表 / parquet / json / csv
grass_date=2026-05-13
样例字段：
- id:
- address:
- latitude:
- longitude:

样例数据：
...

请输出：
1. 应该走 preprocess、routine producer、non-routine producer 还是 hot-fix
2. 当前最接近的模板脚本
3. 需要新增或修改的文件
4. 字段契约是否满足
5. Java routing / schema 有没有风险
6. 哪些问题需要我确认

不要执行 spark-submit，不要发 Kafka，不要写 prod。
```

## Prompt Template: Implement After Approval
方案确认后再让 Agent 改代码：

```text
按刚才方案实现代码改动。

要求：
- 保持改动范围只在 access 接入相关文件
- 复用现有模板风格
- 完成后运行：
  python3 access_tools/generate_access_catalog.py
  python3 access_tools/validate_access_catalog.py

不要执行 spark-submit，不要发 Kafka，不要写 prod。
```

## Prompt Template: Non-Routine Replay
一次性补投或重放时：

```text
我要做一次 non-routine 重放，请先只做方案。

region=SG
join_key=pp_id / unique_id / index_id
输入样本位置=...
目标 source=...
目标日期=...
是否允许发 test Kafka=否 / 是

请先判断：
1. 是否可以复用 rerun_by_pp_id.py
2. 是否需要改 non_routine producer
3. 是否需要从 map_pipeline_after_preprocess_df 回取 content_str
4. 是否存在重复发送或 join 放大的风险
```

## Prompt Template: Hot-Fix
hot-fix 任务应该显式说明修复类型：

```text
我要做 hot-fix，请先只做方案。

region=...
fix_type=update / delete / new / address_std / data_mining
目标对象=index_id / pp_id / unique_id
输入数据位置=...
样例字段=...

请按 hot-fix-onboarding-spec.md 判断 content_str 和外层消息是否满足契约。
不要发 Kafka。
```

## Expected Agent Output
Agent 的方案输出应包含：

1. **Decision**：选择 preprocess / routine / non-routine / hot-fix / only docs
2. **Evidence**：引用的 manifest、coverage、模板脚本、Java routing
3. **File Plan**：准备新增或修改哪些文件
4. **Field Contract**：`content_str/source/region/grass_date/version` 是否满足
5. **Risk**：source 命名、Java schema、重复投递、join 放大、prod 写入风险
6. **Questions**：需要用户确认的问题
7. **Validation**：本地可做的检查和禁止擅自执行的动作

## Execution Boundaries
Agent 不应擅自执行：

- `spark-submit`
- Kafka 发送
- 生产 workflow
- prod HDFS 写入
- prod Hive 表写入

除非用户明确说：

```text
允许你执行 xxx 命令，本次目标环境是 test/prod，输入路径是 xxx。
```

## Documentation Maintenance
新增或修改接入脚本后，必须刷新并校验 catalog：

```bash
python3 access_tools/generate_access_catalog.py
python3 access_tools/validate_access_catalog.py
```

正式接入通常还要确认是否更新：
- `docs/modules/access/offline-preprocess.md`
- `docs/modules/access/kafka-producer.md`
- `docs/modules/access/source-contracts.md`
- `docs/modules/access/examples.md`
- `docs/modules/access/access-manifest.yaml`

## Handoff 流程（V2）

对于需要执行 Data Suite 查询的任务，在 Codex 桌面/应用会话中必须先尝试 Chrome Codex 插件，由 Codex 使用该插件控制用户当前已登录的 Chrome，进入 `https://datasuite.shopee.io/studio` 新建 manual task，并且只执行只读 SQL。

`.agent_handoff/requests/approved/` 中存在旧 request 不能作为跳过 Chrome Codex 插件尝试的依据；旧 request 只表示曾经生成过交接任务，不表示当前插件不可用。

优先级：

1. **Chrome Codex 插件**：默认执行方式，复用当前 Chrome 登录态、SSO 和内部权限
2. **Handoff request**：仅当任务由 Hermes 发起且需要异步交接、当前不是 Codex 可控浏览器环境、或 Chrome Codex 插件实际连接失败时使用
3. **用户手动提供结果**：Chrome Codex 插件不可用时，让用户在 Data Suite 执行同一组只读 SQL 并提供结果

禁止：

- 不使用 Chrome DevTools MCP 操作 Data Suite、创建 manual task、登录或执行 SQL
- 不使用 Codex 内置浏览器操作 Data Suite、创建 manual task、登录或执行 SQL

### Chrome Codex 插件接口发现

新会话不会继承上一轮已经建立的 Chrome 连接对象。因此不能因为当前上下文里没有现成的 `browser` 变量，或没有显式 `@chrome` 工具，就直接判定“当前会话没有可调用的 Chrome Codex 插件接口”。

在 Codex 桌面/应用会话中，如果 `mcp__node_repl__js` 可用，先通过本地 Chrome 插件客户端 bootstrap：

```js
const { setupAtlasRuntime } = await import('/Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs');
await setupAtlasRuntime({ globals: globalThis });
globalThis.browser = await agent.browsers.get('extension');
const tabs = await browser.user.openTabs();
```

如果能列出 Chrome 标签页，再从中选择 `https://datasuite.shopee.io/studio` 并执行 `browser.user.claimTab(...)`。只有当这个 bootstrap 因工具缺失、插件包缺失或连接失败而失败时，才视为本会话 Chrome Codex 插件不可用。

默认只读 SQL 范围：

```sql
DESCRIBE database.table_name;
SHOW CREATE TABLE database.table_name;
SHOW PARTITIONS database.table_name;
SELECT * FROM database.table_name LIMIT 10;
```

禁止执行任何写入、建表、删表、改表、覆盖、更新或生产状态变更 SQL。

当 Hermes 需要 Codex 代查 Data Suite，或需要把查询任务落盘交接时，使用 handoff 流程：

### 目录结构
```text
.agent_handoff/
  requests/
    pending/    # Hermes 写入的新任务
    approved/   # 校验通过，等待 Codex 执行
    rejected/   # 校验失败
    done/       # Codex 执行完成后归档
  results/      # Codex 写回执行结果
  schema/       # request 结构说明
```

### 使用流程
1. **生成 request**：写入 `.agent_handoff/requests/pending/<task_name>.json`
2. **校验 request**：`python3 tools/agent_handoff/orchestrator.py scan`
3. **执行或交接**：Codex 桌面/应用会话先尝试 Chrome Codex 插件；只有插件连接失败或需要异步交接时，才读取 approved request 并按其 SQL 执行/交接；插件不可用时，用户执行同一组只读 SQL 并提供结果
4. **结果写回**：Codex 将结果写入 `.agent_handoff/results/<task_name>/`
5. **归档**：`python3 tools/agent_handoff/orchestrator.py complete <task_name>`

### Request 格式
```json
{
  "version": 2,
  "task_type": "datasuite_presto_readonly_check",
  "target_url": "https://datasuite.shopee.io/studio",
  "folder": "Manual Tasks/wei.hehw/hermes/",
  "task_name": "check_xxx",
  "table_name": "database.table_name",
  "sample_limit": 10,
  "allow_execute": true,
  "result_path": ".agent_handoff/results/check_xxx",
  "queries": [
    {
      "name": "describe_table",
      "sql": "DESCRIBE database.table_name;"
    },
    {
      "name": "sample_rows",
      "sql": "SELECT * FROM database.table_name LIMIT 10;"
    }
  ]
}
```

### 安全校验规则
- 只允许 `DESCRIBE`、`SHOW CREATE TABLE`、`SHOW PARTITIONS` 和 `SELECT` 查询
- 禁止 `INSERT/CREATE/DROP/ALTER/DELETE/OVERWRITE/TRUNCATE/MERGE/UPDATE`
- `SELECT` 必须带 `LIMIT` 子句
- **默认不加 `grass_date` 和 `region` 限制条件**（用户偏好）

### 特殊情况
- **表没有 grass_date 分区**：直接使用 `SELECT * FROM table LIMIT 10`，不加 WHERE 条件
- **表没有 region 分区**：直接使用 `SELECT * FROM table LIMIT 10`，不加 WHERE 条件

### 相关工具
- `tools/agent_handoff/validate_datasuite_request.py` - 校验 request
- `tools/agent_handoff/orchestrator.py` - 状态流转和执行提示生成
- `docs/modules/access/coverage-matrix.md`

`access-manifest.yaml` 和 `coverage-matrix.md` 通常由 generator 更新，不要手动改，除非 generator 规则本身需要调整。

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
1. **先尝试 Chrome Codex 插件控制当前已登录 Chrome**，进入 Data Suite Studio；不得因为存在旧 approved handoff request 就跳过这一步
2. **新建 manual task**
3. **执行只读 SQL**（`DESCRIBE` + `SHOW CREATE TABLE` + `SHOW PARTITIONS` + `SELECT ... LIMIT 10`，按表实际分区情况加过滤）
4. **如果 Chrome Codex 插件实际不可用**，再创建 handoff request 并校验批准，或让用户执行同一组只读 SQL 后提供结果
5. **禁止使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite**
6. **记录 Data Suite 执行结果**（成功 SQL、失败 SQL、样例返回情况、结果路径）
7. **检查接入条件**：
   - 是否有唯一标识字段
   - 是否有地址信息字段
   - 是否有坐标信息字段
   - 是否有 region 字段
8. **在方案中包含分析结果和证据**

### 表分析经验沉淀
- `DESCRIBE` 已经足够发现硬性缺口时，不要为了等样例无限阻塞方案输出；要明确标注“样例未返回/未获取”的风险。
- 原始表名或需求里的 source 名不等于 Kafka 外层 `source`。必须先查 `AccessUtil.java` 和 `Core.java`，未注册时默认复用相近已注册 source 或要求新增 Java 路由。
- 对 `user` 类数据，只有地址和 admin 字段不等于可直接接入；缺少 `latitude` / `longitude` 时，应先要求补坐标或说明只能作为候选原始表。
- 如果新表只是现有 source 的新原始来源，优先用 `content_str` 内的 `data_type`、辅助字段或 preprocess 文件名区分，不要随意创造新 Kafka source。
- Data Suite 页面可能出现旧任务占用或查询页签未刷新，执行记录要写明实际成功的 SQL、失败/未返回的 SQL，以及基于哪些证据下结论。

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
- 默认通过 Chrome Codex 插件操作当前已登录 Chrome 的 Data Suite manual task
- 需要异步交接、Hermes 交接或插件实际不可用时，使用 Handoff 流程创建 request（参考 `## Handoff 流程（V2）`）
- 禁止使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite
- 通过 Data Suite 执行已确认的只读 SQL，不允许用未确认 SQL、Spark、Kafka 或生产写操作替代
- 如果无法自动进入 Data Suite，则让用户手动执行同一组 SQL 并提供结果；在结果缺失前只输出阻塞说明，不输出最终接入方案

### 相关文档
- `docs/modules/access/onboarding-spec.md` - 原始数据字段要求
- `tools/agent_handoff/` - Handoff 工具
- `.agent_handoff/requests/` - Request 目录
