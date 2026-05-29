# SG LLM Kibana Trace Analysis Runbook

## 1. 目标

每次分析 `SG_LLM` 的 Kibana trace，都固定生成一个独立目录，目录名统一为：

```text
target/local-mock/sg-llm-ods-400-kibana-version-<version>
```

例如：

```text
target/local-mock/sg-llm-ods-400-kibana-version-20260506-1717
```

这样做的目的有两个：

1. 不覆盖历史分析结果，方便回看不同版本。
2. 每次都保留同结构的 CSV 和一页纸 MD，便于横向比较。

## 2. 必产文件

每个目录下至少保留这两个文件：

1. `same_original_indexid_but_not_same_final_binding_strict_with_trace.csv`
2. `sg_llm_aggregate_one_page_summary.md`

建议规则：

1. CSV 放逐 trace 明细、字段补充和 group pattern。
2. MD 只放高层统计、口径说明、可复用汇报话术。

## 3. 目录初始化

推荐先执行：

```bash
bash examples/standardization-local-mock/init_sg_llm_kibana_trace_analysis.sh 20260506-1717
```

如果已经知道时间窗口和来源，也可以一起传：

```bash
bash examples/standardization-local-mock/init_sg_llm_kibana_trace_analysis.sh \
  20260506-1717 \
  "北京时间 2026-05-06 12:33:00 ~ 2026-05-06 17:33:00" \
  "Kibana producer=*"
```

这个脚本会：

1. 创建目标目录 `target/local-mock/sg-llm-ods-400-kibana-version-<version>`
2. 初始化 CSV 表头
3. 初始化一页纸 MD 模板

## 4. 分析输出要求

CSV 里建议至少保留这些字段：

1. 基础链路字段：
   `original_index_id`、`case_id`、`trace_id`、`source`、`unique_id`、`ods_id`
2. aggregate 结果字段：
   `aggregate_status`、`final_index_id`、`downstream_created_index_id`、`resolved_final_index_id`
3. 地址对照字段：
   `current_pp_formatted_address`、`current_index_formatted_address`、`pp_index_formatted_address_equal`
4. filter / cal_similarity 字段：
   `filter_total_input`、`filter_matched`、`filter_rejected`、`filter_uncertain`、`entered_cal_similarity`
5. 分组字段：
   `group_pattern`、`group_analysis`、`group_final_pair_summary`

## 5. Group Pattern 口径

当前统一按同一 `original_index_id` 下 4 条 case 的 `resolved_final_index_id` 出现次数编码：

1. `BBBB`：`4`
   4 条最终都收敛到同一个 `resolved_final_index_id`
2. `BBBN`：`3 + 1`
   3 条收敛到同一个最终 index，1 条分叉到另一个最终 index
3. `BBNN`：`2 + 2`
   最终分成 2 个 index，且各有 2 条
4. `BNNN`：`2 + 1 + 1`
   最终分成 3 个 index
5. `NNNN`：`1 + 1 + 1 + 1`
   4 条最终各自落到不同 index

说明：

1. `final_index_id` 只代表 aggregate 当场输出的 index。
2. `as_new_index` 场景常常需要从下游 `control/fusion` 中补 `downstream_created_index_id`。
3. 对外汇报时，优先使用 `resolved_final_index_id` 做最终收敛口径。

## 6. 一页纸 MD 建议顺序

为了和现有文档保持一致，建议固定按这个顺序写：

1. `运行范围`
2. `sg_address_similarity_filter 结论`
3. `sg_llm_match / cal_similarity 结论`
4. `链路结果归类`
5. `最终收敛归类`
6. `可直接复用的汇报版话术`
7. `相关文件`
8. `补充总结`

说明：

1. `链路结果归类` 讲 aggregate 当场怎么走，例如：
   `filter_index` 唯一命中直接绑定、进入 `cal_similarity` 后绑定、`filter_index` 无候选直接新建、`ES recall empty` 直接新建。
2. `最终收敛归类` 讲同一 `original_index_id` 下，4 条 case 最终是否收敛到同一个 `resolved_final_index_id`。
3. 不再使用 `失败根因归类` 这个旧标题，避免把 `BBBB` 这种已收敛分组也误放进“失败”语义里。
4. `sg_address_similarity_filter 结论` 里建议把 `part` 口径写成互斥三类：
   `规则直接剔除`、`规则直接唯一判定`、`需要 sg_llm_match 进一步判断`。
5. 其中 `需要 sg_llm_match 进一步判断` = “多条相关 case 里的 matched part” + `uncertain part`。
6. `case` 口径里仍建议单独写 `规则判多条相关` 和 `含 uncertain`，并补充各自占比，避免结构不清。
7. 如果写了 `无法在 filter_index 阶段直接定案、需继续后判` 的 `case` 数，建议同步补一句它对应多少个 `part`，以及这部分 `part` 里“多条相关 case 的 matched part”和 `uncertain part` 各是多少。

## 7. 收尾检查

每次分析结束前，至少检查：

1. 目录名是否带上本次 `version`
2. 是否生成 CSV 和 MD 两个文件
3. MD 是否写清楚查询时间窗口和 Kibana 过滤条件
4. CSV 的 `group_pattern` 是否按 `resolved_final_index_id` 重新计算
5. `as_new_index` 是否尽量补全 `downstream_created_index_id`
6. MD 里的 `链路结果归类` 是否和 CSV 的 `reason / aggregate_status` 汇总一致
7. MD 里的 `最终收敛归类` 是否和 CSV 的 `group_pattern` 汇总一致

## 8. 约定

后续凡是用户说“帮我分析这批 trace”，默认都按这套约定执行：

1. 在 `target/local-mock` 下新建 `sg-llm-ods-400-kibana-version-<version>` 目录
2. 生成对应 CSV
3. 生成对应一页纸 MD
4. 不覆盖旧版本目录
5. 如需修正口径，优先追加说明，避免直接改写已有结论上下文
