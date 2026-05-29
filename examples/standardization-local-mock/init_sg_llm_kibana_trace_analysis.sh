#!/usr/bin/env bash

set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <version> [time_window] [query_source]" >&2
  exit 1
fi

VERSION="$1"
TIME_WINDOW="${2:-待补充}"
QUERY_SOURCE="${3:-Kibana producer=*}"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUTPUT_DIR="${ROOT_DIR}/target/local-mock/sg-llm-ods-400-kibana-version-${VERSION}"
CSV_PATH="${OUTPUT_DIR}/same_original_indexid_but_not_same_final_binding_strict_with_trace.csv"
MD_PATH="${OUTPUT_DIR}/sg_llm_aggregate_one_page_summary.md"

mkdir -p "${OUTPUT_DIR}"

if [[ ! -f "${CSV_PATH}" ]]; then
  cat > "${CSV_PATH}" <<'EOF'
original_index_id,original_index_formatted_address,case_id,trace_id,source,current_pp_formatted_address,current_index_formatted_address,pp_index_formatted_address_equal,unique_id,ods_id,aggregate_status,final_index_id,downstream_created_index_id,resolved_final_index_id,resolved_index_id_source,bind_decision,entered_cal_similarity,recall_empty,matched_ids,uncertain_ids,filter_total_input,filter_matched,filter_rejected,filter_uncertain,reason,group_pattern,group_analysis,group_bound_count,group_new_count,group_missing_count,group_final_pair_summary
EOF
fi

if [[ ! -f "${MD_PATH}" ]]; then
  cat > "${MD_PATH}" <<EOF
# SG LLM Aggregate 一页版结论

## 1. 运行范围

- 查询来源：\`${QUERY_SOURCE}\`
- 查询时间窗口：\`${TIME_WINDOW}\`
- 查询条件：\`version=${VERSION}\`
- 总 access case 数：\`待补充\`
- 执行到 \`aggregate\` 的 case：\`待补充\`
- 最终成功跑到 \`fusion/distribute\` 的 case：\`待补充\`

## 2. sg_address_similarity_filter 结论

进入 \`sg_llm_filter_index\` 统计的 case：

- \`待补充\`

总召回量级：

\`\`\`text
待补充
\`\`\`

按 \`part\` 口径：

- 规则直接剔除：\`待补充\`
- 规则直接唯一判定：\`待补充\`
- 需要 \`sg_llm_match\` 进一步判断：\`待补充\`
说明：这里建议按互斥三类统计，最后一项 = “多条相关 case 里的 matched part” + \`uncertain part\`

按 \`case\` 口径：

- 规则直接判不相关：\`待补充\`
- 规则直接判只有 1 条相关：\`待补充\`
- 规则判多条相关：\`待补充\`
- 含 uncertain、需进一步判断：\`待补充\`
- 无法在 \`filter_index\` 阶段直接定案、需继续后判：\`待补充\`
说明：
- 这里的“需继续后判” = \`规则判多条相关\` + \`含 uncertain\`
- 建议补一句：对应到 \`part\` 口径，共有多少个 part 需要继续后判
- 如有拆分，建议继续写清：其中多少是“多条相关 case”里的 \`matched part\`，多少是 \`uncertain part\`

## 3. sg_llm_match / cal_similarity 结论

- \`待补充\`

## 4. 链路结果归类

- \`待补充\`

## 5. 最终收敛归类

- \`待补充\`

## 6. 可直接复用的汇报版话术

- \`待补充\`

## 7. 相关文件

- \`same_original_indexid_but_not_same_final_binding_strict_with_trace.csv\`
- \`sg_llm_aggregate_one_page_summary.md\`

## 8. 补充总结

- \`如有口径修正，追加写在这里\`
EOF
fi

echo "created_or_verified_dir=${OUTPUT_DIR}"
echo "csv=${CSV_PATH}"
echo "md=${MD_PATH}"
