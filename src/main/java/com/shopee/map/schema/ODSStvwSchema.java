package com.shopee.map.schema;

import com.google.gson.annotations.SerializedName;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 街景（stvw）源 ODS 结构。
 * <p>
 * 街景入库：生产+挂接+入库。unique_id 作为原始 id 便于追溯；index_id 存在则绑定指定簇，不存在则自然入库。
 * 标准化侧 pp 各字段直接继承算法侧提供，不做映射/拼接；会经过准入规则检查。本期仅支持 ID 国家。
 * <p>
 * 算法侧约定：计划保留到 index 的附加信息（如 url）放 extra_info；保留到 pp 的（如 stvw_algo_tag）也放 extra_info。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSStvwSchema {
    /**
     * 唯一 id = version_id + link_id + panoid_id + 唯一索引，算法侧必填，用于生成 ods_id（md5 前缀防倾斜）
     */
    private String unique_id = "";
    /**
     * 需要绑定 stvw 数据的 index_id；为空则自然入库
     */
    private String index_id = "";
    /**
     * pp 结构，算法侧字段名为 pp_schema，结构见约定文档
     */
    @SerializedName(value = "pp_schema", alternate = "pp")
    private PPSchema pp;
}
