package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class DataMiningSchema {
    private String index_id;
    private String region;
    private OperationType operation_type; // UPDATE,DELETE;
    private Map<String,String> label_map;   // datamining   增加list配置，只要有一个不符合直接滤掉； //delete场景value传空字符串
    private String version;  // grass_date

    // 挂接：主源发生改变，移除标签；主源不变动，标签继承
    // split、meger 场景：移除标签


}

