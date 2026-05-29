package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.List;

@Data
@AllArgsConstructor
public class Index2PPSchema {
    private String index_id;
    private List<String> pp_id_list;
}
