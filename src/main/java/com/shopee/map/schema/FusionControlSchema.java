package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
@Data
@AllArgsConstructor
@NoArgsConstructor
public class FusionControlSchema {
    private String index_id;
    private List<String> pp_ids;
    private String del_pp_id;
    private String reverse_pp_id;
}
