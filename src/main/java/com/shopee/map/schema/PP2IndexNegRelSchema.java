package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
public class PP2IndexNegRelSchema {
    private String pp_id;
    private List<String> reverse_index_ids;

}
