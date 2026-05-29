package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class Index2IndexSchema {
    /*
    关系如下：indexId1->indexId2,indexId1被合并到indexId2中
     */
    private String indexId1;
    private String indexId2;
}
