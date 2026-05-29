package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.junit.Test;

import static com.shopee.map.filter.filterUtils.vn_admin_hierarchy;

public class FilterTest {
    @Test
    public void test(){

        System.out.println(vn_admin_hierarchy.containsKey("Quảng Ninh"));
        System.out.println(vn_admin_hierarchy.get("Quảng Ninh").containsKey("Thị Xã Quảng Yên"));
        System.out.println(vn_admin_hierarchy.get("Quảng Ninh").get("Thị Xã Quảng Yên").contains("Xã Cộng Hòa"));
    }
}
