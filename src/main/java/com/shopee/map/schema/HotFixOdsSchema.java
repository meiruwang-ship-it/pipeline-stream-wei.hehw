package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString(callSuper = true)
public class HotFixOdsSchema {
    String index_id;
    // 指定要绑定的index
    int fix_type;
    // 保留字段？
    InfoSchema poi_info;
    // Poi_Name
    IDInfo id_info;
    // 保留字段？
    Map<String,String> hotfix_info;
    // 需要热修的信息
    LocationInfo location_info;
    // 位置信息
    AddressInfo address_info;
    // 行政区划信息
    String pp_info;
    // Polygon
    String polygon;
    // Polygon Data(Grab原生Polygon)
    String polygon_data;

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class IDInfo {
        String index_id;
        String pp_id;
    }

    @Data
    public static class AddressInfo{
        String index_id;
        String admin_division_1;
        String admin_division_2;
        String admin_division_3;
        String zipcode;
        int confidence;
        Boolean is_need_distribute; // 标识是否需要分发，true为需要分发，false为不需要分发，默认不分发null
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class LocationInfo{
        String index_id;
        double lat;
        double lon;
        int confidence;
    }

}
