package com.shopee.map.schema;

import lombok.*;

import java.util.ArrayList;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSSPXSchema extends ODSAbstractSource {
    String id = "";
    long driver_id;
    double latitude = 0.0;
    double longitude = 0.0;
    String order_id = "";
    long buyer_id;
    String address = "";
    String admin_division_1= "";
    String admin_division_2 = "";
    String admin_division_3 = "";
    String zipcode = "";
    String source_id = "";
    String source_version = "";
    private String hash_key;//vn新加
    // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
    private double algo_xy_modified_lat = 0.0;
    private double algo_xy_modified_lon = 0.0;
    private int algo_xy_loc_confidence = 0;
    // 1:拦截 0:不拦截
    private int algo_xy_is_deleted = -1;
    // 被拦截原因
    private String algo_xy_delete_reason = "";
    // 修改后坐标的生成方式
    private String algo_xy_method = "";
    // 预留字段
    private String algo_xy_ext = "";

    @Override
    public String provideRawId() {
        return hash_key;
    }

    @Override
    public PPSchema transPP() {
        return null;
    }

    @Override
    public Map<String, String> buildStandardParam() {
        return null;
    }

    @Override
    public Double getLat() {
        return null;
    }

    @Override
    public Double getLon() {
        return null;
    }

    @Override
    public String getPlaceName() {
        return null;
    }
}
