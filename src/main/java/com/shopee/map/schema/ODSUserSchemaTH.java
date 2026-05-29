package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/2/10 16:55
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSUserSchemaTH extends ODSAbstractSource{
    // user源：th、vn、my schema一致
    private String id = "";
    private String unique_id = "";
    private String userid = "";
    private String address = "";
    private String state = "";
    private String city = "";
    private String district = "";
    private String town = "";
    private String zipcode = "";
    private double latitude = 0.0 ;
    private double longitude = 0.0 ;
    private String user_verified = "";
    private String user_adjusted = "";
    private String geoinfo_confirm = "";
    private String data_type = "";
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
    //ID离线反填admin
    private String admin_division_1_filled = "";
    private String admin_division_2_filled = "";
    private String admin_division_3_filled = "";
    private String admin_division_4_filled = "";

    @Override
    public String provideRawId() {
        return unique_id;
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
