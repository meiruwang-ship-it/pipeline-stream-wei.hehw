package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/10/15 16:05
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSFoodNowSchema extends ODSAbstractSource{
    private String main_id;
    // 订单编号
    private String name;
    private String address;
    private String city_id;
    private String city_name;
    private String district_id;
    private String district_name;
    private double latitude;
    private double longitude;
    private String locations;
    private String hash_key;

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
        return latitude;
    }

    @Override
    public Double getLon() {
        return longitude;
    }

    @Override
    public String getPlaceName() {
        return name;
    }
}
