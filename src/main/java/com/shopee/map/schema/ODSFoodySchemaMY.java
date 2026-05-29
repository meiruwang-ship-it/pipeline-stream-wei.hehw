package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/7/11 14:59
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSFoodySchemaMY extends ODSAbstractSource{
    private double complete_latitude;
    private double complete_longitude;
    private String delivery_address;
    private String delivery_state;
    private String delivery_city;
    private String delivery_district;
    private String delivery_latitude;
    private String delivery_longitude;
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
