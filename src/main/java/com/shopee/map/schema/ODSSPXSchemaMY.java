package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/7/11 14:35
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSSPXSchemaMY extends ODSAbstractSource{
    private String lm_driver_pin_lng;
    private String lm_driver_pin_lat;
    private String buyer_address_l1;
    private String buyer_address_l2;
    private String buyer_address_l3;
    private String buyer_address_l4;
    private String buyer_address_zipcode = "";
    private String buyer_address;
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
