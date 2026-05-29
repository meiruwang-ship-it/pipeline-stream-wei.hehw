package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author jamestao
 * @Date 2023/10/23 14:59
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSAdminFilledMY extends ODSAbstractSource{
    private double lon;
    private double lat;
    private String address = "";
    private String ad1 = "";
    private String ad2 = "";
    private String ad3 = "";
    private String ad4 = "";
    private String zipcode = "";



    @Override
    public String provideRawId() {
        return null;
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
        return lat;
    }

    @Override
    public Double getLon() {
        return lon;
    }

    @Override
    public String getPlaceName() {
        return null;
    }

}
