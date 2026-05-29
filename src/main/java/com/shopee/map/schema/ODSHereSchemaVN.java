package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/4/4 18:36
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSHereSchemaVN extends ODSAbstractSource {
    private String ods_id;
    private String official_poi_name;
    private String geocoded_level_2;
    private String geocoded_level_3;
    private String geocoded_level_4;
    private String geocoded_street_name;
    private String address;
    private String postalCode;
    private String geocoded_house_number;
    private String geocoded_routing_latitude;
    private Double geocoded_display_latitude;
    private String geocoded_routing_longitude;
    private Double geocoded_display_longitude;
    private String country;
    private String ori_source;
    private String unique_id;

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
