package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

import com.shopee.map.utils.CommonUtil;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSSGOfficialZipcode extends ODSAbstractSource {
    double latitude = 0.0;
    double longitude = 0.0;
    String address = "";
    String street = "";
    String blk_no = "";
    String building = "";
    String zipcode = "";
    String release_version = "";
    boolean is_need_distribute = false;

    @Override
    public String provideRawId() {
        String raw_id = CommonUtil.sha256(zipcode).substring(0,5) + "_" + zipcode;
        return raw_id;
    }


    @Override
    public Double getLat() {
        return this.latitude;
    }

    @Override
    public Double getLon() {
        return this.longitude;
    }

    @Override
    public String getPlaceName() {
        return "";
    }

    @Override
    public Map<String, String> buildStandardParam() {
        return null;
    }

    @Override
    public PPSchema transPP() {
        return null;
    }
}