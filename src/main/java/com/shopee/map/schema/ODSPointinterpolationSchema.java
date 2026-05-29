package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ODSPointinterpolationSchema extends  ODSAbstractSource{
    String unique_id;
    String admin_division_1= "";
    String admin_division_2 = "";
    String admin_division_3 = "";
    String address = "";
    String zipcode = "";
    double latitude = 0.0;
    double longitude = 0.0;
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
        return latitude;
    }

    @Override
    public Double getLon() {
        return longitude;
    }

    @Override
    public String getPlaceName() {
        return null;
    }
}
