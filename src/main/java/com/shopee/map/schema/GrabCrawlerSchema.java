package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;
@Data
@AllArgsConstructor
@NoArgsConstructor
public class GrabCrawlerSchema extends ODSAbstractSource{

    String poiID;
    String address;
    String raw_address;
    String name = "";
    String zipcode = "";
    double latitude;
    double longitude;
    String house_number = "";
    String postcode = "";
    String street = "";
    String type = "";
    String polygon = "";

    @Override
    public String provideRawId() {
        return this.poiID;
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
        return this.latitude;
    }

    @Override
    public Double getLon() {
        return this.longitude;
    }

    @Override
    public String getPlaceName() {
        return null;
    }
}
