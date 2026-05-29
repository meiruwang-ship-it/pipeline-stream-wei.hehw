package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ODSWazeSchema extends ODSAbstractSource{

    String name = "";
    String cleanname = "";
    String address = "";
    String venueid = "";
    double lat = -1.0;
    double lng = -1.0;

    @Override
    public String provideRawId() {
        return this.venueid;
    }
    @Override
    public Double getLat() {
        return this.lat;
    }

    @Override
    public Double getLon() {
        return this.lng;
    }

    @Override
    public String getPlaceName() {
        return this.name;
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
