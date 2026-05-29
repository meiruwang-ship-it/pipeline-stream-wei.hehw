package com.shopee.map.schema;

import com.google.gson.annotations.SerializedName;
import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;
import java.util.List;
import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ODSGoogleSchema extends ODSAbstractSource{


//    String status;
//    List<Result> results;
    String place_id = "";
    List<String> types;
    String formatted_address = "";
    Map<String, String> plus_code;
    Boolean partial_match;
    Geometry geometry;
    List<AddressComponent> address_components;
    double latitude;//my新加
    double longitude;//my新加
    String hash_key;//my新加
    //th crawler data
    double lat;
    double lon;
    String poi_name;
    String full_address;
    String address;
    List<String> admins;
    List<String> categories;
    //ID离线反填admin
    private String admin_division_1_filled = "";
    private String admin_division_2_filled = "";
    private String admin_division_3_filled = "";
    private String admin_division_4_filled = "";
    // google点击数据
    String name;


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Geometry {
        Location location;
        Viewport viewport;
        String location_type;

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Location {
            double lat;
            @SerializedName("lng")
            double lon;
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Viewport {
            Location northeast;
            Location southwest;
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AddressComponent {
        String long_name = "";
        String short_name = "";
        List<String> types;
    }
    public void initTraceMsg(TraceMsg msg, String originalMsg){
        traceMsg = msg;
        String priority;
        long timeMilli = (new Date()).getTime() / 1000;
        if (timeMilli % 2 == 0 ) {
            priority = AggregateConst.lowLable;

        } else {
            priority = AggregateConst.highLabel;
        }
        traceMsg.priority = priority;
        traceMsg.raw_message = originalMsg;
        traceMsg.pp_id = place_id;
    }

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
        return this.lat;
    }

    @Override
    public Double getLon() {
        return this.lon;
    }

    @Override
    public String getPlaceName() {
        return null;
    }

}
