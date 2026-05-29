package com.shopee.map.schema;

import com.google.gson.annotations.SerializedName;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/12/4 16:31
 */

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ODSGoogleClickSchema extends ODSAbstractSource{
    List<AddressComponent> address_components;
    String formatted_address = "";
    ODSGoogleSchema.Geometry geometry;
    String name = "";
    String place_id = "";
    List<String> types;
    String hash_key;//唯一键

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AddressComponent {
        String long_name = "";
        String short_name = "";
        List<String> types;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Geometry {
        ODSGoogleSchema.Geometry.Location location;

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
            ODSGoogleSchema.Geometry.Location northeast;
            ODSGoogleSchema.Geometry.Location southwest;
        }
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
