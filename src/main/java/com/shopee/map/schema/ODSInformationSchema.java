package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.*;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/5/24 16:20
 */
@Data
public class ODSInformationSchema extends ODSAbstractSource{
    private String information_id;
    private boolean is_deleted;
    private ODSInformationSchema.PoiInfo poi_info = new ODSInformationSchema.PoiInfo();
    private ODSInformationSchema.AddressInfo address_info;
    private ODSInformationSchema.AdminInfo admin_info;
    private ODSInformationSchema.LocationInfo location_info;
    private Map<String, String> algorithm_version;
    private Map<String, List<String>> extra_info;
    private Long ctime;
    private Long mtime;
    private String grass_date;
    private String region;
    private String source;
    private int place_type;
    private String is_entity;
    private PHInformationLabel label;

    @Override
    public String provideRawId() {
        return information_id;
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

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class PoiInfo {
        ODSInformationSchema.PoiInfo.NameInfo name_info = new ODSInformationSchema.PoiInfo.NameInfo();
        ODSInformationSchema.PoiInfo.Category category = new ODSInformationSchema.PoiInfo.Category();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class NameInfo {
            private Map<String, ODSInformationSchema.PoiInfo.NameInfo.Value> name = new HashMap<>();
            private List<ODSInformationSchema.PoiInfo.NameInfo.Value> alias_name = new LinkedList<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Value {
                String lang_code;
                String value;
                String source_version;
                int confidence;
            }
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Category {
            String value;
            String source_version;
            int confidence;
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AddressInfo {
        Map<String, ODSInformationSchema.AddressInfo.Value> formatted_address = new HashMap<>();
        List<ODSInformationSchema.AddressInfo.Value> alias_formatted_address = new LinkedList<>();
        Map<String, ODSInformationSchema.AddressInfo.Value> partial_formatted_address = new HashMap<>();
        List<ODSInformationSchema.AddressInfo.Value> raw_address = new LinkedList<>();
        ODSInformationSchema.AddressInfo.AddressComponent address_component = new ODSInformationSchema.AddressInfo.AddressComponent();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Value {
            String lang_code;
            String value;
            String source_version;
            int confidence;
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AddressComponent {
            Map<String, Map<String, ODSInformationSchema.AddressInfo.AddressComponent.AreaValue>> area_info = new HashMap<>();
            Map<String, Map<String, ODSInformationSchema.AddressInfo.AddressComponent.StreetValue>> street_info = new HashMap<>();
            ODSInformationSchema.AddressInfo.AddressComponent.Number building_number = new ODSInformationSchema.AddressInfo.AddressComponent.Number();
            ODSInformationSchema.AddressInfo.AddressComponent.Number floor_number = new ODSInformationSchema.AddressInfo.AddressComponent.Number();
            ODSInformationSchema.AddressInfo.AddressComponent.Number room_number = new ODSInformationSchema.AddressInfo.AddressComponent.Number();
            ODSInformationSchema.AddressInfo.AddressComponent.Number house_number = new ODSInformationSchema.AddressInfo.AddressComponent.Number();
            Map<String, ODSInformationSchema.AddressInfo.AddressComponent.Number> others = new HashMap<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class AreaValue {
                String lang_code;
                String value;
                String tag;
                String source_version;
                int confidence;
            }

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class StreetValue {
                String lang_code;
                String value;
                String street_number;
                String tag;
                String source_version;
                int confidence;
            }

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Number {
                String value;
                String source_version;
                int confidence;
            }
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AdminInfo {
        ODSInformationSchema.AdminInfo.AdminDivision.Value zipcode = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
        ODSInformationSchema.AdminInfo.AdminDivision admin_division = new ODSInformationSchema.AdminInfo.AdminDivision();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AdminDivision {
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_1 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_2 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_3 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_4 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_5 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_6 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_7 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();
            ODSInformationSchema.AdminInfo.AdminDivision.Value admin_division_8 = new ODSInformationSchema.AdminInfo.AdminDivision.Value();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Value {
                String value;
                String source_version;
                int confidence;
            }
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class LocationInfo {
        ODSInformationSchema.LocationInfo.Center center = new ODSInformationSchema.LocationInfo.Center();
        ODSInformationSchema.LocationInfo.Geometry geometry = new ODSInformationSchema.LocationInfo.Geometry();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Center {
            float latitude;
            float longitude;
            String source_version;
            int confidence;
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Geometry {
            String value;
            String source_version;
            int confidence;
        }
    }
}
