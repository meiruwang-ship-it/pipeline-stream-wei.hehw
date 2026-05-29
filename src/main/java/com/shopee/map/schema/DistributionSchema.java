package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.*;

/*
* 1 此schema定义与DistributeSchema一致；
* 2 此schma在flink逻辑中不使用，仅供搜索侧解析数据使用
* */

@Data
@NoArgsConstructor
@AllArgsConstructor
public class DistributionSchema {
    private String index_id;
    DistributionState distributionstate;
    boolean is_deleted;
    int place_type;
    Map<String, String> extra_info = new HashMap<>();
    CommonInfo common_info = new CommonInfo();
    PoiInfo poi_info = new PoiInfo();
    AddressInfo address_info = new AddressInfo();
    AdminInfo admin_info = new AdminInfo();
    LocationInfo location_info = new LocationInfo();
    DebugInfo debug_info = new DebugInfo();
    Long processtime;

    public DistributionSchema(String index_id,DistributionState distributionState) {
        this.index_id = index_id;
        this.distributionstate = distributionState;
    }

    public enum DistributionState{
        UPDATE,
        DELETE
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class CommonInfo {
        int confidence;
        boolean copyright;
        String source_name = "";
        String source_version = "";
    }
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class PoiInfo {
        DistributionSchema.PoiInfo.NameInfo name_info = new DistributionSchema.PoiInfo.NameInfo();
        DistributionSchema.PoiInfo.Category category = new DistributionSchema.PoiInfo.Category();
        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class NameInfo {
            private Map<String, String> name = new HashMap<>();
            private Set<DistributionSchema.PoiInfo.NameInfo.Value> alias_name = new HashSet<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Value {
                String value = "";
                String lang_code = "";
            }
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Category {
            String value = "";
            String code = "";
        }
    }
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AddressInfo {
        Map<String, String> formatted_address = new HashMap<>();
        Map<String, String> partial_formatted_address = new HashMap<>();
        Set<DistributionSchema.AddressInfo.Value> alias_formatted_address = new HashSet<>();
        DistributionSchema.AddressInfo.AddressComponent address_component = new DistributionSchema.AddressInfo.AddressComponent();
        Set<DistributionSchema.AddressInfo.Value> raw_address = new HashSet<>();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Value {
            String value = "";
            String lang_code = "";
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AddressComponent {
            Map<String, Map<String, DistributionSchema.AddressInfo.AddressComponent.AreaValue>> area_info = new HashMap<>();
            Map<String, Map<String, DistributionSchema.AddressInfo.AddressComponent.StreetValue>> street_info = new HashMap<>();
            String building_number = "";
            String house_number = "";
            String floor_number = "";
            String room_number = "";
            Map<String, String> others = new HashMap<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class AreaValue {
                String value = "";
                String lang_code = "";
                String area_number = "";
                String tag = "";
                public AreaValue(String value,String lang_code,String tag){
                    this.value = value;
                    this.lang_code = lang_code;
                    this.tag = tag;
                }
            }
            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class StreetValue {
                String street_name = "";
                String lang_code = "";
                String street_number = "";
                String tag = "";
                String value = "";

                public StreetValue(String value, String lang_code, String street_number, String tag) {
                    this.value = value;
                    this.lang_code = lang_code;
                    this.street_number = street_number;
                    this.tag = tag;
                }
            }
        }
    }
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AdminInfo {
        List<String> zipcode = new ArrayList<>();
        DistributionSchema.AdminInfo.AdminDivision admin_division = new DistributionSchema.AdminInfo.AdminDivision();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AdminDivision {
            String region = "";
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_1 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_2 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_3 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_4 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_5 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_6 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_7 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            DistributionSchema.AdminInfo.AdminDivision.Value admin_division_8 = new DistributionSchema.AdminInfo.AdminDivision.Value();
            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Value{
                String value = "";
            }
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class LocationInfo {
        DistributionSchema.LocationInfo.Center center = new DistributionSchema.LocationInfo.Center();
        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Center {
            int confidence;
            double lat;
            double lon;
        }
        private String geometry = "";
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DebugInfo {
        private List<String> trace_id = new LinkedList<>();
        private List<String> health_check = new LinkedList<>();
        private long ctime;
        private long mtime;
        private String message_type = "";
        private String version = "";
    }
}