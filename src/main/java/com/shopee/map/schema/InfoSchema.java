package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.*;
@Data
@AllArgsConstructor
@NoArgsConstructor
public class InfoSchema {
    boolean is_deleted;
    int place_type;
    Map<String, String> extra_info = new HashMap<>();
    CommonInfo common_info = new CommonInfo();

    PoiInfo poi_info = new PoiInfo();

    AddressInfo address_info = new AddressInfo();

    AdminInfo admin_info = new AdminInfo();

    LocationInfo location_info = new LocationInfo();

    DebugInfo debug_info = new DebugInfo();

    public String getId(){
        return "";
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
        NameInfo name_info = new NameInfo();
        Category category = new Category();
        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class NameInfo {
            private Map<String, String> name = new HashMap<>();
            private Set<NameInfo.Value> alias_name = new HashSet<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Value {
                String value = "";
                String lang_code = "";

                @Override
                public boolean equals(Object o) {
                    if (this == o) return true;
                    if (o == null || getClass() != o.getClass()) return false;
                    Value value1 = (Value) o;
                    return Objects.equals(value, value1.value) && Objects.equals(lang_code, value1.lang_code);
                }

                @Override
                public int hashCode() {
                    return Objects.hash(value, lang_code);
                }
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
        Set<AddressInfo.Value> alias_formatted_address = new HashSet<>();
        AddressInfo.AddressComponent address_component = new AddressComponent();
        Set<AddressInfo.Value> raw_address = new HashSet<>();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Value {
            String value = "";
            String lang_code = "";

            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (!(o instanceof Value)) return false;
                Value value1 = (Value) o;
                return Objects.equals(value, value1.value) && Objects.equals(lang_code, value1.lang_code);
            }

            @Override
            public int hashCode() {
                return Objects.hash(value, lang_code);
            }
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AddressComponent {
            Map<String, Map<String, AddressComponent.AreaValue>> area_info = new HashMap<>();
            Map<String, Map<String, AddressComponent.StreetValue>> street_info = new HashMap<>();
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
        AdminInfo.AdminDivision admin_division = new AdminDivision();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AdminDivision {
            String region = "";
            Value admin_division_1 = new Value();
            Value admin_division_2 = new Value();
            Value admin_division_3 = new Value();
            Value admin_division_4 = new Value();
            Value admin_division_5 = new Value();
            Value admin_division_6 = new Value();
            Value admin_division_7 = new Value();
            Value admin_division_8 = new Value();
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
        LocationInfo.Center center = new Center();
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


    public String getArea(String area, String lang_code) {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }



    public String getAreaNumber(String area, String lang_code) {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getArea_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getStreetValue(String street,String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getStreetName(String street,String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getStreet_name();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getStreetNumber(String street,String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getStreet_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getFormattedAddress(String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getFormatted_address().get(lang_code);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getPartialFormattedAddress(String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getPartial_formatted_address().get(lang_code);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getPoiName(String lang_code){
        String result = null;
        try{
            result = this.getPoi_info().getName_info().getName().get(lang_code);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getRawAddress(){
        String result = null;
        try{
            result = ((AddressInfo.Value)(this.getAddress_info().getRaw_address().toArray()[0])).getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getRegion(){
        return this.getAdmin_info().getAdmin_division().getRegion();
    }


    public String getZipcode() {
        String result = null;
        try{
            result = this.getAdmin_info().getZipcode().get(0);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getHouseNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getHouse_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getBuildingNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getBuilding_number();
        }catch (Exception e){
            return result;
        }
        result = this.nullToEmpty(result);
        return result;
    }


    public String getFloorNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getFloor_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }


    public String getRoomNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getRoom_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin1(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin2(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin3(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin4(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin5(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getCompletenessType() {
        String completenessType = null;
        try {
            completenessType = this.getExtra_info().get("completeness_type");
        }
        catch (Exception e){
            return completenessType;
        }
        return completenessType;
    }

    public String nullToEmpty(String s) {
        if (s == null) {
            s = "";
        }
        return s;
    }
}
