package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.commons.lang3.StringUtils;

import java.util.*;

/**
 * @Description 老母库schema
 * @Author wei.hehw
 * @Date 2023/2/16 14:33
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ODSOldIndexSchema extends ODSAbstractSource{
    private String place_id;
    private boolean is_deleted;
    private CommonInfo common_info = new CommonInfo();
    private PoiInfo poi_info = new PoiInfo();
    private AddressInfo address_info;
    private AdminInfo admin_info;
    private LocationInfo location_info;
    private IdentityInfo identity_info;
    private Map<String, String> extra_info;
    Map<String, PoiInfo.NameInfo.Value> name = new HashMap<>();
    private Long ctime;
    private Long mtime;
    private String grass_date;
    private String region;
    private int place_type;

    public String getJalanValue(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getStreet_info().get("street_1").get("id").getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }
    public String getJalanNumber(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getStreet_info().get("street_1").get("id").getStreet_number();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getGangValue(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getStreet_info().get("street_2").get("id").getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getGangNumber(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getStreet_info().get("street_2").get("id").getStreet_number();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getRw(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getArea_info().get("area_1").get("id").getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }
    public String getRt(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getArea_info().get("area_2").get("id").getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }
    public String getBlock(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getArea_info().get("area_3").get("id").getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getAdmin1(){
        String res = "";
        try{
            res = this.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }
    public String getAdmin2(){
        String res = "";
        try{
            res = this.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getAdmin3(){
        String res = "";
        try{
            res = this.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getAdmin4(){
        String res = "";
        try{
            res = this.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }
    public String getAdmin5(){
        String res = "";
        try{
            res = this.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }
    public String getHouseNumber(){
        String res = "";
        try{
            res = this.getAddress_info().getAddress_component().getHouse_number().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getPoiName(){
        String res = "";
        try{
            res = this.getPoi_info().getName_info().getName().get("id").getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public String getZipcode(){
        String res = "";
        try{
            res = this.getAdmin_info().getZipcode().getValue();
        }
        catch (Exception e){
            return "";
        }
        return StringUtils.isBlank(res)?"":res;
    }

    public double getLatitude(){
        double res = 0.0;
        try {
            res = this.getLocation_info().getCenter().getLatitude();
        }catch (Exception e){
            return 0.0;
        }
        return res;
    }
    public double getLongitude(){
        double res = 0.0;
        try {
            res = this.getLocation_info().getCenter().getLongitude();
        }catch (Exception e){
            return 0.0;
        }
        return res;
    }



    @Override
    public String provideRawId() {
        return place_id;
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
    public static class CommonInfo {
        String source_name;
        String source_version;
        boolean copyright;
        int confidence;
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
            private Map<String, Value> name = new HashMap<>();
            private List<Value> alias_name = new LinkedList<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class Value {
                String lang_code;
                String value;
                String candidate_id;
                String source_name;
                String source_version;
                int confidence;
            }
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Category {
            String value;
            String candidate_id;
            String source_name;
            String source_version;
            int confidence;
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AddressInfo {
        Map<String, Value> formatted_address = new HashMap<>();
        List<Value> alias_formatted_address = new LinkedList<>();
        Map<String, Value> partial_formatted_address = new HashMap<>();
        List<Value> raw_address = new LinkedList<>();
        AddressComponent address_component = new AddressComponent();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Value {
            String lang_code;
            String value;
            String candidate_id;
            String source_name;
            String source_version;
            int confidence;
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AddressComponent {
            Map<String, Map<String, AreaValue>> area_info = new HashMap<>();
            Map<String, Map<String, StreetValue>> street_info = new HashMap<>();
            Number building_number = new Number();
            Number floor_number = new Number();
            Number room_number = new Number();
            Number house_number = new Number();
            Map<String, Number> others = new HashMap<>();

            @Data
            @AllArgsConstructor
            @NoArgsConstructor
            public static class AreaValue {
                String lang_code;
                String value;
                String candidate_id;
                String source_name;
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
                String candidate_id;
                String source_name;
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
                String candidate_id;
                String source_name;
                String source_version;
                int confidence;
            }
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class AdminInfo {
        AdminDivision.Value zipcode = new AdminDivision.Value();
        AdminDivision admin_division = new AdminDivision();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class AdminDivision {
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
            public static class Value {
                String value;
                String candidate_id;
                String source_version;
                String source_name;
                int confidence;
            }
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class LocationInfo {
        Center center = new Center();
        Geometry geometry = new Geometry();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Center {
            double latitude;
            double longitude;
            String candidate_id;
            String source_version;
            String source_name;
            int confidence;
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Geometry {
            String value;
            String candidate_id;
            String source_version;
            String source_name;
            int confidence;
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class IdentityInfo {
        List<CandidateInfo> candidate_info = new LinkedList<>();
        List<String> merged_place_info = new LinkedList<>();

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class CandidateInfo {
            String source_name;
            String candidate_id;
            String source_version;
        }
    }

    public void initTraceMsg(TraceMsg msg, String originalMsg) {
        traceMsg = msg;
        String priority;
        long timeMilli = (new Date()).getTime() / 1000;
        if (timeMilli % 2 == 0) {
            priority = AggregateConst.lowLable;

        } else {
            priority = AggregateConst.highLabel;
        }
        traceMsg.priority = priority;
        traceMsg.raw_message = originalMsg;
        traceMsg.pp_id = place_id;
    }

}
