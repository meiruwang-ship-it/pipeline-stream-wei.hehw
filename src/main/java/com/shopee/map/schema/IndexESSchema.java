package com.shopee.map.schema;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@EqualsAndHashCode
@JsonIgnoreProperties(ignoreUnknown = true)
public class IndexESSchema {
    String place_id;
    boolean is_deleted;
    Address address;
    Info info;
    Location location;
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Address{
        String admin;
        String admin_division_1;
        String admin_division_2;
        String admin_division_3;

        String neighborhood;
        String street;
        String street_name;
        String street_number;
        String alley;
        String group;
        String lot;
        String block;

        String admin_division_4;
        String admin_division_5;
        String admin_division_6;
        String admin_division_7;
        String admin_division_8;
        String formatted_address;
        String partial_formatted_address;
        String jalan;
        String jalan_name;
        String jalan_number;
        String gang_name;
        String gang_number;
        String lorong;
        String lorong_name;
        String lorong_number;

        String rt;
        String rw;

        String road_name;
        String road_number;
        String soi_name;
        String soi_number;
        String yaek;
        String trok;
        String village_name;
        String village_number;

        String floor_number;
        String room_number;

        String phone;

        String extra_info = "";

        String building_number;

        String country;
        String house_number;
        String poi_name;
        String zipcode;

        String ner_result_json;

        String sub_district;
        String purok_sitio;
        String zone_phase;
    }
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Info{
        String place_id;
        String source;
        int location_confidence;
        int place_type;
    }
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Location{
        double lat;
        double lon;
    }

    public String GetCountry() {
        try {
            return this.address.country;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin() {
        try {
            return this.address.admin;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin1() {
        try {
            return this.address.admin_division_1;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin2() {
        try {
            return this.address.admin_division_2;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin3() {
        try {
            return this.address.admin_division_3;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin4() {
        try {
            return this.address.admin_division_4;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin5() {
        try {
            return this.address.admin_division_5;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetZipcode() {
        try {
            return this.address.zipcode;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetRT() {
        try {
            return this.address.rt;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetRW() {
        try {
            return this.address.rw;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetJalanName() {
        try {
            return this.address.jalan_name;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetJalanNum() {
        try {
            return this.address.jalan_number;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetGangName() {
        try {
            return this.address.gang_name;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetGangNum() {
        try {
            return this.address.gang_number;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetPartialFormattedAddress() {
        try {
            return this.address.partial_formatted_address;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetFormattedAddress() {
        try {
            return this.address.formatted_address;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetPoiName() {
        try {
            return this.address.poi_name;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetBock() {
        try {
            return this.address.block;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetHouseNumber() {
        try {
            return this.address.house_number;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetBuildingNumber() {
        try {
            return this.address.building_number;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetLng() {
        try {
            return this.location.getLon() + "";
        }catch (Exception e) {
            return "";
        }
    }

    public String GetLat() {
        try {
            return this.location.getLat() + "";
        }catch (Exception e) {
            return "";
        }
    }

    public String GetRoadName() {
        try {
            return this.address.road_name;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetRoadNumber() {
        try {
            return this.address.road_number;
        }catch (Exception e) {
            return "";
        }
    }
    public String GetSoiName() {
        try {
            return this.address.soi_name;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetSoiNumber() {
        try {
            return this.address.soi_number;
        }catch (Exception e) {
            return "";
        }
    }
    public String GetYaek() {
        try {
            return this.address.yaek;
        }catch (Exception e) {
            return "";
        }
    }


    public String GetTrok() {
        try {
            return this.address.trok;
        }catch (Exception e) {
            return "";
        }
    }


    public String GetVillageName() {
        try {
            return this.address.village_name;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetVillageNumber() {
        try {
            return this.address.village_number;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetFloorNumber() {
        try {
            return this.address.floor_number;
        }catch (Exception e) {
            return "";
        }
    }

    public String GetRoomNumber() {
        try {
            return this.address.room_number;
        }catch (Exception e) {
            return "";
        }
    }




}
