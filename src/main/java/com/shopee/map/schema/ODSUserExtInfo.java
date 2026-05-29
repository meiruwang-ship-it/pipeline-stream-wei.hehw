package com.shopee.map.schema;

import com.google.gson.Gson;
import lombok.Data;

@Data
public class ODSUserExtInfo {

    /**
     * geoinfo : {"region":{"latitude":-6.9431072,"longitude":107.6144342},"user_verified":false,"user_adjusted":false}
     * place_id :
     * client_id : 102
     * geocache : {}
     * is_invalid : false
     * validation_rule_version : 0
     */

    private String geoinfo;
    private String place_id;
    private int client_id;
    private GeocacheBean geocache;
    private boolean is_invalid;
    private int validation_rule_version;

    public String getGeoinfo() {
        return geoinfo;
    }

    public void GeoInfo(String geoinfo) {
        this.geoinfo = geoinfo;
    }

    public String getPlace_id() {
        return place_id;
    }

    public void setPlace_id(String place_id) {
        this.place_id = place_id;
    }

    public int getClient_id() {
        return client_id;
    }

    public void setClient_id(int client_id) {
        this.client_id = client_id;
    }

    public GeocacheBean getGeocache() {
        return geocache;
    }

    public void setGeocache(GeocacheBean geocache) {
        this.geocache = geocache;
    }

    public boolean isIs_invalid() {
        return is_invalid;
    }

    public void setIs_invalid(boolean is_invalid) {
        this.is_invalid = is_invalid;
    }

    public int getValidation_rule_version() {
        return validation_rule_version;
    }

    public void setValidation_rule_version(int validation_rule_version) {
        this.validation_rule_version = validation_rule_version;
    }

    public static class GeocacheBean {
    }

    public static ODSUserExtInfo ODSUserExtInfoNewByJson(String jsonStr) {
        return new Gson().fromJson(jsonStr, ODSUserExtInfo.class);
    }

    public GeoInfo getGeoInfoObject() {
        return new Gson().fromJson(this.geoinfo, GeoInfo.class);
    }

    @Override
    public String toString() {
        return "ODSUserExtInfo{" +
                "geoinfo='" + geoinfo + '\'' +
                ", place_id='" + place_id + '\'' +
                ", client_id=" + client_id +
                ", geocache=" + geocache +
                ", is_invalid=" + is_invalid +
                ", validation_rule_version=" + validation_rule_version +
                '}';
    }
}

