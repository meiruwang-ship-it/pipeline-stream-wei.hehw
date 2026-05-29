package com.shopee.map.schema;

public class BrData {
    public String place_id = "";
    public String fmt_address = "";
    public double lat = -0.1;
    public double lon = -0.1;
    public double es_score = -0.1;
    public double udf_score = -0.1;
    public int location_confidence = 0;

    public BrData() {
        this.place_id = "";
        this.fmt_address = "";
        this.lat = -0.1;
        this.lon = -0.1;
        this.udf_score = -0.1;
        this.es_score = -0.1;
    }

    public BrData(String place_id, String fmt, double lat, double lon, double es_score, double udf_score) {
        this.place_id = place_id;
        this.fmt_address = fmt;
        this.lat = lat;
        this.lon = lon;
        this.es_score = es_score;
        this.udf_score = udf_score;
    }

    public BrData(String place_id, String fmt, double lat, double lon, double udf_score) {
        this.place_id = place_id;
        this.fmt_address = fmt;
        this.lat = lat;
        this.lon = lon;
        this.udf_score = udf_score;
    }

}
