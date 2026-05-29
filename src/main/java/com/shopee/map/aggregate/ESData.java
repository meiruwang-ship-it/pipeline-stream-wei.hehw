package com.shopee.map.aggregate;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public class ESData {
    public ESData() {}

    public Address address;
    public Info info;
    public Location location;
}


@JsonIgnoreProperties(ignoreUnknown = true)
class Address {
    public String admin_division_1;
    public String admin_division_2;
    public String admin_division_3;
    public String admin_division_4;
    public String formatted_address;
    public String partial_formatted_address;
    public String street;
    public int rw;
    public int rt;
}

@JsonIgnoreProperties(ignoreUnknown = true)
class Info {
    public String place_id;
    public String source;
    public int place_type;
}

@JsonIgnoreProperties(ignoreUnknown = true)
class Location {
    public float lat;
    public float lon;
}
