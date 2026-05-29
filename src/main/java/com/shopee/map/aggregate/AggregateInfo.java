package com.shopee.map.aggregate;

public class AggregateInfo {
    public String pp_id;
    public String index_id;
    public String pp_json;

    public AggregateInfo(String pp_id) {
        this.pp_id = pp_id;
        this.index_id = "";
        this.pp_json = "";
    }

}
