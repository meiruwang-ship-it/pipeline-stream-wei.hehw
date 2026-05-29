package com.shopee.map.schema;

import java.io.Serializable;
import java.time.LocalDateTime;


public class TraceEvent implements Serializable {
    public String type;
    public String msg;
    public String time;

    public TraceEvent(String type, String msg) {
        this.type = type;
        this.msg = msg;
        this.time = LocalDateTime.now().toString();
    }
}
