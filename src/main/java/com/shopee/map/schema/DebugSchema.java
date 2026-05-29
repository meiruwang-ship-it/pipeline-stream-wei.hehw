package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.HashMap;

@Data
//@AllArgsConstructor
@NoArgsConstructor
public class DebugSchema {
    public String trace_id;
    public String version;
    public HashMap<String, String> extra_info = new HashMap<>();

    public DebugSchema(String s) {
    }

    public DebugSchema( String t, String v) {
        this.trace_id = t;
        this.version = v;
    }

    public DebugSchema( String t, String v, HashMap<String, String > e) {
        this.trace_id = t;
        this.version = v;
        this.extra_info = e;
    }
}
