package com.shopee.map.access;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Collection;
import java.util.HashMap;

@Data
//@AllArgsConstructor(exclude = {"extra_info"})
@NoArgsConstructor
public class DebugInfo {
    String source;
    String trace_id;
    String version;
    HashMap<String, String > extra_info = new HashMap<>();

    public DebugInfo(String s, String t, String v) {
        this.source = s;
        this.trace_id = t;
        this.version = v;
    }

    public DebugInfo(String s, String t, String v, HashMap<String, String > e) {
        this.source = s;
        this.trace_id = t;
        this.version = v;
        this.extra_info = e;
    }

}
