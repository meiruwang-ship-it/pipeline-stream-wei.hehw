package com.shopee.map.access;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class MsgInfo {
    String ods_id;
    String source;
    String messageType;
    String priority;
    DebugInfo debugInfo;
    String region;
    boolean is_need_distribute = false;

    public MsgInfo(String ods_id, String source, String messageType, DebugInfo debugInfo, String priority, String region) {
        this.ods_id = ods_id;
        this.source = source;
        this.messageType = messageType;
        this.debugInfo = debugInfo;
        this.priority = priority;
        this.region = region;
    }

    @Override
    public String toString() {
        return "MsgInfo{" +
                "ods_id='" + ods_id + '\'' +
                ", source='" + source + '\'' +
                ", region='" + region + '\'' +
                ", messageType='" + messageType + '\'' +
                ", debugInfo=" + debugInfo +
                '}';
    }
}
