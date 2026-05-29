package com.shopee.map.access;

import com.google.gson.Gson;
import com.shopee.map.schema.ControlMQSchema;
import com.shopee.map.utils.GsonUtil;
import lombok.Data;

import java.util.List;


public class AccessMessage {

    InputMessage inputMessage;
    OutputMessage outputMessage;
    RawInputMessage rawInputMessage;

    public AccessMessage(String msg) {
        this.rawInputMessage  = RawInputMessage.getRawInputMessage(msg);
        this.inputMessage = InputMessage.getInputMessage(msg);
    }
}

class RawInputMessage {
    String source;
    String content_str;
    String version;


    static public RawInputMessage getRawInputMessage(String msg) {
        try {
            RawInputMessage rawObj = new Gson().fromJson(msg, RawInputMessage.class);
            return rawObj;
        } catch (Exception e) {
            return null;
        }
    }
}

class OutputMessage {

    String ods_id;
    String source;
    String message_type;
    DebugInfo debug_info;

    public OutputMessage(String ods_id, String source, String message_type, DebugInfo debug_info) {
        this.ods_id = ods_id;
        this.source = source;
        this.message_type = message_type;
        this.debug_info = debug_info;
    }

    public String toJson() {
        String j = GsonUtil.BeanToJson(this);
        return j;
    }
}
