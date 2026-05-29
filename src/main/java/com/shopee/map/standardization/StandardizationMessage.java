package com.shopee.map.standardization;

import com.google.gson.Gson;
import com.shopee.map.access.DebugInfo;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.utils.GsonUtil;
import lombok.Data;


public class StandardizationMessage {

    InputMessage inputMessage;
    MQSchema outputMessage;
    RawInputMessage rawInputMessage;

    public StandardizationMessage(String msg) {
        this.rawInputMessage  = RawInputMessage.getRawInputMessage(msg);
        this.inputMessage = InputMessage.getInputMessage(msg);
    }
}

@Data
class RawInputMessage {
    String ods_id;
    String source;
    String messageType;
    DebugInfo debugInfo;
    String priority;

    static public RawInputMessage getRawInputMessage(String msg) {
        try {
            RawInputMessage rawObj = new Gson().fromJson(msg, RawInputMessage.class);
            return rawObj;
        } catch (Exception e) {
            return null;
        }
    }
}

