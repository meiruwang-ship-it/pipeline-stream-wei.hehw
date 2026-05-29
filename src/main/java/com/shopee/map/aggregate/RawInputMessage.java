package com.shopee.map.aggregate;

import com.google.gson.Gson;
import com.shopee.map.schema.*;

public class RawInputMessage {
    String producer;
    String message_type;
    String pp_id;
    int send_time;
    DebugInfo debug_info;
    ControlMQSchema control_info;
    StandardSchema standard_info;
    String region;
    String pp_json;
    boolean is_need_distribute;

    String raw_msg;

    static public RawInputMessage getRawInputMessage(String msg) throws Exception {
        RawInputMessage rawObj = new Gson().fromJson(msg, RawInputMessage.class);
        return rawObj;
    }
}
