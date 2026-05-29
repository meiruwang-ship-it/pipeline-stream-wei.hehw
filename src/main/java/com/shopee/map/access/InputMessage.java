package com.shopee.map.access;

import com.google.gson.Gson;
import com.shopee.map.schema.TraceMsg;
import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class InputMessage {
    String source;
    String version;
    String content_str;
    String priority;
    String region;
    String trace_id; // for poi platform
    TraceMsg traceMsg;
    boolean is_need_distribute = false;
    public InputMessage() {
    }

    public InputMessage(String source,String version,String region) {
        this.source = source;
        this.version = version;
        this.region = region;
    }

    @Override
    public String toString() {
        return "InputMessage{" +
                "source='" + source + '\'' +
                ", content_str='" + content_str + '\'' +
                '}';
    }

    static public InputMessage InputMessageNew(String msg) {
        System.out.println(msg);
        RawInputMessage rawObj = new Gson().fromJson(msg, RawInputMessage.class);
//        System.out.println(rawObj);

        InputMessage inputMessage = new InputMessage();
        inputMessage.source = rawObj.source;
        inputMessage.content_str = rawObj.content_str;
        inputMessage.version = rawObj.version;
        return inputMessage;
    }

    static public InputMessage getInputMessage(String msg) {
        RawInputMessage raw = RawInputMessage.getRawInputMessage(msg);
        if (null == raw) {
            return null;
        }
        InputMessage inputMessage = new InputMessage();
        inputMessage.source = raw.source;
        inputMessage.content_str = raw.content_str;
        return inputMessage;
    }
}
