package com.shopee.map.standardization;

import com.google.gson.Gson;
import com.shopee.map.access.DebugInfo;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import lombok.Data;

@Data
public class InputMessage {
    String ods_id;//数据源的原始id
    String source;//来源的标识
    String messageType;
    /** 街景（stvw）专用：GetODS 解析 ODS 后缓存的 PPSchema，供 FillPPSchema 直接使用，避免 pp 的 JSON 来回转换导致 Extra_Info 非法转义。 */
    PPSchema stvwCachedPp;
    //“new_poi”, 新增数据的类型
    //“update”, 更新数据, 是否需要聚合需要在标准化来判断
    //“hot_fix_update”, 热修更新数据
    //“hot_fix_delete”, 热修删除数据
    //“merge”,  运营来源, 合并母库 index 操作
    //“split”,  运营来源, 拆分母库 index 和原有挂靠的标准库 pp 数据
    DebugInfo debugInfo;
    //debug信息Field     Type    Remark
    //        trace_id  string
    String priority;// 优先级？
    String region;// 地区
    //消息体中直接存放ods的原始信息，扩展字段，支持pipeline直接输出标准化能力，消息直接从离线侧进入std的kafka，不走access
    //支持poi platform
    String ods_content; // ods内容，
    TraceMsg traceMsg;
    boolean is_need_distribute = false;

    public InputMessage() {
    }


    static public InputMessage InputMessageNew(String msg) {
//        System.out.println("InputMessageNew" + msg);
        RawInputMessage raw = new Gson().fromJson(msg, RawInputMessage.class);
//        System.out.println(raw);

        InputMessage inputMessage = new InputMessage();
        inputMessage.ods_id = raw.ods_id;
        inputMessage.source = raw.source;
        inputMessage.messageType = raw.messageType;
        inputMessage.debugInfo = raw.debugInfo;
        inputMessage.priority = raw.priority;
        return inputMessage;
    }

    static public InputMessage getInputMessage(String msg) {
        RawInputMessage raw = RawInputMessage.getRawInputMessage(msg);
        if (null == raw) {
            return null;
        }
        InputMessage inputMessage = new InputMessage();
        inputMessage.ods_id = raw.ods_id;
        inputMessage.source = raw.source;
        inputMessage.messageType = raw.messageType;
        inputMessage.debugInfo = raw.debugInfo;
        inputMessage.priority = raw.priority;
        return inputMessage;
    }
}
