package com.shopee.map.aggregate;

import com.shopee.map.schema.*;
import com.shopee.map.utils.GsonUtil;

import static com.shopee.map.aggregate.AggregateConst.AGGR_MSG_PRODUCER;
import static com.shopee.map.aggregate.AggregateConst.AGGR_MSG_TYPE;

public class OutputMessage {

    String producer;
    String message_type;
    String pp_id;
    long send_time;
    DebugInfo debug_info;
    StandardSchema standard_info;
    ControlMQSchema control_info;
    AggregateInfo aggregate_info;
    AggregateInfoForAccess aggregate_info_for_access;
    String region;
    boolean is_need_distribute;

    String raw_msg;
    String priority;
    String pp_json; // 扩展用，用来直接存放pp的json， 主要用于输出在线的标准化功能
    

    public OutputMessage(String pp_id, DebugInfo debug_info,StandardSchema standard_info, ControlMQSchema control_info, String region) {
        this.producer = AGGR_MSG_PRODUCER;
        this.message_type = AGGR_MSG_TYPE;
        this.pp_id = pp_id;
        this.debug_info = debug_info;
        this.standard_info = standard_info;
        this.control_info = control_info;
        this.aggregate_info = new AggregateInfo(pp_id);
        this.region = region;
    }

    public String toJson() {
        String j = GsonUtil.BeanToJson(this);
        return j;
    }
}
