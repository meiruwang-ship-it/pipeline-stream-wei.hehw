package com.shopee.map.dashboard;

import com.shopee.map.schema.StatisticSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/8 11:25
 */
public class Test {
    public static void main(String[] args) {
        String msg = "{\"version\":\"\",\"trace_id\":\"\",\"inner_trace_id\":\"isA7uBQDWhePmUAvlQK0y7x4\",\"pp_id\":\"\",\"producer\":\"aggregate_module\",\"message_type\":\"write_event_list\",\"message_content\":\"detail in event_list\",\"raw_message\":\"\",\"has_error\":\"false\",\"priority\":\"\",\"event_list\":[{\"type\":\"test\",\"msg\":\"test content\",\"time\":\"2022-12-08T10:54:33.337\"},{\"type\":\"new test\",\"msg\":\"new test content\",\"time\":\"2022-12-08T10:54:33.338\"}],\"error_code_set\":[\"erro_2\",\"erro_1\"]}";
        TraceMsg traceMsg = GsonUtil.GsonToBean(msg, TraceMsg.class);
        StatisticSchema.MysqlSchema mysqlSchema = FlinkKafkaFunctionLocalTest.msgTrans(traceMsg);
        System.out.println(mysqlSchema);
    }
}
