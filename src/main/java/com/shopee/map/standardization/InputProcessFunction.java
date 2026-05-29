package com.shopee.map.standardization;

import com.shopee.map.aggregate.AggregateConst;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class InputProcessFunction implements FlatMapFunction<String, InputMessage> {
    String priority;
    boolean isTestEnv = true; // default is test env
    public InputProcessFunction(String priority, boolean isTestEnv) {
        this.priority = priority;
        this.isTestEnv = isTestEnv;
    }
    @Override
    public void flatMap(String inputMsg, Collector<InputMessage> collector) {
        try {
            InputMessage inputMessage = GsonUtil.GsonToBean(inputMsg, InputMessage.class);
            // 使用 GsonUtil 工具类的 GsonToBean 方法将输入的 JSON 字符串 inputMsg 反序列化为 InputMessage 对象
            inputMessage.setPriority(this.priority);
            TraceMsg.InitTrace(this.isTestEnv);

            TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
            inputMessage.traceMsg = traceMsg;
            traceMsg.addEvent("kafka_input_msg", "msg: " + inputMsg);
            // traceMsg.writeEvents();
            // 将创建的跟踪消息对象关联到 InputMessage 对象中
            collector.collect(inputMessage);
        } catch (Exception e) {
            TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
            traceMsg.addEvent("input_exception", CommonUtil.getStackTrace(e));
            traceMsg.addEvent("kafka_input_msg", "msg: " + inputMsg);
            traceMsg.writeEvents();
        }

    }
}


