package com.shopee.map.control;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Date;

public class OutputToDistributeTag extends ProcessFunction<Tuple4<Boolean, ControlMessage, String, Boolean>, String> {

    @Override
    public void processElement(Tuple4<Boolean, ControlMessage, String, Boolean> booleanControlMessageStringBooleanTuple4, ProcessFunction<Tuple4<Boolean, ControlMessage, String, Boolean>, String>.Context context, Collector<String> collector) throws Exception {
        ControlMessage controlMessage = booleanControlMessageStringBooleanTuple4.f1;
        String priority = booleanControlMessageStringBooleanTuple4.f2;
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        mqInfo.setSend_time(new Date().getTime() / 1000);
        String rawMsg = GsonUtil.BeanToJson(mqInfo);
        traceMsg.addEvent("output to distribute","send message to distribute:"+rawMsg);
        traceMsg.addErrorCode(ControlConst.OUTPUT_TO_DISTRIBUTE);
        traceMsg.writeEvents();
        // 写入分发只需要区分两个优先级：高优先级与正常优先级
        switch (priority) {
            case ControlConst.highLabel:
                context.output(new OutputTag<String>(ControlConst.highLabel) {}, rawMsg);
                break;
            case ControlConst.midLabel:
            case ControlConst.lowLable:
                context.output(new OutputTag<String>(ControlConst.lowLable) {}, rawMsg);
                break;
            default:
                break;

        }
    }
}
