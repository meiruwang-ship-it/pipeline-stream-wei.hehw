package com.shopee.map.control;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Date;

public class OutputToAggregateTag extends ProcessFunction<Tuple2<ControlMessage,String>,String> {
    @Override
    public void processElement(Tuple2<ControlMessage, String> mqSchemaStringTuple2, ProcessFunction<Tuple2<ControlMessage, String>, String>.Context context, Collector<String> collector) throws Exception {

        MQSchema mqInfo = mqSchemaStringTuple2.f0.getMqInfo();
        TraceMsg traceMsg = mqSchemaStringTuple2.f0.getTraceMsg();
        mqInfo.setSend_time(new Date().getTime()/1000);
        String priority = mqSchemaStringTuple2.f1;
        String rawMsg = GsonUtil.BeanToJson(mqInfo);
        traceMsg.addEvent("output to aggregate","send message to aggregate:"+rawMsg);
        traceMsg.addErrorCode(ControlConst.OUTPUT_TO_AGGREGATE);
        traceMsg.writeEvents();
        switch (priority){
            case ControlConst.highLabel:
                context.output(new OutputTag<String>(ControlConst.highLabel){}, rawMsg);
                break;
            case ControlConst.midLabel:
                context.output(new OutputTag<String>(ControlConst.midLabel){}, rawMsg);
                break;
            case ControlConst.lowLable:
                context.output(new OutputTag<String>(ControlConst.lowLable){}, rawMsg);
                break;
            default:
                break;
    }

//    @Override
//    public void processElement(Tuple2<MQSchema, String> mqSchemaStringTuple2, ProcessFunction<Tuple2<MQSchema, String>, MQSchema>.Context context, Collector<MQSchema> collector) throws Exception {
//        MQSchema mqInfo = mqSchemaStringTuple2.f0;
//        String priority = mqSchemaStringTuple2.f1;
//        switch (priority){
//            case ControlConst.highLabel:
//                context.output(new OutputTag<MQSchema>(ControlConst.highLabel){},mqInfo);
//                break;
//            case ControlConst.midLabel:
//                context.output(new OutputTag<MQSchema>(ControlConst.midLabel){},mqInfo);
//                break;
//            case ControlConst.lowLable:
//                context.output(new OutputTag<MQSchema>(ControlConst.lowLable){},mqInfo);
//                break;
//            default:
//                break;
//        }

    }
}
