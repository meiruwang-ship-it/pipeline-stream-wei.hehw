package com.shopee.map.control;

import com.shopee.map.schema.AggregateMQSchema;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class AggregteOutputTag extends ProcessFunction<Tuple2<ControlMessage,String>,Tuple2<ControlMessage,String>> {
    @Override
    public void processElement(Tuple2<ControlMessage, String> controlMessageStringTuple2, ProcessFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>>.Context context, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
        ControlMessage controlMessage = controlMessageStringTuple2.f0;
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        String priority = controlMessageStringTuple2.f1;
        AggregateMQSchema aggregateInfo = mqInfo.getAggregate_info();
        String aggregateindexId = aggregateInfo.getIndex_id();
        String ppId = mqInfo.getStandard_info().getPp_id();
        // 聚合无index_id时会以""空字符串输出
        if (aggregateindexId == null || aggregateindexId.equals("")){
            traceMsg.addEvent("aggregate AggregteOutputTag","aggregate without indexid");
            controlMessage.setTraceMsg(traceMsg);
            context.output(new OutputTag<Tuple2<ControlMessage,String>>("aggregate without indexid"){},new Tuple2<>(controlMessage,priority));
        }
        else {
            traceMsg.addEvent("aggregate AggregteOutputTag","aggregate with indexid");
            controlMessage.setTraceMsg(traceMsg);
            context.output(new OutputTag<Tuple2<ControlMessage,String>>("aggregate with indexid"){},new Tuple2<>(controlMessage,priority));
        }
    }
}
