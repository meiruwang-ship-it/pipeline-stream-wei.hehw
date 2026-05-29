package com.shopee.map.control;

import com.shopee.map.schema.ControlMQSchema;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.Producer;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.Connection;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

public class AggregateWithoutIndexProcess extends RichFlatMapFunction<Tuple2<ControlMessage,String>, Tuple2<ControlMessage,String>> {
    @Override
    public void flatMap(Tuple2<ControlMessage, String> controlMessageStringTuple2, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
        ControlMessage controlMessage = controlMessageStringTuple2.f0;
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        MQSchema mqInfo = controlMessage.getMqInfo();
        String ppId = mqInfo.getAggregate_info().getPp_id();
        if (ppId != null && !ppId.equals("")){
            // 对于聚合无index_id输出的场景，要增加关系库判断逻辑
            collector.collect(controlMessageStringTuple2);
//            // 直接新增逻辑丢弃
//            ArrayList<String> ppIds = new ArrayList<String>(Arrays.asList(ppId));
//            ControlMQSchema controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(null, ppIds, null, null, ppId));
//            mqInfo.setControl_info(controlMQInfo);
//            controlMessage.setMqInfo(mqInfo);
//            collector.collect(new Tuple2<>(controlMessage, controlMessageStringTuple2.f1));
        }
        else {
            ControlConst.traceLog(traceMsg,"aggregate AggregateWithoutIndexProcess invalid ppid error","ppid："+ppId,ControlConst.AGGREGATE_INVALID_PPID_ERROR);
        }
    }
}
