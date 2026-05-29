package com.shopee.map.aggregate;

import com.shopee.map.schema.MsgToPoiPlatform;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

public class OutputKafkaProcessFunction implements FlatMapFunction<AggregateMessage, String> {

    private static final Logger logger= LoggerFactory.getLogger(OutputKafkaProcessFunction.class);

    String priority;

    public OutputKafkaProcessFunction(String priority) {
        this.priority = priority;
    }

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<String> collector) {
        if (this.priority.equals(aggregateMessage.priority))
        {
//            String output = GsonUtil.BeanToJson(aggregateMessage.outputMessage);
            aggregateMessage.traceMessage.addEvent("send_data_to_kafka", aggregateMessage.outputMessageToAccessJson);
            aggregateMessage.traceMessage.writeEvents();
            
            try {
                if (AccessUtil.PoiPlatform.equals(aggregateMessage.pp.getCommon_info().getSource_name())) {
                    MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_AGGREGATE, TraceMsg.PROCESS_SUCCEED,
                            "",
                            aggregateMessage.traceMessage.trace_id, aggregateMessage.pp.getExtra_info().getOrDefault("poi_platform_task_id", "")
                    );
                    msgToPoiPlatform.pp_id = aggregateMessage.pp.getPp_id();
                    aggregateMessage.traceMessage.sendMsgToPoiPlatform(msgToPoiPlatform);
                }
            } catch (Exception e) {
                String errorMsg = CommonUtil.getStackTrace(e);
                aggregateMessage.traceMessage.has_error = true;
                aggregateMessage.traceMessage.addEvent("OutputKafkaProcessFunction_exception", errorMsg);
                aggregateMessage.traceMessage.writeEvents();
            }
            

            if (!AccessUtil.TestAGGModule.equals(aggregateMessage.rawInputMessage.message_type)) {
                String output = aggregateMessage.outputMessageJson;
                if (output == null) {
                    output = "";
                }
                if (output != null && !output.equals("")) {
                    collector.collect(output);
                }
            }
        }
    }
}
