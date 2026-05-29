package com.shopee.map.aggregate;

import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Date;

public class InputProcessFunction implements FlatMapFunction<String, AggregateMessage> {

    private static final Logger logger= LoggerFactory.getLogger(InputProcessFunction.class);

    @Override
    public void flatMap(String inputMsg, Collector<AggregateMessage> collector) {
        try {
            String priority;
            long timeMilli = (new Date()).getTime() / 1000;
            if (timeMilli % 2 == 0 ) {
                priority = AggregateConst.lowLable;

            } else {
                priority = AggregateConst.highLabel;
            }

            AggregateMessage aggregateMessage = new AggregateMessage(inputMsg, priority);
            TraceMsg traceMsg = aggregateMessage.traceMessage;

            //        check data producer
            if (aggregateMessage.rawInputMessage.producer != AggregateConst.CONTROL_MSG_PRODUCER) {
                traceMsg.message_type = "message_producer_check_failed";
                traceMsg.message_content = aggregateMessage.rawInputMessage.producer;
                traceMsg.has_error = true;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            } else {
                traceMsg.message_type = "message_producer_check_succeed";
                traceMsg.message_content = aggregateMessage.rawInputMessage.producer;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                collector.collect(aggregateMessage);
            }

        } catch (Exception e) {
            logger.error("bad_input: \ninput: " + inputMsg + "\nexception: " + e.toString());
            TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
            traceMsg.message_type = "receive_input_msg_bad";
            traceMsg.message_content = e.toString();
            traceMsg.raw_message = inputMsg;
            traceMsg.has_error = true;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.writeEvents();
        }
    }
}
