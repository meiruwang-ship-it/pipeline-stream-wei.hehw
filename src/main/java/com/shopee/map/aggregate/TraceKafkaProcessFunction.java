package com.shopee.map.aggregate;

import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TraceKafkaProcessFunction implements FlatMapFunction<AggregateMessage, String> {

    private static final Logger logger= LoggerFactory.getLogger(TraceKafkaProcessFunction.class);

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<String> collector) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;

        traceMsg.message_type = "send_to_kafka_topic";
        traceMsg.message_content = "kafka_topic_priority_" + aggregateMessage.priority;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.message_type = "send_to_kafka_data";
        traceMsg.message_content = GsonUtil.BeanToJson(aggregateMessage.outputMessage);
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        String traceJson = traceMsg.getEventsJson();
        collector.collect(traceJson);
    }
}
