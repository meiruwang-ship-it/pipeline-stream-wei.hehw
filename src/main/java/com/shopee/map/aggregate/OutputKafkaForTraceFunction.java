package com.shopee.map.aggregate;

import com.shopee.map.schema.TraceMsg;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OutputKafkaForTraceFunction implements FlatMapFunction<AggregateMessage, String> {

    private static final Logger logger= LoggerFactory.getLogger(OutputKafkaForTraceFunction.class);

    String priority;
    int i = 0;

    public OutputKafkaForTraceFunction(String priority) {
        this.priority = priority;
    }

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<String> collector) {
        return;
//        if (aggregateMessage != null && aggregateMessage.traceMessage != null) {
//            i = i+1;
//            if (i > 10) {
//                i = 0;
//                String output = aggregateMessage.traceMessage.getEventsJson();
//                collector.collect(output);
//            }
//
//        }
    }
}
